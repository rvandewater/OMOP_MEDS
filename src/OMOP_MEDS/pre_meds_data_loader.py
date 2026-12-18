import logging
import os
import subprocess
import sys
import time
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from typing import Iterable, Iterator, NamedTuple
import polars as pl
from omop_schema.scan import scan_table
from omop_schema.schema.base import OMOPSchemaBase
from polars import selectors as cs
from polars._typing import SelectorType
from pyarrow import parquet as pq

logger = logging.getLogger(__name__)

# Parquet footers read at once. On a shared filesystem (GPFS, NFS, Lustre) each footer read waits for the file
# server, so the footers of thousands of shards read one after another add those waits up; pyarrow releases the
# GIL while it reads, so threads overlap them.
FOOTER_READ_THREADS = 32
# A file read in row ranges decodes its Parquet footer again for every range. A footer this large (a file written in
# many small row groups) costs several times its size in memory per range, whatever the batch size: warn about it.
LARGE_FOOTER_BYTES = 64 * 2**20
# Rewrites one Parquet file with polars' default row groups, in a child process (see `rewrite_large_footers`).
_REWRITE = (
    "import sys, polars as pl; pl.scan_parquet(sys.argv[1]).sink_parquet(sys.argv[2])"
)


class RowRange(NamedTuple):
    """Rows ``offset`` to ``offset + length`` of one Parquet file: a batch of a file too large for one."""

    path: Path
    offset: int
    length: int


def footer_bytes(path: Path) -> int | None:
    """The size of a Parquet file's footer, from its last 8 bytes (without decoding it), or None when the file is
    not Parquet.

    Examples:
        >>> import tempfile
        >>> with tempfile.TemporaryDirectory() as d:
        ...     fp = Path(d) / "measurement.parquet"
        ...     pl.DataFrame({"person_id": [1, 2]}).write_parquet(fp)
        ...     0 < footer_bytes(fp) < 10_000
        True
    """
    try:
        with path.open("rb") as f:
            f.seek(-8, 2)
            tail = f.read(8)
    except OSError:
        return None
    return int.from_bytes(tail[:4], "little") if tail[4:] == b"PAR1" else None


def rewrite_large_footers(
    omop_dir: Path, view_dir: Path, tables: Iterable[str]
) -> Path:
    """`omop_dir`, or, when a single-file table among `tables` has a Parquet footer above `LARGE_FOOTER_BYTES`, a
    directory of links to `omop_dir`'s entries in which each such table is a rewrite with larger row groups.

    A file written in many small row groups (INSPECT's `measurement.parquet`: 140,000 row groups, a 358 MiB footer)
    costs several times its footer in memory whenever it is read, once per row range when batched, and that memory
    stays in use for the rest of pre-MEDS (about 3 GB more for every later table). The rewrite runs in a child
    process, so the memory of decoding the footer is returned when it exits; the rewritten file's footer is small.
    It is written to a temporary name and then renamed, so a rewrite newer than its source is complete and is
    reused by a resumed run. When a rewrite fails, the table is read as is, with a warning.

    Examples:
        >>> import tempfile
        >>> with tempfile.TemporaryDirectory() as d:
        ...     d = Path(d)
        ...     (d / "raw").mkdir()
        ...     pl.DataFrame({"person_id": [1]}).write_parquet(d / "raw" / "measurement.parquet")
        ...     rewrite_large_footers(d / "raw", d / "view", ["measurement"]) == d / "raw"
        True
    """
    wanted = {table.casefold() for table in tables}
    entries = sorted(omop_dir.iterdir())
    large = {
        entry.name: footer
        for entry in entries
        if _is_parquet_file(entry)
        and entry.name[: -len(".parquet")].casefold() in wanted
        and (footer := footer_bytes(entry)) is not None
        and footer > LARGE_FOOTER_BYTES
    }
    if not large:
        return omop_dir
    view_dir.mkdir(parents=True, exist_ok=True)
    for old in view_dir.iterdir():
        if old.is_symlink() or old.name not in large:
            old.unlink()
    for entry in entries:
        target = view_dir / entry.name
        if entry.name not in large:
            os.symlink(entry.resolve(), target)
        elif target.exists() and target.stat().st_mtime >= entry.stat().st_mtime:
            logger.info(f"Reading the rewrite of {entry.name} made by an earlier run.")
        elif not _rewrite(entry, target, large[entry.name]):
            os.symlink(entry.resolve(), target)
    return view_dir


def _rewrite(source: Path, target: Path, footer: int) -> bool:
    """Rewrite `source` to `target` in a child process; False (with a warning) when that fails."""
    tmp = target.with_name(f".{target.name}.tmp")
    start = time.monotonic()
    # -P: the child does not put the working directory on its path.
    child = subprocess.run(
        [sys.executable, "-P", "-c", _REWRITE, str(source), str(tmp)],
        capture_output=True,
        text=True,
    )
    if child.returncode != 0:
        tmp.unlink(missing_ok=True)
        logger.warning(
            f"Could not rewrite {source.name} (a {footer / 2**20:,.0f} MB Parquet footer), so it is read as is: "
            f"{child.stderr.strip()[-1000:]}"
        )
        return False
    os.replace(tmp, target)
    logger.info(
        f"Rewrote {source.name}, whose Parquet footer is {footer / 2**20:,.0f} MB, with larger row groups "
        f"({footer_bytes(target) / 2**20:,.1f} MB footer) in {time.monotonic() - start:,.0f} s; pre-MEDS reads "
        "the rewrite and deletes it when done."
    )
    return True


def _parquet_rows(path: Path) -> int | None:
    """The row count in a Parquet file's footer, or None (with a warning) when the footer cannot be read."""
    try:
        return pq.ParquetFile(path).metadata.num_rows
    except (
        OSError,
        ValueError,
    ) as e:  # pyarrow's ArrowInvalid is a ValueError, its IO errors OSErrors
        logger.warning(
            f"Cannot read the Parquet footer of {path} ({type(e).__name__}: {e})."
        )
        return None


def parquet_rows(paths: Iterable[Path]) -> dict[Path, int | None]:
    """The footer row count of each Parquet file (None when unreadable, see `_parquet_rows`), read in
    `FOOTER_READ_THREADS` threads."""
    paths = list(paths)
    if len(paths) <= 1:
        return {path: _parquet_rows(path) for path in paths}
    with ThreadPoolExecutor(min(FOOTER_READ_THREADS, len(paths))) as pool:
        return dict(zip(paths, pool.map(_parquet_rows, paths)))


def _parquet_shards(directory: Path) -> list[Path]:
    """List Parquet shards only when scan_table would read them, applying its CSV precedence."""
    shards = []
    for path in directory.rglob("*"):
        if not path.is_file():
            continue
        name = path.name.lower()
        if name.endswith((".csv", ".csv.gz")):
            return []
        if name.endswith(".parquet"):
            shards.append(path)
    return sorted(shards)


def _is_parquet_file(fp: Path) -> bool:
    return fp.is_file() and fp.suffix.lower() == ".parquet"


def load_raw_file(
    fp: Path, schema_loader: OMOPSchemaBase, selector: SelectorType = cs.all()
) -> pl.LazyFrame | None:
    """Lazily read the OMOP table at `fp` in its OMOP schema, or return None if it holds no data files.

    Because OMOP tables can be quite large for datasets comprising millions
    of subjects, those tables are often split into compressed shards. So
    the `measurements` "table" might actually be a folder containing files
    `000000000000.csv.gz` up to `000000000152.csv.gz`. `fp` is a `.csv`,
    `.csv.gz` or `.parquet` file, or such a folder, named after its OMOP table;
    `omop_schema.scan.scan_table` reads it.

    Examples:
        >>> from pathlib import Path
        >>> import polars as pl
        >>> from omop_schema.utils import get_schema_loader
        >>> schema_loader = get_schema_loader(5.3)
        >>> fp = Path("tests/demo_resources/observation.csv")
        >>> df = load_raw_file(fp, schema_loader)
    """
    # Parquet shards of large exports drift in type from shard to shard, so they are cast permissively, and
    # given every schema column, as before; CSV values and single files must parse. Columns outside the schema,
    # such as the note last-edit times that keep notes from leaking, are kept either way.
    shard_directory = fp.is_dir() and bool(_parquet_shards(fp))
    return scan_table(
        fp,
        schema_loader,
        selector=selector,
        strict=not shard_directory,
        add_missing_columns=shard_directory,
    )


class ShardedTableDataLoader:
    """Load OMOP tables with optional shard-wise batching for selected tables.

    For non-selected tables this class defers to ``load_raw_file`` to preserve
    existing behavior. For selected Parquet tables, it can yield data in bounded
    batches to lower peak memory: a directory in groups of its shards, and a file
    too large for one batch (a single-file table, as Redivis downloads write each
    table, or an oversized shard) in consecutive row ranges.
    """

    def __init__(
        self,
        schema_loader: OMOPSchemaBase,
        selector: SelectorType = cs.all(),
        chunked_tables: list[str] | None = None,
        batching_row_threshold: int = 1_000_000,
        batch_mode: str = "auto",
        batch_size_shards: int = 1,
        batch_input_rows: int = 0,
    ) -> None:
        """
        Initializes the ShardedTableDataLoader.

        Args:
            schema_loader (OMOPSchemaBase): The schema loader instance to retrieve table schemas.
            selector (SelectorType, optional): A column selector to filter columns during loading. Defaults to `cs.all()`.
            chunked_tables (list[str] | None, optional): A list of table names that are eligible to be processed in chunks. Defaults to None.
            batching_row_threshold (int, optional): The row count threshold for enabling batching. Defaults to 1,000,000.
            batch_mode (str, optional): The batching mode. Can be "auto", "per_shard", "by_shards", or "by_rows". Defaults to "auto".
            batch_size_shards (int, optional): The number of shards to include in each batch when using "by_shards" mode. Defaults to 1.
            batch_input_rows (int, optional): The maximum number of rows per batch when using "by_rows" mode. Defaults to 0 (disabled).

        Returns:
            None
        """
        self.schema_loader = schema_loader
        self.selector = selector
        self.chunked_tables = set(chunked_tables or [])
        self.batching_row_threshold = batching_row_threshold
        self.batch_mode = batch_mode
        self.batch_size_shards = max(1, int(batch_size_shards))
        self.batch_input_rows = max(0, int(batch_input_rows))
        # Footer row counts by shard, read once: deciding whether to batch, estimating and building the batches
        # all need them.
        self._rows: dict[Path, int | None] = {}
        # Files whose row ranges were logged: a table is read in several passes.
        self._reported: set[Path] = set()

    def _shard_rows(self, paths: list[Path]) -> list[int | None]:
        self._rows |= parquet_rows(p for p in paths if p not in self._rows)
        return [self._rows[p] for p in paths]

    def load_table(self, fp: Path) -> pl.LazyFrame | None:
        """Load a table with existing non-batched semantics."""
        return load_raw_file(fp, self.schema_loader, self.selector)

    def should_batch(self, table_name: str, fp: Path) -> bool:
        """Return whether batching should be used for this table/path."""
        if table_name not in self.chunked_tables or not (
            fp.is_dir() or _is_parquet_file(fp)
        ):
            return False

        estimated_rows = self.estimate_rows(fp)
        if estimated_rows is None:
            return False

        if self.batching_row_threshold <= 0:
            return True
        return estimated_rows > self.batching_row_threshold

    def iter_table_batches(self, table_name: str, fp: Path) -> Iterator[pl.LazyFrame]:
        """Yield one or more LazyFrame batches for a table.

        If batching is not enabled (or not applicable), yields exactly one frame. A file with more rows than a
        batch (see `_build_batches`) is read in consecutive row ranges: slices of its scan, which polars pushes
        down to the row groups that hold them. A single-file table's ranges slice the unbatched read
        (`load_raw_file`), so each row is read and parsed as it would be in one batch.
        """
        if not self.should_batch(table_name, fp):
            lf = self.load_table(fp)
            if lf is not None:
                yield lf
            return

        parquet_files = self._list_parquet_files(fp)
        if not parquet_files:
            lf = self.load_table(fp)
            if lf is not None:
                yield lf
            return

        single_file = _is_parquet_file(fp)
        batches = self._build_batches(parquet_files, single_file=single_file)
        self._report_ranges(table_name, batches)
        whole_file = self.load_table(fp) if single_file else None
        for batch in batches:
            if isinstance(batch, RowRange):
                scan = (
                    whole_file
                    if whole_file is not None
                    else self._scan_parquet_batch([batch.path], table_name)
                )
                yield scan.slice(batch.offset, batch.length)
            elif whole_file is not None:
                yield whole_file
            else:
                yield self._scan_parquet_batch(batch, table_name)

    def _report_ranges(
        self, table_name: str, batches: list[list[Path] | RowRange]
    ) -> None:
        """Log, once per file, each file read in row ranges, and warn when its footer is large."""
        ranges: dict[Path, list[RowRange]] = {}
        for batch in batches:
            if isinstance(batch, RowRange):
                ranges.setdefault(batch.path, []).append(batch)
        for path, parts in ranges.items():
            if path in self._reported:
                continue
            self._reported.add(path)
            rows = parts[-1].offset + parts[-1].length
            logger.info(
                f"{table_name}: {path.name} ({rows:,} rows) is read in {len(parts)} ranges of up to "
                f"{parts[0].length:,} rows"
            )
            footer = footer_bytes(path)
            if footer is not None and footer > LARGE_FOOTER_BYTES:
                logger.warning(
                    f"{table_name}: {path.name} has a {footer / 2**20:,.0f} MB Parquet footer (many small row "
                    f"groups), which each of its {len(parts)} ranges decodes again, at several times that size in "
                    "memory whatever the batch size. Rewrite it once with larger row groups to lower the peak; "
                    "pre-MEDS does so for a single-file table unless pre_meds_rewrite_large_footers is false "
                    "(https://rvandewater.github.io/OMOP_MEDS/convert/large-datasets/)."
                )

    def estimate_rows(self, fp: Path) -> int | None:
        """Estimate total row count using parquet metadata only."""
        parquet_files = self._list_parquet_files(fp)
        if not parquet_files:
            return None

        rows = self._shard_rows(parquet_files)
        return None if None in rows else sum(rows)

    def estimate_batches(self, fp: Path) -> int | None:
        """The number of batches `iter_table_batches` reads `fp` in (Parquet metadata only), or None without
        Parquet files."""
        parquet_files = self._list_parquet_files(fp)
        if not parquet_files:
            return None
        return len(self._build_batches(parquet_files, single_file=_is_parquet_file(fp)))

    def _range_rows(self, single_file: bool) -> int:
        """The most rows read from one file at a time (0: no limit): the row budget; without one, a single-file
        table, which cannot be batched otherwise, uses the batching threshold, while shards keep the batch mode.
        """
        if self.batch_input_rows > 0:
            return self.batch_input_rows
        return (
            self.batching_row_threshold
            if single_file and self.batching_row_threshold > 0
            else 0
        )

    def _list_parquet_files(self, fp: Path) -> list[Path]:
        if _is_parquet_file(fp):
            return [fp]
        if fp.is_dir():
            return _parquet_shards(fp)
        return []

    def _effective_batch_mode(self) -> str:
        if self.batch_mode == "auto":
            if self.batch_input_rows > 0:
                return "by_rows"
            if self.batch_size_shards > 1:
                return "by_shards"
            return "per_shard"
        return self.batch_mode

    def _build_batches(
        self, parquet_files: list[Path], single_file: bool = False
    ) -> list[list[Path] | RowRange]:
        """The batches of a table's Parquet files, in file order; `single_file` when the table is one file.

        A file with more rows than `_range_rows` (a single-file table, as a Redivis download writes each table, or
        a shard above the row budget) is read in consecutive `RowRange`s of that many rows, each a batch of its
        own. The other files are grouped by the batch mode. A file whose footer cannot be read is never split.

        Examples:
            >>> import tempfile
            >>> with tempfile.TemporaryDirectory() as d:
            ...     fp = Path(d) / "measurement.parquet"
            ...     pl.DataFrame({"person_id": range(10)}).write_parquet(fp)
            ...     loader = ShardedTableDataLoader(None, chunked_tables=["measurement"], batch_input_rows=4)
            ...     [batch[1:] for batch in loader._build_batches([fp], single_file=True)]
            [(0, 4), (4, 4), (8, 2)]
        """
        step = self._range_rows(single_file)
        batches: list[list[Path] | RowRange] = []
        whole: list[Path] = []
        for path, rows in zip(parquet_files, self._shard_rows(parquet_files)):
            if step > 0 and rows is not None and rows > step:
                batches.extend(self._group(whole))
                whole = []
                batches.extend(
                    RowRange(path, offset, min(step, rows - offset))
                    for offset in range(0, rows, step)
                )
            else:
                whole.append(path)
        batches.extend(self._group(whole))
        return batches

    def _group(self, parquet_files: list[Path]) -> list[list[Path]]:
        """Group whole files into batches by the batch mode."""
        mode = self._effective_batch_mode()

        if mode == "per_shard":
            return [[p] for p in parquet_files]

        if mode == "by_shards":
            step = self.batch_size_shards
            return [
                parquet_files[i : i + step] for i in range(0, len(parquet_files), step)
            ]

        if mode == "by_rows":
            if self.batch_input_rows <= 0:
                return [[p] for p in parquet_files]

            batches: list[list[Path]] = []
            current: list[Path] = []
            current_rows = 0
            for path, rows in zip(parquet_files, self._shard_rows(parquet_files)):
                # A shard whose footer cannot be read counts as empty here; reading it fails loudly later.
                shard_rows = rows or 0

                if current and current_rows >= self.batch_input_rows:
                    batches.append(current)
                    current = []
                    current_rows = 0

                current.append(path)
                current_rows += shard_rows

            if current:
                batches.append(current)
            return batches

        return [[p] for p in parquet_files]

    def _scan_parquet_batch(
        self, parquet_paths: list[Path], table_name: str
    ) -> pl.LazyFrame:
        # Every schema column in every batch, so the parts written from them share one layout.
        return scan_table(
            parquet_paths,
            self.schema_loader,
            table_name=table_name,
            selector=self.selector,
            strict=False,
            add_missing_columns=True,
        )
