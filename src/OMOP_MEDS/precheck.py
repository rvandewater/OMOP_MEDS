"""`OMOP_MEDS-precheck` (also `omop-meds-precheck`): profile an OMOP input and the machine, and recommend settings
for a conversion (#63). `OMOP_MEDS-postcheck` checks the finished dataset.

It is read-only: nothing is written into the input (the demo's `2b_` view and the midnight profile go to a
temporary directory). Its report is aggregate-only: counts, shares, column and table names, and the names of
type concepts; never a value of a data table, nor a path. Small counts are suppressed unless `--exact`
(`OMOP_MEDS.disclosure`, shared with the post-check).

Hardware changes only performance settings (`POLARS_MAX_THREADS`, batching), never what is in the output; the
data-driven settings are deterministic for the data. The recommendations are advice: nothing is applied.
"""

from __future__ import annotations

import argparse
import csv
import gzip
import json
import logging
import math
import os
import shutil
import sys
import tempfile
import time
from collections import Counter
from collections.abc import Iterator, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from pathlib import Path
from typing import Any

import polars as pl
import yaml
from omegaconf import OmegaConf
from omop_schema.scan import table_name_from_path
from pyarrow import parquet as pq

from .disclosure import MIN_CELL, Disclosure
from .omop_versions import (
    SUPPORTED_OMOP_VERSIONS,
    get_schema_loader,
    load_pre_meds_config,
    load_pre_meds_tables,
    normalize_omop_version,
)
from .pre_meds import decide_unknown_midnights, find_omop_root, unprefixed_view
from .pre_meds_data_loader import (
    FOOTER_READ_THREADS,
    ShardedTableDataLoader,
    load_raw_file,
)
from .pre_meds_utils import (
    ADMISSION_ID,
    END_BEFORE_START_TABLES,
    VISIT_TABLES,
    _has_interval_columns,
    correct_end_before_start,
    count_source_values,
    count_end_before_start,
    get_table_path,
    known_at_visit_end,
    move_to_visit_end,
    null_unknown_midnight,
    visit_ends,
)
from .stages import PRE_MEDS_DEFAULTS, VOCABULARY_TABLES, _first_row
from .unknown_times import describe, read_decisions

try:
    import resource
except ImportError:  # Windows
    resource = None

# Progress goes to stderr, apart from the report on stdout: steps, table names, file counts, times and memory,
# never a value.
logger = logging.getLogger(__name__)

#: Bytes of intermediates per row of the converted tables: converting INSPECT (about 245M events) needed about
#: 12 GB of intermediates. A rough scale for the disk check, not a bound.
BYTES_PER_ROW = 12e9 / 245e6
#: RAM per Polars thread: INSPECT converted well within 24 GB with POLARS_MAX_THREADS=4, the one data point.
RAM_PER_THREAD = 24 * 2**30 // 4
#: The batching defaults (`PRE_MEDS_DEFAULTS`) are scaled in proportion to RAM against this, ...
KNOWN_GOOD_RAM = 24 * 2**30
#: ... up to this many times the defaults: an extrapolation from the one known-good run, kept within an order of
#: magnitude of it.
MAX_BATCH_SCALE = 8
#: Where cgroups (v1 and v2) are mounted, and the file naming the cgroup of this process.
CGROUP_ROOT = Path("/sys/fs/cgroup")
PROC_CGROUP = Path("/proc/self/cgroup")
#: Tables whose rows tell whether the source fills them (care sites, visit specialties, notes).
POPULATED_TABLES = ("care_site", "visit_detail", "note", "provider")
DATA_SUFFIXES = (".parquet", ".csv", ".csv.gz")
#: The counts reported of an extension column: nulls, 0 (numbers), and empty and "0" (text).
EXTENSION_COUNTS = ("nulls", "zeros", "empty", "zero_strings")
#: Extension columns with at most this many distinct values (HyperLogLog estimate) are counted exactly, by a
#: streaming `unique` of each, whose memory is bounded by this many values; above it, ID-like columns keep the
#: bounded-memory estimate.
EXACT_DISTINCT_MAX = 10_000
#: ... in tables of at most this many rows: an exact count takes a pass over every row per column, minutes for each
#: billion-row table, while the estimate is close in this range (`--exact-distinct-max-rows`).
EXACT_DISTINCT_MAX_ROWS = 100_000_000
#: An extension datetime column with less than this share of midnights holds real times ...
PRECISE_MIDNIGHT_SHARE = 0.05
#: ... worth naming when a CDM datetime column of its table has more than this share of its times only as dates.
COARSE_DATE_ONLY_SHARE = 0.5
#: A column the conversion uses, of a pair it renames (5.3 and 5.4 names), filled in fewer rows than the column it
#: drops by more than this share is warned about.
RENAMED_FILL_GAP = 0.05
#: What an empty optional table leaves out of the MEDS output.
EMPTY_TABLE_EFFECT = {
    "care_site": "no care site name (text_value) on visit events",
    "visit_detail": "no visit-detail events",
    "note": "no notes",
    "provider": "no visit specialty (visit_specialty, VISIT_SPECIALTY//...)",
}
SITE_CONFIG_DOCS = "https://rvandewater.github.io/OMOP_MEDS/reference/options/#start-and-end-datetime-columns"
#: The share of a table's rows `source_value_fallback` would code above which the pre-check recommends it.
SOURCE_VALUE_SHARE = 0.05
#: The share of a table's rows without a concept but with a source value whose value is a code of one vocabulary
#: alone, above which the pre-check suggests declaring that vocabulary in `source_value_vocabularies`.
LOOKUP_SHARE = 0.10
#: A vocabulary of at least this share of a table's own concepts is one the table plausibly uses.
OWN_VOCABULARY_SHARE = 0.01
#: Concept IDs from here up are a site's own concepts (the OMOP convention for local vocabularies).
LOCAL_CONCEPT_ID = 2_000_000_000
#: The vocabularies listed per table, by their share of matches.
LOOKUP_TOP = 5


#: The tables' scans during one pre-check run (`_scans_once`), so each profile reuses them rather than reading
#: every shard's footer again; None outside a run.
_SCANS: dict[tuple[Path, int], pl.LazyFrame | None] | None = None
#: The step of the run being taken, for the progress log.
_STEP = ""


@contextmanager
def _scans_once() -> Iterator[None]:
    global _SCANS
    _SCANS = {}
    try:
        yield
    finally:
        _SCANS = None


def _scan(fp: Path, schema: Any) -> pl.LazyFrame | None:
    """`load_raw_file`, scanned once per table in a pre-check run, and logged."""
    if _SCANS is None:
        return load_raw_file(fp, schema)
    key, table = (fp, id(schema)), table_name_from_path(fp)
    if key not in _SCANS:
        start = time.monotonic()
        _SCANS[key] = load_raw_file(fp, schema)
        logger.info(
            f"{_STEP}: {table} (footers of its files read in {_duration(start)})"
        )
    else:
        logger.info(f"{_STEP}: {table}")
    return _SCANS[key]


def _duration(start: float) -> str:
    seconds = int(time.monotonic() - start)
    return f"{seconds // 3600}h{seconds // 60 % 60:02d}m{seconds % 60:02d}s"


def _peak_memory() -> str:
    if resource is None:
        return "unknown"
    peak = resource.getrusage(
        resource.RUSAGE_SELF
    ).ru_maxrss  # bytes on macOS, kilobytes on Linux
    return f"{peak / (2**30 if sys.platform == 'darwin' else 2**20):.1f} GiB"


class _Progress:
    """Logs each step of the run as it starts, and its time and the peak memory so far as it ends."""

    def __init__(self, steps: int) -> None:
        self.steps, self.i, self.name = steps, 0, ""
        self.run_start = self.start = time.monotonic()

    def step(self, name: str) -> None:
        global _STEP
        self._finish()
        self.i, self.name, self.start = self.i + 1, name, time.monotonic()
        _STEP = name
        logger.info(f"[{self.i}/{self.steps}] {name} ...")

    def done(self) -> None:
        self._finish()
        logger.info(
            f"Pre-check done in {_duration(self.run_start)}, peak memory {_peak_memory()}"
        )

    def _finish(self) -> None:
        if self.name:
            logger.info(
                f"[{self.i}/{self.steps}] {self.name} done in {_duration(self.start)}, "
                f"peak memory so far {_peak_memory()}"
            )


def _data_files(fp: Path) -> list[Path]:
    """The files `scan_table` reads of a table: its CSV files, else its Parquet files."""
    files = sorted(p for p in fp.rglob("*") if p.is_file()) if fp.is_dir() else [fp]
    files = [p for p in files if p.name.lower().endswith(DATA_SUFFIXES)]
    return [p for p in files if not p.name.lower().endswith(".parquet")] or files


def _file_header(fp: Path) -> tuple[list[str], int | None, int]:
    """A data file's column names as written, its rows from the Parquet footer (None for CSV), and its size."""
    size = fp.stat().st_size
    if fp.name.lower().endswith(".parquet"):
        meta = pq.ParquetFile(fp).metadata
        return meta.schema.names, meta.num_rows, size
    opener = gzip.open if fp.name.lower().endswith(".gz") else open
    with opener(fp, "rt", encoding="utf-8-sig", newline="") as f:
        return next(csv.reader(f), []), None, size


def inventory(root: Path) -> dict[str, dict[str, Any]]:
    """Per table (file or shard directory) in `root`: format, files, bytes, raw column names (union over shards)
    and Parquet rows. The files' footers and headers are read in `FOOTER_READ_THREADS` threads: on a shared
    filesystem, one after another they add up to hours for an export of tens of thousands of shards."""
    entries = {e: files for e in sorted(root.iterdir()) if (files := _data_files(e))}
    every_file = [fp for files in entries.values() for fp in files]
    threads = max(1, min(FOOTER_READ_THREADS, len(every_file)))
    logger.info(
        f"Reading the footers and headers of {len(every_file)} files of {len(entries)} tables "
        f"({threads} threads)"
    )
    headers = {}
    with ThreadPoolExecutor(threads) as pool:
        for i, (fp, header) in enumerate(
            zip(every_file, pool.map(_file_header, every_file)), 1
        ):
            headers[fp] = header
            if (
                len(every_file) >= 100
                and i % (len(every_file) // 10) == 0
                and i < len(every_file)
            ):
                logger.info(f"  {i}/{len(every_file)} files read")
    tables = {}
    for entry, files in entries.items():
        names: dict[str, None] = {}
        rows: int | None = 0
        for fp in files:
            columns, file_rows, _ = headers[fp]
            names.update(dict.fromkeys(columns))
            rows = None if rows is None or file_rows is None else rows + file_rows
        tables[table_name_from_path(entry)] = {
            "format": "/".join(sorted({f.name.lower().split(".", 1)[1] for f in files}))
            + (" shards" if entry.is_dir() else ""),
            "files": len(files),
            "bytes": sum(headers[fp][2] for fp in files),
            "rows": rows,
            "columns": list(names),
        }
    return tables


def fitting_versions(table: str, columns: set[str]) -> list[str] | None:
    """The OMOP versions whose `table` has every column of `columns` that any version's `table` has; None for
    a table no version has.

    Examples:
        >>> fitting_versions("visit_detail", {"visit_detail_id", "admitting_source_concept_id"})
        ['5.3']
        >>> fitting_versions("visit_occurrence", {"admitted_from_concept_id"}), fitting_versions("x", set())
        (['5.4', '5.5'], None)
    """
    schemas = {v: get_schema_loader(v) for v in SUPPORTED_OMOP_VERSIONS}
    per_version = {
        v: set(s.get_polars_schema(table))
        for v, s in schemas.items()
        if table in s.get_table_names()
    }
    if not per_version:
        return None
    cdm = columns & set().union(*per_version.values())
    return [v for v, cols in per_version.items() if cdm <= cols]


def choose_version(fits: dict[str, list[str]], hint: str | None) -> str:
    """The version most tables fit; of a tie, `hint` (the `cdm_source` version), else the lowest.

    Examples:
        >>> choose_version({"visit_occurrence": ["5.4", "5.5"], "person": ["5.3", "5.4", "5.5"]}, None)
        '5.4'
        >>> choose_version({"visit_occurrence": ["5.4", "5.5"], "visit_detail": ["5.3"]}, "5.5")
        '5.5'
    """
    counts = Counter(v for vs in fits.values() for v in vs)
    order = list(SUPPORTED_OMOP_VERSIONS)
    return max(order, key=lambda v: (counts[v], v == hint, -order.index(v)))


def version_evidence(
    columns: dict[str, set[str]], version: str
) -> tuple[dict[str, list[str]], dict[str, list[str]]]:
    """Per table, the CDM columns of other OMOP versions it has that `version`'s table lacks: `added` where they
    sit beside `version`'s own columns (kept as extension columns, harmless), `contradicting` where they replace
    columns only `version` has, none of which the table has (a rename: the export is likely another version).

    Examples:
        >>> cols = {"visit_occurrence": {"visit_occurrence_id", "admitting_source_value", "admitted_from_source_value"},
        ...         "location": {"location_id", "latitude"}}
        >>> version_evidence(cols, "5.3")
        ({'location': ['latitude'], 'visit_occurrence': ['admitted_from_source_value']}, {})
        >>> version_evidence({"visit_occurrence": {"admitted_from_source_value"}}, "5.3")[1]
        {'visit_occurrence': ['admitted_from_source_value']}
    """
    schemas = {v: get_schema_loader(v) for v in SUPPORTED_OMOP_VERSIONS}
    added: dict[str, list[str]] = {}
    contradicting: dict[str, list[str]] = {}
    for table in sorted(columns):
        per_version = {
            v: set(s.get_polars_schema(table))
            for v, s in schemas.items()
            if table in s.get_table_names()
        }
        if version not in per_version:
            continue
        mine = per_version[version]
        others = set().union(*(c for v, c in per_version.items() if v != version))
        theirs = sorted(columns[table] & (others - mine))
        if not theirs:
            continue
        only_mine = mine - others
        if only_mine and not columns[table] & only_mine:
            contradicting[table] = theirs
        else:
            added[table] = theirs
    return added, contradicting


def describe_extension(stats: dict[str, Any]) -> str:
    """The aggregates of an extension column on one line.

    Examples:
        >>> describe_extension({"dtype": "String", "nulls": ">39", "nulls_share": None, "empty": 0,
        ...                     "empty_share": 0.0, "distinct": "<11", "distinct_exact": True})
        'String, nulls >39, empty 0 (0.0), <11 distinct'
        >>> describe_extension({"dtype": "Int64", "nulls": 0, "nulls_share": 0.0, "distinct": 12000,
        ...                     "distinct_exact": False})
        'Int64, nulls 0 (0.0), ~12000 distinct'
    """
    counts = [
        f"{k} {stats[k]}"
        + (f" ({stats[f'{k}_share']})" if stats[f"{k}_share"] is not None else "")
        for k in EXTENSION_COUNTS
        if k in stats
    ]
    d = stats["distinct"]
    distinct = (
        "distinct withheld"
        if d is None
        else f"{'' if stats['distinct_exact'] else '~'}{d} distinct"
    )
    return ", ".join([stats["dtype"], *counts, distinct])


def _extension_exprs(i: int, name: str, dtype: pl.DataType) -> list[pl.Expr]:
    """Aggregates of an extension column: nulls, approximate distinct non-null values (HyperLogLog), and 0 for
    numbers or empty and "0" for text, which are disjoint. Counts only: no value of the column."""
    c = pl.col(name)
    exprs = [
        c.null_count().alias(f"{i}:nulls"),
        (c.approx_n_unique() - c.is_null().any()).alias(f"{i}:distinct_approx"),
    ]
    if dtype.is_numeric():
        exprs.append((c == 0).sum().alias(f"{i}:zeros"))
    elif dtype == pl.String:
        exprs += [
            (c.str.strip_chars() == "").sum().alias(f"{i}:empty"),
            (c == "0").sum().alias(f"{i}:zero_strings"),
        ]
    return exprs


def table_checks(
    fp: Path,
    schema: Any,
    pair: list[str],
    extension: Sequence[str] = (),
    disclosure: Disclosure | None = None,
    exact_max_rows: int | None = None,
) -> dict[str, Any]:
    """One streaming aggregate: the rows, the share of concept 0 or null in the standard and source concept
    columns `pair` (what `prefer_source` chooses between), and counts of the `extension` columns, as
    `disclosure` (shareable by default) shows them. Distinct counts are exact in tables of at most
    `exact_max_rows` (`EXACT_DISTINCT_MAX_ROWS`) rows."""
    d = disclosure or Disclosure()
    lf = _scan(fp, schema)
    names = lf.collect_schema()
    present = [c for c in pair if c in names]
    ext = {c: (i, c.lower(), names[c.lower()]) for i, c in enumerate(extension)}
    logger.info(
        f"  one pass over its rows: row count, {len(present)} concept columns and {len(ext)} extension columns"
    )
    start = time.monotonic()
    zero = {c: pl.col(c).fill_null(0) == 0 for c in present}
    row = (
        lf.select(
            pl.len().alias("rows"),
            *(z.sum().alias(c) for c, z in zero.items()),
            *(
                [(zero[present[0]] & zero[present[1]]).sum().alias(":no_concept")]
                if len(present) == 2
                else []
            ),
            *(
                e
                for i, name, dtype in ext.values()
                for e in _extension_exprs(i, name, dtype)
            ),
        )
        .collect(engine="streaming")
        .row(0, named=True)
    )
    rows = row["rows"]
    logger.info(
        f"  {rows} rows read in {_duration(start)}, peak memory so far {_peak_memory()}"
    )
    shares = {c: d.share(row[c], rows) for c in present if rows}
    few = [
        c
        for c, (i, _, _) in ext.items()
        if row[f"{i}:distinct_approx"] <= EXACT_DISTINCT_MAX
    ]
    limit = EXACT_DISTINCT_MAX_ROWS if exact_max_rows is None else exact_max_rows
    if few and rows > limit:
        logger.info(
            f"  distinct counts of {len(few)} extension columns estimated: more than {limit} rows "
            "(--exact-distinct-max-rows)"
        )
        few = []
    # A `unique` per column, not `n_unique()` in a select: the streaming engine holds a column's every row for
    # `n_unique()` (tens of GB for a billion-row table), but only its distinct values for `unique()`. One column at
    # a time: each query reads only its column, and queries run together would read every shard at once.
    if few:
        logger.info(
            f"  exact distinct counts of {len(few)} extension columns, one column at a time"
        )
    start = time.monotonic()
    exact = {
        c: lf.select(pl.col(ext[c][1]))
        .drop_nulls()
        .unique()
        .select(pl.len())
        .collect(engine="streaming")
        .item()
        for c in few
    }
    if few:
        logger.info(
            f"  exact distinct counts done in {_duration(start)}, peak memory so far {_peak_memory()}"
        )
    stats = {}
    for c, (i, _, dtype) in ext.items():
        counts = {k: row[f"{i}:{k}"] for k in EXTENSION_COUNTS if f"{i}:{k}" in row}
        distinct = exact.get(c, row[f"{i}:distinct_approx"])
        # Distinct values bound the non-null rows, and the rest outside the counts, from below: when either is a
        # hidden small count, so is the distinct count.
        hidden = any(
            0 < m < d.min_cell
            for m in (rows - counts["nulls"], rows - sum(counts.values()))
        )
        stats[c] = (
            {"dtype": str(dtype)}
            | d.counted(counts, rows)
            | {
                "distinct": (
                    (f"<{d.min_cell}" if distinct < d.min_cell else None)
                    if hidden
                    else distinct
                ),
                "distinct_exact": c in exact,
            }
        )
    # The code of each row, with the default (standard first): its standard concept, else its source concept,
    # else none (UNK, or its source value with source_value_fallback).
    codes = (
        {
            "standard_concept": d.share(rows - row[present[0]], rows),
            "source_concept": d.share(row[present[0]] - row[":no_concept"], rows),
            "no_concept": d.share(row[":no_concept"], rows),
        }
        if len(present) == 2 and rows
        else {}
    )
    return (
        {"rows": rows}
        | ({"zero_or_null_concepts": shares} if shares else {})
        | ({"codes": codes} if codes else {})
        | ({"extension_columns": stats} if stats else {})
    )


def midnight_decisions(
    root: Path, schema: Any, tables: list[str], tmp: Path
) -> tuple[dict[str, dict], list[dict]]:
    """The rules per table and the decisions `midnight_is_unknown_time: auto` takes, from the run's own code
    (`decide_unknown_midnights`) with the default batching; its decision file goes to `tmp`."""
    loader = ShardedTableDataLoader(
        schema,
        chunked_tables=PRE_MEDS_DEFAULTS["pre_meds_chunked_tables"],
        batching_row_threshold=PRE_MEDS_DEFAULTS["pre_meds_batching_row_threshold"],
        batch_mode=PRE_MEDS_DEFAULTS["pre_meds_batch_mode"],
        batch_size_shards=PRE_MEDS_DEFAULTS["pre_meds_batch_size_shards"],
        batch_input_rows=PRE_MEDS_DEFAULTS["pre_meds_batch_input_rows"],
    )
    fps = [get_table_path(root, t) for t in tables]
    rules = decide_unknown_midnights(root, tmp, [fp for fp in fps if fp], loader)
    return rules, read_decisions(tmp) or []


def visit_end_moves(
    root: Path,
    schema: Any,
    tables: list[str],
    rules: dict,
    disclosure: Disclosure | None = None,
) -> dict[str, dict[str, Any]]:
    """Per table with rows known only at their visit's end (the `known_at_visit_end` rules), how many
    `billing_leak_guard` would move to that end (`moved`: dated before it) and how many it would leave (dated at or
    after it, or without a visit end), as suppressed counts and shares of the table's rows. One streaming
    aggregate per table, with the code a run uses (`move_to_visit_end`, with visit ends before their start
    corrected); midnights are taken as they are."""
    visit_fp = get_table_path(root, "visit_occurrence")
    if not rules or visit_fp is None:
        return {}
    ends = visit_ends(
        correct_end_before_start(
            _scan(visit_fp, schema), END_BEFORE_START_TABLES["visit_occurrence"]
        )
    )
    moves = {}
    for t in tables:
        fp = get_table_path(root, t)
        if t in VISIT_TABLES or fp is None:
            continue
        lf = _scan(fp, schema)
        names = lf.collect_schema()
        known = known_at_visit_end(names, rules)
        if known is None or ADMISSION_ID not in names:
            continue
        rows, n_known, n_moved = (
            move_to_visit_end(lf.with_columns(known), ends, rules, moved_col="_moved")
            .select(pl.len(), pl.col("known").sum(), pl.col("_moved").sum())
            .collect(engine="streaming")
            .row(0)
        )
        if n_known:
            moves[t] = {"rows": rows} | (disclosure or Disclosure()).counted(
                {"moved": n_moved, "not_moved": n_known - n_moved}, rows
            )
    return moves


def source_value_fallback(
    root: Path,
    schema: Any,
    pre_meds: Any,
    tables: list[str],
    min_count: int = PRE_MEDS_DEFAULTS["source_value_min_count"],
    disclosure: Disclosure | None = None,
) -> dict[str, Any]:
    """What `source_value_fallback` would do, per table with `source_value_cols`: of the rows without any concept
    that have a source value, how many it would code (`coded`: their value has at least `min_count` such rows) and
    how many would stay `UNK` (`rare`), as suppressed counts and shares of the table's rows, and the number of
    distinct values of each. One streaming aggregate per table, with the run's code (`count_source_values`); never a
    value. `recommended` when it would code more than `SOURCE_VALUE_SHARE` of a table's rows."""
    d = disclosure or Disclosure()
    profile: dict[str, Any] = {}
    recommended = []
    for t in tables:
        fp = get_table_path(root, t)
        block = pre_meds.get(t)
        if fp is None or block is None or not block.get("source_value_cols"):
            continue
        frequent = pl.col("rows") >= min_count
        try:
            lf = _scan(fp, schema)
            counts = count_source_values(
                lf, list(block.reference_cols), list(block.source_value_cols)
            )
            rows, coded, rare, distinct_coded, distinct_rare = (
                pl.concat(
                    [
                        lf.select(pl.len().cast(pl.Int64).alias("a")),
                        counts.select(
                            pl.col("rows").filter(frequent).sum().alias("b"),
                            pl.col("rows").filter(~frequent).sum().alias("c"),
                            frequent.sum().alias("d"),
                            (~frequent).sum().alias("e"),
                        ).cast(pl.Int64),
                    ],
                    how="horizontal",
                )
                .collect(engine="streaming")
                .row(0)
            )
        except (pl.exceptions.PolarsError, OSError, ValueError):
            # `table_checks` warns of a table that cannot be read.
            continue
        if not coded + rare:
            continue
        if coded > SOURCE_VALUE_SHARE * rows:
            recommended.append(t)
        profile[t] = (
            {"rows": rows}
            | d.counted({"coded": coded, "rare": rare}, rows)
            | {
                "distinct_coded": d.count(distinct_coded),
                "distinct_rare": d.count(distinct_rare),
            }
        )
    return {
        "min_count": min_count,
        "tables": profile,
        "recommended": bool(recommended),
        "recommended_for": recommended,
    }


def source_value_lookup_profile(
    root: Path,
    schema: Any,
    pre_meds: Any,
    tables: list[str],
    disclosure: Disclosure | None = None,
) -> dict[str, Any]:
    """Which vocabularies the source values of rows without any concept are codes of, to choose
    `source_value_vocabularies`: per table with `source_value_cols`, of its rows without a concept but with a source
    value (`source_value_text`), the share whose value is exactly the `concept_code` of concepts of one vocabulary
    (`one_vocabulary`, and the `LOOKUP_TOP` largest by vocabulary), of several (`several_vocabularies`: ambiguous,
    never looked up) and of none (`no_match`), as `disclosure` shows them.

    A vocabulary that matches at least `LOOKUP_SHARE` of those rows is `suggested`. It is `possibly_chance` when
    the table's own concepts (in any of its concept columns) do not use it (less than `OWN_VOCABULARY_SHARE` of
    them) and the matched concepts are not a site's own (concept IDs below `LOCAL_CONCEPT_ID`): such as RxNorm codes
    that happen to equal condition source values. A site vocabulary (e.g. local procedure codes) is plausible even
    when no concept column of the table uses it. Only
    vocabulary_ids, counts and shares are reported, never a value or a code. The concept table is read lazily,
    joined only on the tables' distinct values."""
    d = disclosure or Disclosure()
    concept_fp = get_table_path(root, "concept")
    if concept_fp is None:
        return {"tables": {}, "suggested_setting": None}
    concept = _scan(concept_fp, schema).select(
        pl.col("concept_id").cast(pl.Int64),
        pl.col("vocabulary_id").cast(pl.String),
        pl.col("concept_code").cast(pl.String),
    )
    profile: dict[str, Any] = {}
    suggested: dict[str, list[str]] = {}
    for t in tables:
        fp = get_table_path(root, t)
        block = pre_meds.get(t)
        if fp is None or block is None or not block.get("source_value_cols"):
            continue
        ref = list(block.reference_cols)
        try:
            lf = _scan(fp, schema)
            values = count_source_values(
                lf, ref, list(block.source_value_cols)
            ).collect(engine="streaming")
            if not values.height:
                continue
            vocabs = (
                concept.join(
                    values.lazy().select(pl.col("source_value").alias("concept_code")),
                    on="concept_code",
                    how="semi",
                )
                .group_by("concept_code")
                .agg(
                    pl.col("vocabulary_id").n_unique().alias("n_vocabularies"),
                    pl.col("vocabulary_id").first(),
                    pl.col("concept_id").min().alias("min_concept_id"),
                )
                .collect(engine="streaming")
            )
            own_cols = ref
            names = lf.collect_schema().names()
            own = (
                pl.concat(
                    [
                        lf.select(
                            pl.col(c).cast(pl.Int64, strict=False).alias("concept_id")
                        )
                        for c in own_cols
                        if c in names
                    ]
                )
                .filter(pl.col("concept_id").fill_null(0) != 0)
                .join(concept, on="concept_id", how="inner")
                .group_by("vocabulary_id")
                .agg(pl.len().alias("rows"))
                .collect(engine="streaming")
            )
        except (pl.exceptions.PolarsError, OSError, ValueError):
            # `table_checks` warns of a table that cannot be read.
            continue
        matched = values.join(
            vocabs, left_on="source_value", right_on="concept_code", how="left"
        )
        total = int(values["rows"].sum())
        n_one = int(matched.filter(pl.col("n_vocabularies") == 1)["rows"].sum())
        several = int(matched.filter(pl.col("n_vocabularies") > 1)["rows"].sum())
        by_vocabulary = (
            matched.filter(pl.col("n_vocabularies") == 1)
            .group_by("vocabulary_id")
            .agg(pl.col("rows").sum(), pl.col("min_concept_id").min())
            .sort(["rows", "vocabulary_id"], descending=[True, False])
        )
        own_total = int(own["rows"].sum()) if own.height else 0
        own_vocabularies = {
            v for v, n in own.iter_rows() if n >= OWN_VOCABULARY_SHARE * own_total
        }
        table_suggested = [
            v for v, n, _ in by_vocabulary.iter_rows() if n >= LOOKUP_SHARE * total
        ]
        local = {
            v for v, _, m in by_vocabulary.iter_rows() if (m or 0) >= LOCAL_CONCEPT_ID
        }
        chance = [v for v in table_suggested if v not in own_vocabularies | local]
        profile[t] = (
            {"rows_without_concept_with_source_value": d.count(total)}
            | d.counted(
                {
                    "one_vocabulary": n_one,
                    "several_vocabularies": several,
                    "no_match": total - n_one - several,
                },
                total,
            )
            | {
                "by_vocabulary": {
                    v: d.share(n, total)
                    for v, n, _ in by_vocabulary.head(LOOKUP_TOP).iter_rows()
                    if d.exact or n >= d.min_cell
                },
                "suggested": table_suggested,
                "possibly_chance": chance,
            }
        )
        if plausible := [v for v in table_suggested if v not in chance]:
            suggested[t] = plausible
    setting = (
        "{" + ",".join(f"{t}:[{','.join(vs)}]" for t, vs in suggested.items()) + "}"
        if suggested
        else None
    )
    return {"tables": profile, "suggested_setting": setting}


#: What the ETL does with an interval whose end precedes its start (`correct_end_before_start`).
END_BEFORE_START_CORRECTION = (
    "omop_pre_meds corrects these: an end time before the start is taken as unknown (often a 00:00 placeholder "
    "on the start date), so the end falls back to the end of its date (23:59:59); an end date before the start "
    "date is placed at the start. The counts are of the input, before that correction."
)


def end_before_start(
    root: Path,
    schema: Any,
    tables: dict[str, int],
    midnights: str,
    midnight_rules: dict[str, dict],
    disclosure: Disclosure | None = None,
) -> dict[str, dict[str, Any]]:
    """Per visit table (`END_BEFORE_START_TABLES`) of `tables` (with its rows), the rows whose end precedes their
    start, as `count_end_before_start` counts them in a run: those with an end time before the start
    (`end_time_before_start`) and with an end date before the start date (`end_date_before_start`), as suppressed
    counts and shares. Counted with midnights kept (`midnight_is_unknown_time: false`, the default) and, if
    `midnights` (the recommended value) differs, with the unknown midnights nulled first, as a run with it does:
    a midnight end nulled as unknown already falls back to the end of its date. One streaming aggregate each;
    tables without the start and end date and datetime columns are left out."""
    d = disclosure or Disclosure()
    counted = {}
    for t, prefix in END_BEFORE_START_TABLES.items():
        fp = get_table_path(root, t)
        if not tables.get(t) or fp is None:
            continue
        lf = _scan(fp, schema)
        if not _has_interval_columns(lf.collect_schema(), prefix):
            continue
        by_mode = {}
        for mode in dict.fromkeys(["false", midnights]):
            df = (
                lf
                if mode == "false"
                else null_unknown_midnight(
                    lf, None if mode == "true" else midnight_rules.get(t, {})
                )
            )
            n_time, n_date = count_end_before_start(df, prefix)
            by_mode[mode] = d.counted(
                {"end_time_before_start": n_time, "end_date_before_start": n_date},
                tables[t],
            )
        counted[t] = {"rows": tables[t], "by_midnight_is_unknown_time": by_mode}
    return counted


def _strings(value: Any) -> set[str]:
    """Every string in a nested config."""
    if isinstance(value, str):
        return {value}
    if isinstance(value, dict):
        return set().union(
            *(_strings(v) | _strings(k) for k, v in value.items()), set()
        )
    if isinstance(value, (list, tuple)):
        return set().union(*(_strings(v) for v in value), set())
    return set()


def _filled(stats: dict[str, Any]) -> float | None:
    """The share of rows with a value (not null, 0, empty or "0"), or None when a count of it is suppressed."""
    shares = [stats.get(f"{k}_share") for k in EXTENSION_COUNTS if k in stats]
    if not shares or not all(isinstance(x, (int, float)) for x in shares):
        return None
    return round(1 - sum(shares), 4)


def date_only_times(
    decisions: list[dict], value: str
) -> dict[tuple[str, str], dict[str, float]]:
    """Per (table, column): the rows with a time, and the share of them `midnight_is_unknown_time: value` treats
    as unknown (an event at a day boundary). Type concepts too small for their own decision follow the column's.

    Examples:
        >>> ds = [
        ...     {"table": "x", "column": "x_datetime", "type_concept_id": None, "rows": 100, "midnight_share": 0.6,
        ...      "unknown": True},
        ...     {"table": "x", "column": "x_datetime", "type_concept_id": 1, "rows": 50, "midnight_share": 1.0,
        ...      "unknown": True},
        ...     {"table": "x", "column": "x_datetime", "type_concept_id": 2, "rows": 40, "midnight_share": 0.1,
        ...      "unknown": False},
        ... ]
        >>> [date_only_times(ds, v)[("x", "x_datetime")]["unknown"] for v in ("false", "true", "auto")]
        [0, 60.0, 56.0]
    """
    columns: dict[tuple[str, str], list[dict]] = {}
    for d in decisions:
        columns.setdefault((d["table"], d["column"]), []).append(d)
    out = {}
    for key, ds in columns.items():
        overall = next(d for d in ds if d["type_concept_id"] is None)
        midnight = overall["rows"] * overall["midnight_share"]
        if value == "false":
            unknown = 0
        elif value == "true":
            unknown = midnight
        else:
            typed = [d for d in ds if d["type_concept_id"] is not None]
            unknown = sum(
                d["rows"] * d["midnight_share"] for d in typed if d["unknown"]
            )
            rest = midnight - sum(d["rows"] * d["midnight_share"] for d in typed)
            unknown += max(0.0, rest) if overall["unknown"] else 0
        out[key] = {
            "rows": overall["rows"],
            "unknown": round(unknown, 1),
            "midnight_share": overall["midnight_share"],
            "judged_unknown": overall["unknown"],
        }
    return out


def expected_output(
    tables: dict[str, dict],
    converted: list[str],
    decisions: list[dict],
    midnights: str,
    pre_meds: Any,
    schema: Any,
    moves: dict[str, dict],
    ends: dict[str, dict],
    populated: dict[str, bool],
    d: Disclosure,
) -> dict[str, Any]:
    """What the conversion will make of the input with the recommended settings, from what the pre-check measured:
    subjects, rows, where codes come from, which times are dates only, real times it leaves unused, what the
    leakage guards move, and what empty optional tables leave out."""
    precision: dict[str, dict] = {}
    unused: dict[str, Any] = {}
    candidates = []
    for (table, column), t in sorted(date_only_times(decisions, midnights).items()):
        if (table, column) == ("person", "birth_datetime"):
            continue  # MEDS_BIRTH keeps its time: THEMIS sets an unknown birth time to midnight
        rows = tables.get(table, {}).get("rows") or 0
        cdm = (
            set(schema.get_polars_schema(table))
            if table in schema.get_table_names()
            else set()
        )
        entry = {
            "rows_with_time": d.share(t["rows"], rows),
            "date_only": d.share(round(t["unknown"]), t["rows"]),
        }
        if column in cdm:
            precision[f"{table}.{column}"] = entry
        elif t["midnight_share"] < PRECISE_MIDNIGHT_SHARE and not t["judged_unknown"]:
            used = (
                _strings(OmegaConf.to_container(pre_meds[table]))
                if table in pre_meds
                else set()
            )
            if column not in used:
                candidates.append((table, column, entry["rows_with_time"]))
    coarse = {
        k.split(".")[0]
        for k, e in precision.items()
        if isinstance(e["date_only"], float) and e["date_only"] > COARSE_DATE_ONLY_SHARE
    }
    for table, column, share in candidates:
        if table in coarse:
            unused[f"{table}.{column}"] = share
    rows = {t: tables[t]["rows"] for t in converted}
    corrections = {
        t: e["by_midnight_is_unknown_time"].get(midnights)
        or e["by_midnight_is_unknown_time"].get("false")
        for t, e in ends.items()
    }
    return {
        "subjects": tables.get("person", {}).get("rows"),
        "source_rows": rows,
        "source_rows_total": sum(r for r in rows.values() if r)
        if None not in rows.values()
        else None,
        "codes": {t: tables[t]["codes"] for t in converted if "codes" in tables[t]},
        "date_only_times": precision,
        "unused_precise_times": unused,
        "billing_leak_guard_moves": {
            t: {"moved": m["moved"], "moved_share": m.get("moved_share")}
            for t, m in moves.items()
            if m["moved"]
        },
        "visit_end_corrections": corrections,
        "empty_optional_tables": {
            t: EMPTY_TABLE_EFFECT[t] for t, has in populated.items() if not has
        },
    }


def _pct(x: Any) -> str:
    return (
        f"{x:.1%}"
        if isinstance(x, (int, float)) and not isinstance(x, bool)
        else str(x)
    )


def describe_expected(out: dict[str, Any]) -> list[str]:
    """The expected output as lines for the text report."""
    lines = ["Expected MEDS output, with the recommended settings:"]
    if out["subjects"] is not None:
        lines.append(f"  subjects: {out['subjects']} (person rows)")
    if out["source_rows_total"] is not None:
        lines.append(
            f"  source rows: {out['source_rows_total']} in {len(out['source_rows'])} tables; events are more, as "
            "visits, drugs and conditions also give end events"
        )
    if out["codes"]:
        lines.append(
            "  codes: standard concept / source concept / no concept (UNK, or the source value with "
            "source_value_fallback):"
        )
        for t, c in out["codes"].items():
            lines.append(
                f"    {t}: {_pct(c['standard_concept'])} / {_pct(c['source_concept'])} / {_pct(c['no_concept'])}"
            )
    if out["date_only_times"]:
        lines.append(
            "  times only as dates (midnights treated as unknown: an event at the start or end of its "
            "day), of the rows with a time:"
        )
        for k, e in out["date_only_times"].items():
            lines.append(
                f"    {k}: {_pct(e['date_only'])} (rows with a time: {_pct(e['rows_with_time'])})"
            )
    if out["unused_precise_times"]:
        lines.append(
            "  real times in extension columns the conversion does not use, on tables whose times are "
            f"mostly dates (a site config can use them: {SITE_CONFIG_DOCS}):"
        )
        for k, share in out["unused_precise_times"].items():
            lines.append(f"    {k}: in {_pct(share)} of rows")
    for t, m in out["billing_leak_guard_moves"].items():
        share = f" ({_pct(m['moved_share'])})" if m["moved_share"] is not None else ""
        lines.append(
            f"  billing_leak_guard moves {m['moved']} rows of {t}{share} to their visit's end"
        )
    for t, c in out["visit_end_corrections"].items():
        if c and (c.get("end_time_before_start") or c.get("end_date_before_start")):
            lines.append(
                f"  {t} ending before it starts, corrected: {c.get('end_time_before_start')} end times, "
                f"{c.get('end_date_before_start')} end dates"
            )
    for t, effect in out["empty_optional_tables"].items():
        lines.append(f"  {t} is empty: {effect}")
    return lines


def recommend_midnights(decisions: list[dict]) -> dict[str, Any]:
    """`midnight_is_unknown_time` for the data, from the `auto` decisions of the columns and type concepts that
    have midnights: `true` when all of them fill unknown times with midnight, `false` when none does, and
    `auto` when they differ.

    Examples:
        >>> d = {"table": "x", "column": "x_datetime", "type_concept_id": None, "rows": 10}
        >>> filled = d | {"midnight_share": 1.0, "midnight_vs_other_hours": 9.0, "unknown": True}
        >>> timed = d | {"midnight_share": 0.04, "midnight_vs_other_hours": 1.0, "unknown": False}
        >>> no_midnights = d | {"midnight_share": 0.0, "midnight_vs_other_hours": 0.0, "unknown": False}
        >>> [recommend_midnights(ds)["value"] for ds in ([filled, no_midnights], [timed], [filled, timed])]
        ['true', 'false', 'auto']
    """
    judged = [d for d in decisions if d["midnight_share"] > 0]
    unknown = [describe(d) for d in judged if d["unknown"]]
    kept = [describe(d) for d in judged if not d["unknown"]]
    value = "auto" if unknown and kept else "true" if unknown else "false"
    reason = {
        "true": "every column and type concept with midnights fills unknown times with them",
        "false": "no column or type concept has more midnights than real times would give",
        "auto": "some columns or type concepts fill unknown times with midnight, others do not",
    }[value]
    return {"value": value, "reason": reason, "unknown": unknown, "kept": kept}


def _cgroup_values(name_v2: str, name_v1: str) -> list[str]:
    """The contents of a cgroup control file in the cgroup of this process and every cgroup above it (a job's
    limit is often set on a parent of the process's cgroup), from cgroup v2 (`<root>/<path>/<name_v2>`) or v1
    (`<root>/<controller>/<path>/<name_v1>`)."""
    try:
        lines = PROC_CGROUP.read_text().splitlines()
    except OSError:
        return []
    controller = name_v1.split(".", 1)[0]
    values = []
    for line in lines:
        _, controllers, path = line.split(":", 2)
        if controllers == "":
            base, name = CGROUP_ROOT, name_v2
        elif controller in controllers.split(","):
            base, name = CGROUP_ROOT / controllers, name_v1
        else:
            continue
        cgroup = Path(path)
        for directory in (cgroup, *cgroup.parents):
            try:
                values.append(
                    (base / directory.relative_to("/") / name).read_text().strip()
                )
            except (OSError, ValueError):
                continue
    return values


def cgroup_memory_limit() -> int | None:
    """The memory limit of this process's cgroup, in bytes: what LSF, SLURM or a container enforce through
    cgroups, which the node's physical memory overstates. None without one."""
    limits = [
        int(v)
        for v in _cgroup_values("memory.max", "memory.limit_in_bytes")
        if v.isdigit()
    ]
    # cgroup v1 writes "no limit" as a number near 2**63.
    limits = [b for b in limits if b < 2**60]
    return min(limits) if limits else None


def cgroup_cpu_limit() -> int | None:
    """The CPUs the CPU quota of this process's cgroup allows (rounded up), or None without a quota (cgroup v1
    is taken to use the default period of 100 ms)."""
    quotas = []
    for value in _cgroup_values("cpu.max", "cpu.cfs_quota_us"):
        quota, _, period = value.partition(" ")
        if quota.isdigit():
            quotas.append(int(quota) / int(period or 100_000))
    return max(1, math.ceil(min(quotas))) if quotas else None


def allocation(
    cpus: int | None = None, memory_gb: float | None = None
) -> dict[str, Any]:
    """CPUs and RAM: those given, else the job's allocation (SLURM's or LSF's variables, the cgroup's limits), else
    the machine's; with where each came from (`cpu_source`, `ram_source`) and whether this runs in a job. Shared by
    the pre-check (`machine`) and the post-check's worker count."""
    env = os.environ
    in_job = "SLURM_JOB_ID" in env or "LSB_JOBID" in env
    if cpus:
        cpu_source = "--cpus"
    elif env.get("SLURM_CPUS_PER_TASK", "").isdigit():
        cpus, cpu_source = int(env["SLURM_CPUS_PER_TASK"]), "SLURM_CPUS_PER_TASK"
    elif env.get("LSB_DJOB_NUMPROC", "").isdigit():
        cpus, cpu_source = int(env["LSB_DJOB_NUMPROC"]), "LSB_DJOB_NUMPROC"
    elif hasattr(os, "sched_getaffinity"):
        cpus, cpu_source = len(os.sched_getaffinity(0)), "CPU affinity"
    else:
        cpus, cpu_source = os.cpu_count() or 1, "os.cpu_count"
    if cpu_source != "--cpus" and (quota := cgroup_cpu_limit()) and quota < cpus:
        cpus, cpu_source = quota, "cgroup CPU quota"
    physical = os.sysconf("SC_PAGE_SIZE") * os.sysconf("SC_PHYS_PAGES")
    # SLURM gives memory in megabytes.
    if memory_gb:
        ram, ram_source = int(memory_gb * 2**30), "--memory-gb"
    elif env.get("SLURM_MEM_PER_NODE", "").isdigit():
        ram, ram_source = int(env["SLURM_MEM_PER_NODE"]) * 2**20, "SLURM_MEM_PER_NODE"
    elif env.get("SLURM_MEM_PER_CPU", "").isdigit():
        ram = int(env["SLURM_MEM_PER_CPU"]) * 2**20 * cpus
        ram_source = "SLURM_MEM_PER_CPU"
    elif (limit := cgroup_memory_limit()) and limit < physical:
        ram, ram_source = limit, "cgroup memory limit"
    else:
        ram, ram_source = physical, "physical memory"
    return {
        "cpus": cpus,
        "cpu_source": cpu_source,
        "ram_bytes": ram,
        "ram_source": ram_source,
        "in_job": in_job,
    }


def machine(
    output_dir: Path | None, cpus: int | None = None, memory_gb: float | None = None
) -> dict[str, Any]:
    """CPUs and RAM (`allocation`), and free disk at `output_dir`. CPUs and RAM are those given, else the job's
    allocation (SLURM's or LSF's variables, the cgroup's limits), else the machine's."""
    info = allocation(cpus, memory_gb)
    logger.info(
        f"CPUs {info['cpus']} ({info['cpu_source']}), memory {info['ram_bytes'] / 2**30:.1f} GiB "
        f"({info['ram_source']})"
    )
    if output_dir is not None:
        existing = next(p for p in (output_dir, *output_dir.parents) if p.exists())
        info["output_free_bytes"] = shutil.disk_usage(existing).free
    return info


def recommend(report: dict[str, Any]) -> tuple[dict[str, Any], list[str]]:
    """The `meds-extract-run` overrides and environment to use, and warnings."""
    hw = report["machine"]
    overrides = [
        f"++stage_cfg.omop_version={report['omop_version']['chosen']}",
        f"++stage_cfg.midnight_is_unknown_time={report['midnights']['value']}",
    ]
    warnings = list(report["warnings"])
    fallback = report.get("source_value_fallback") or {}
    if fallback.get("recommended"):
        overrides.append("++stage_cfg.source_value_fallback=true")
        warnings.append(
            f"Rows without any concept but with a source value are more than {SOURCE_VALUE_SHARE:.0%} of "
            f"{fallback['recommended_for']}: source_value_fallback=true codes them by their source value instead of "
            "UNK (recommended below). Source values are free text and may be sensitive: check your data use "
            "agreement before sharing the output."
        )
    lookup = report.get("source_value_lookup") or {}
    if setting := lookup.get("suggested_setting"):
        warnings.append(
            "Suggestion: source values of rows without a concept are codes of a vocabulary of the concept table; "
            "after checking that the vocabularies fit (see source_value_lookup), look them up with "
            f"\"overrides=['++stage_cfg.source_value_vocabularies={setting}']\"."
        )
    if chance := {
        t: p["possibly_chance"]
        for t, p in lookup.get("tables", {}).items()
        if p["possibly_chance"]
    }:
        warnings.append(
            f"Source values match codes of vocabularies their tables' own concepts do not use, possibly by chance: "
            f"{chance}. They are not suggested."
        )
    # Performance only. Threads: as many as the CPUs and the RAM per thread of the one known-good run allow.
    threads = max(1, min(hw["cpus"], hw["ram_bytes"] // RAM_PER_THREAD))
    if hw.get("in_job") and hw["ram_source"] == "physical memory":
        warnings.append(
            "Inside a scheduler job, only the node's physical memory is visible, not the job's limit: pass the "
            "job's memory and CPUs with --memory-gb and --cpus for settings that fit the job."
        )
    # Batch the large tables in batches in proportion to the RAM against the known-good run's: smaller below
    # it, larger (up to MAX_BATCH_SCALE times the defaults, in fewer batches, which run faster) above it.
    rows = PRE_MEDS_DEFAULTS["pre_meds_batch_input_rows"]
    scaled = rows * hw["ram_bytes"] // KNOWN_GOOD_RAM // 10**6 * 10**6
    scaled = max(10**6, min(rows * MAX_BATCH_SCALE, scaled))
    if scaled != rows:
        overrides += [
            f"++stage_cfg.pre_meds_batching_row_threshold={scaled}",
            f"++stage_cfg.pre_meds_batch_input_rows={scaled}",
        ]
    needed = report.get("intermediate_bytes_estimate")
    free = hw.get("output_free_bytes")
    if needed and free is not None and free < needed:
        warnings.append(
            f"Only {free / 2**30:.1f} GiB free at the output dir; the conversion may need "
            f"about {needed / 2**30:.1f} GiB of intermediates."
        )
    return {"env": {"POLARS_MAX_THREADS": threads}, "overrides": overrides}, warnings


def precheck(
    input_dir: Path,
    output_dir: Path | None = None,
    omop_version: str | None = None,
    exact: bool = False,
    min_cell: int = MIN_CELL,
    cpus: int | None = None,
    memory_gb: float | None = None,
    exact_distinct_max_rows: int | None = None,
) -> dict[str, Any]:
    """The pre-check report of the OMOP tables in `input_dir` (see the module docstring): shareable, or with
    `exact` every count (see `Disclosure`). `cpus` and `memory_gb` are the job's, when not visible."""
    d = Disclosure(exact, min_cell)
    found = find_omop_root(input_dir)
    progress = _Progress(7)
    logger.info(
        f"POLARS_MAX_THREADS={pl.thread_pool_size()}, footer read threads {FOOTER_READ_THREADS}"
    )
    with tempfile.TemporaryDirectory() as tmp, _scans_once():
        root = unprefixed_view(found, Path(tmp) / "view")
        progress.step("inventory")
        tables = inventory(root)
        warnings = []
        if output_dir is None:
            warnings.append(
                "No --output-dir: the free disk space for the intermediates was not checked."
            )
        elif str(output_dir) in ("", "."):
            warnings.append(
                "--output-dir is the current folder (is $MEDS_DIR empty?): the disk check and the recommended "
                "command use it."
            )
        columns = {
            t: {c.lower() for c in info["columns"]} for t, info in tables.items()
        }
        fits = {
            t: fs
            for t, info in tables.items()
            if (fs := fitting_versions(t, {c.lower() for c in info["columns"]}))
            is not None
        }
        unrecognised = sorted(tables.keys() - fits.keys())
        if unrecognised:
            warnings.append(f"Files that are no OMOP CDM table: {unrecognised}")
        source = _first_row(
            get_table_path(root, "cdm_source"), get_schema_loader("5.4"), "cdm_source"
        )
        try:
            hint = normalize_omop_version(source.get("cdm_version", "").lstrip("vV"))
        except ValueError:
            hint = None
        # The declared version (cdm_source) unless a table contradicts it (another version's renamed columns in
        # place of its own); else the version most tables fit. Columns of another version beside a version's own
        # are added columns, kept as extension columns, and do not count against it.
        hint_contradicted = version_evidence(columns, hint)[1] if hint else {}
        votes = Counter(v for vs in fits.values() for v in vs)
        if omop_version:
            chosen, reason = (
                normalize_omop_version(omop_version),
                "given (--omop-version)",
            )
        elif hint and not hint_contradicted:
            chosen, reason = (
                hint,
                f"cdm_source declares {hint}, and no table contradicts it",
            )
        else:
            chosen = choose_version(fits, hint)
            reason = f"most tables fit {chosen} " + (
                f"(cdm_source declares {hint}, contradicted by {sorted(hint_contradicted)})"
                if hint
                else "(cdm_source declares no version)"
            )
        added, contradicting = version_evidence(columns, chosen)
        if contradicting:
            warnings.append(
                f"Tables whose columns do not fit OMOP {chosen}, with another version's columns in place of its "
                "own: "
                + ", ".join(
                    f"{t} (fits {fits[t] or 'none'}) {c}"
                    for t, c in contradicting.items()
                )
            )
        if added:
            warnings.append(
                f"Tables whose columns do not fit OMOP {chosen} alone, with columns of another version added (kept "
                "as extension columns): "
                + ", ".join(
                    f"{t} (fits {fits[t] or 'none'}) {c}" for t, c in added.items()
                )
            )
        missing = sorted(
            t
            for t, vs in fits.items()
            if chosen not in vs and t not in added | contradicting
        )
        if missing:
            warnings.append(
                f"Tables whose columns do not fit OMOP {chosen}: "
                + ", ".join(f"{t} (fits {fits[t] or 'none'})" for t in missing)
            )
        schema = get_schema_loader(chosen)
        for t, info in tables.items():
            cdm = (
                set(schema.get_polars_schema(t))
                if t in schema.get_table_names()
                else None
            )
            info["upper_case_headers"] = any(c != c.lower() for c in info["columns"])
            if cdm is not None:
                info["non_cdm_columns"] = [
                    c for c in info["columns"] if c.lower() not in cdm
                ]
            del info["columns"]
        pre_meds = load_pre_meds_tables(chosen)
        converted = sorted(tables.keys() & {*pre_meds, "death"})
        # Pairs the conversion renames (5.3 and 5.4 names) that the export has under both names: the conversion
        # keeps the new name's column and drops the old one, so both are profiled.
        both_names = {
            t: [
                (old, new)
                for old, new in (
                    OmegaConf.to_container(pre_meds[t]).get("column_renames") or {}
                ).items()
                if old in columns[t] and new in columns[t]
            ]
            for t in converted
            if t in pre_meds
        }
        both_names = {t: pairs for t, pairs in both_names.items() if pairs}
        extended = {t for t, info in tables.items() if info.get("non_cdm_columns")}
        unreadable = set()
        both_names_stats: dict[str, dict[str, dict]] = {}
        progress.step("table_checks")
        for t in sorted({*converted, *POPULATED_TABLES, *extended} & tables.keys()):
            ref = list(pre_meds[t].reference_cols) if t in pre_meds else []
            pair = (
                ref if len(ref) == 2 and ref[1].endswith("_source_concept_id") else []
            )
            extension = tables[t].get("non_cdm_columns", [])
            known = {c.lower() for c in extension}
            renamed = [c for pr in both_names.get(t, []) for c in pr if c not in known]
            try:
                tables[t] |= table_checks(
                    get_table_path(root, t),
                    schema,
                    pair,
                    [*extension, *renamed],
                    d,
                    exact_distinct_max_rows,
                )
                profiled = tables[t].get("extension_columns", {})
                for c in renamed:
                    both_names_stats.setdefault(t, {})[c] = profiled.pop(c)
                if t in both_names and not profiled:
                    tables[t].pop("extension_columns", None)
            except (pl.exceptions.PolarsError, OSError, ValueError) as e:
                unreadable.add(t)
                # The type only: a message may quote a value.
                warnings.append(
                    f"{t} could not be read ({type(e).__name__}); a run would fail on it too."
                )
        progress.step("midnight_decisions")
        midnight_rules, decisions = midnight_decisions(
            root, schema, converted, Path(tmp)
        )
        midnights = recommend_midnights(decisions)
        readable = {t: tables[t]["rows"] for t in converted if t not in unreadable}
        progress.step("end_before_start")
        ends = end_before_start(
            root, schema, readable, midnights["value"], midnight_rules, d
        )
        progress.step("source_value_fallback")
        fallback = source_value_fallback(
            root, schema, pre_meds, converted, disclosure=d
        )
        progress.step("source_value_lookup")
        lookup = source_value_lookup_profile(root, schema, pre_meds, converted, d)
        rules = load_pre_meds_config(chosen)[1].get("known_at_visit_end") or {}
        progress.step("visit_end_moves")
        moves = visit_end_moves(root, schema, converted, dict(rules), d)
        if any(m["moved"] for m in moves.values()):
            warnings.append(
                "Rows known only at their visit's end (billing and claim records, discharge diagnoses) are dated "
                f"before it in {sorted(t for t, m in moves.items() if m['moved'])}: they leak into predictions "
                "during the stay unless billing_leak_guard (on by default) moves them to that end; keep it on "
                "(see visit_end_moves)."
            )
        renamed_columns = {}
        for t, pairs in both_names.items():
            stats = {
                c: s for c, s in tables[t].get("extension_columns", {}).items()
            } | both_names_stats.get(t, {})
            stats = {c.lower(): s for c, s in stats.items()}
            renamed_columns[t] = []
            for old, new in pairs:
                entry = {
                    "used": new,
                    "dropped": old,
                    new: stats.get(new),
                    old: stats.get(old),
                }
                renamed_columns[t].append(entry)
                f_new, f_old = (
                    _filled(stats.get(new) or {}),
                    _filled(stats.get(old) or {}),
                )
                if (
                    f_new is not None
                    and f_old is not None
                    and f_new < f_old - RENAMED_FILL_GAP
                ):
                    warnings.append(
                        f"{t} has both {old} and {new}: the conversion uses {new} (a value in {f_new:.0%} of rows) "
                        f"and drops {old} (a value in {f_old:.0%})."
                    )
        missing_vocab = [t for t in VOCABULARY_TABLES if t not in tables]
        if missing_vocab:
            warnings.append(
                f"Missing vocabulary tables {missing_vocab}: see https://rvandewater.github.io/OMOP_MEDS/convert/vocabulary/"
            )
        rows = [tables[t]["rows"] for t in converted]
        report = {
            "disclosure": d.describe(),
            "omop_version": {
                "chosen": chosen,
                "reason": reason,
                "given": omop_version,
                "cdm_source": source.get("cdm_version"),
                "votes": {v: votes[v] for v in SUPPORTED_OMOP_VERSIONS},
                "added_columns": added,
                "contradicting_columns": contradicting,
                "fitting_versions": {t: fits[t] for t in sorted(fits)},
            },
            "columns_under_both_names": renamed_columns,
            "prefixed_file_names": root != found,
            "tables": tables,
            "converted_tables": converted,
            "populated": {
                t: bool(tables.get(t, {}).get("rows")) for t in POPULATED_TABLES
            },
            "midnight_decisions": decisions,
            "midnights": midnights,
            "visit_end_moves": moves,
            "source_value_fallback": fallback,
            "source_value_lookup": lookup,
            "end_before_start": (
                {"correction": END_BEFORE_START_CORRECTION, "tables": ends}
                if ends
                else {}
            ),
            "intermediate_bytes_estimate": (
                int(sum(rows) * BYTES_PER_ROW) if None not in rows else None
            ),
            "machine": machine(output_dir, cpus, memory_gb),
            "warnings": warnings,
        }
        populated = report["populated"]
        report["expected_output"] = expected_output(
            tables,
            converted,
            decisions,
            midnights["value"],
            pre_meds,
            schema,
            moves,
            ends,
            populated,
            d,
        )
    report["recommended"], report["warnings"] = recommend(report)
    progress.done()
    return report


def format_report(
    report: dict[str, Any], input_dir: Path, output_dir: Path | None
) -> str:
    """The report as YAML (the midnight decisions as sentences), and the recommended settings as a command."""
    shown = {
        k: v
        for k, v in report.items()
        if k not in ("midnight_decisions", "warnings", "expected_output")
    }
    # The per-column times are in the expected output; the type concepts behind them are in the JSON report.
    m = report["midnights"]
    shown["midnights"] = {
        "value": m["value"],
        "reason": m["reason"],
        "type_concepts_with_unknown_midnights": len(m["unknown"]),
        "type_concepts_with_real_midnights": len(m["kept"]),
    }
    # Extension columns on one line each, in place of their bare names.
    shown["tables"] = {t: dict(info) for t, info in report["tables"].items()}
    for info in shown["tables"].values():
        if "extension_columns" in info:
            del info["non_cdm_columns"]
            info["extension_columns"] = {
                c: describe_extension(s) for c, s in info["extension_columns"].items()
            }
    rec = report["recommended"]
    env = " ".join(f"{k}={v}" for k, v in rec["env"].items())
    overrides = ",".join(f"'{o}'" for o in rec["overrides"])
    return "\n".join(
        [
            # Unwrapped: one line per extension column.
            yaml.safe_dump(shown, sort_keys=False, width=2**16).rstrip(),
            *describe_expected(report["expected_output"]),
            *(f"WARNING: {w}" for w in report["warnings"]),
            f"{env} meds-extract-run spec=OMOP output_dir={output_dir or '$MEDS_DIR'} "
            f'do_download=false input_dir={input_dir} "overrides=[{overrides}]"',
        ]
    )


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="OMOP_MEDS-precheck",
        description="Profile an OMOP input and this machine, and recommend OMOP_MEDS settings. "
        "Read-only; prints aggregates only.",
    )
    parser.add_argument("--input-dir", type=Path, required=True, help="the OMOP tables")
    parser.add_argument(
        "--output-dir", type=Path, help="planned output, for the disk check"
    )
    parser.add_argument(
        "--omop-version", help="the CDM version, if known (else guessed)"
    )
    parser.add_argument("--json", type=Path, help="also write the report as JSON here")
    parser.add_argument(
        "--exact",
        action="store_true",
        help="exact counts, without small-cell suppression; keep the report where the data is",
    )
    parser.add_argument(
        "--min-cell",
        type=int,
        default=MIN_CELL,
        help=f"smallest count a shareable report shows (default {MIN_CELL})",
    )
    parser.add_argument(
        "--cpus",
        type=int,
        help="the job's CPUs, when the pre-check cannot see them (default: SLURM's or LSF's variables, the "
        "cgroup's CPU quota or CPU affinity)",
    )
    parser.add_argument(
        "--memory-gb",
        type=float,
        help="the job's memory in GiB, when the pre-check cannot see it (default: SLURM's variables, the cgroup's "
        "memory limit or the physical memory)",
    )
    parser.add_argument(
        "--exact-distinct-max-rows",
        type=int,
        default=EXACT_DISTINCT_MAX_ROWS,
        help="count the distinct values of extension columns exactly in tables of at most this many rows; "
        f"estimate them above (default {EXACT_DISTINCT_MAX_ROWS})",
    )
    parser.add_argument(
        "--quiet",
        action="store_true",
        help="no progress log on stderr (steps, tables, times and memory), only warnings",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(
        level=logging.WARNING,
        format="%(asctime)s %(levelname)s: %(message)s",
        datefmt="%H:%M:%S",
    )
    logger.setLevel(logging.WARNING if args.quiet else logging.INFO)
    report = precheck(
        args.input_dir,
        args.output_dir,
        args.omop_version,
        args.exact,
        args.min_cell,
        args.cpus,
        args.memory_gb,
        args.exact_distinct_max_rows,
    )
    if args.json:
        args.json.write_text(json.dumps(report, indent=2))
    print(format_report(report, args.input_dir, args.output_dir))


if __name__ == "__main__":
    main()
