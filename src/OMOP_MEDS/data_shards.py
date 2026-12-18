"""The rewrite of the MEDS data shards in `omop_codes_metadata`: visit columns filled, empty option columns left out.

Each data shard is read and written once, in parallel worker processes, and a manifest in the stage's own folder
records each shard done, so a rerun after an interruption carries on where it stopped. See `finish_data_shards`.
"""

from __future__ import annotations

import json
import logging
import multiprocessing
import os
from collections import deque
from concurrent.futures import FIRST_COMPLETED, Future, ProcessPoolExecutor, wait
from concurrent.futures.process import BrokenProcessPool
from hashlib import sha256
from pathlib import Path
from typing import TYPE_CHECKING, Any

import pyarrow.parquet as pq

if TYPE_CHECKING:
    import polars as pl

logger = logging.getLogger(__name__)

#: The manifest `finish_data_shards` keeps in its working folder: a header line with the settings and the
#: decisions, then one JSON line per shard done.
MANIFEST_FILE = "data_shards.jsonl"
MANIFEST_VERSION = 1
#: The peak memory of a worker: a base for the interpreter and Polars, plus this many times its shard's size on
#: disk (measured on synthetic MEDS shards of 0.2M to 4M events: about 22 times, 1.3 GiB for 4M events in 57 MiB).
#: A first estimate only: the workers' measured peaks lower the concurrency when they need more.
WORKER_BASE_BYTES = 256 * 2**20
WORKER_BYTES_PER_SHARD_BYTE = 24
#: Shards a worker process rewrites before it is replaced, so memory a worker keeps does not grow.
MAX_TASKS_PER_CHILD = 32


def _rel(fp: Path, data_dir: Path) -> str:
    return fp.relative_to(data_dir).as_posix()


def _empty_columns(
    fp: Path, md: pq.FileMetaData, columns: list[str]
) -> dict[str, bool]:
    """Per column of `columns` in the shard, whether every value is null: from the footer's statistics (row-group
    null counts against row counts), reading the column only when a row group has no null count."""
    leaves: dict[str, list[int]] = {}
    for i in range(md.num_columns):
        leaves.setdefault(md.schema.column(i).path.split(".", 1)[0], []).append(i)
    names = md.schema.to_arrow_schema().names
    out = {}
    for c in columns:
        if c not in names:
            continue
        idx = leaves.get(c, [])
        nulls: int | None = 0
        # Only a flat column's leaf null count is the column's.
        if len(idx) == 1 and md.schema.column(idx[0]).path == c:
            for rg in range(md.num_row_groups):
                stats = md.row_group(rg).column(idx[0]).statistics
                if stats is None or not stats.has_null_count:
                    nulls = None
                    break
                nulls += stats.null_count
        else:
            nulls = None
        if nulls is None:
            nulls = pq.read_table(fp, columns=[c]).column(c).null_count
        out[c] = nulls == md.num_rows
    return out


def visit_columns_present(schema: Any, columns: list[str]) -> list[str]:
    """The `columns` events of `schema` (column names) have, if they have a `visit_occurrence_id` to fill them by
    (else none): the columns `with_visit_columns` fills."""
    if "visit_occurrence_id" not in schema:
        return []
    return [c for c in columns if c in schema]


def with_visit_columns(
    df: pl.DataFrame, fill: list[str], where: str = "the events"
) -> tuple[pl.DataFrame, dict[str, int]]:
    """`df` (the events of whole subjects) with every event of a visit given the visit's values of the `fill`
    columns, which `df` must have (`visit_columns_present`), and per column the number of events that got one; row
    and column order are kept. The one implementation of `visit_columns_on_all_events`, for the data shards
    (`rewrite_shard`) and for `OMOP_MEDS.in_process.convert_in_process`; see `OMOP_MEDS.utils.fill_visit_columns`."""
    import polars as pl

    from .utils import event_table

    if not fill:
        return df, {}
    # `min` skips nulls: a visit's value comes from its visit_occurrence event that has one.
    visits = (
        df.lazy()
        .filter(event_table(df.schema) == "visit_occurrence")
        .group_by("visit_occurrence_id")
        .agg(pl.col(c).min().alias(f"_visit_{c}") for c in fill)
    )
    # Only the key is joined (one row per event, in order), so the other columns are not copied.
    values = (
        df.lazy()
        .select("visit_occurrence_id")
        .join(visits, on="visit_occurrence_id", how="left", maintain_order="left")
        .drop("visit_occurrence_id")
        .collect()
    )
    if values.height != df.height:
        raise RuntimeError(f"Joining the visits of {where} changed its number of rows.")
    counts = (
        pl.concat([df.select(fill), values], how="horizontal")
        .select(
            (pl.col(c).is_null() & pl.col(f"_visit_{c}").is_not_null()).sum().alias(c)
            for c in fill
        )
        .row(0, named=True)
    )
    df = df.with_columns(
        pl.coalesce(df[c], values[f"_visit_{c}"]).alias(c) for c in fill
    )
    return df, {c: int(counts[c]) for c in fill}


def rewrite_shard(fp: str, fill: list[str], drop: list[str]) -> dict[str, Any]:
    """Rewrite one data shard to a temporary file next to it: `fill` columns get their visit's value (see
    `OMOP_MEDS.utils.fill_visit_columns`), `drop` columns are left out, row and column order are kept. Returns the
    temporary file (`tmp`), its `size` and `mtime_ns`, per `fill` column the number of events `filled`, and the
    process's peak memory (`peak_rss`). The caller swaps the file in."""
    import polars as pl

    from .resources import peak_rss

    path = Path(fp)
    df = pl.read_parquet(path)
    df, counts = with_visit_columns(df, fill, where=str(path))
    df = df.drop(drop)
    tmp = path.with_name(f".{path.name}.tmp")
    df.write_parquet(tmp)
    st = tmp.stat()
    return {
        "tmp": str(tmp),
        "size": st.st_size,
        "mtime_ns": st.st_mtime_ns,
        "filled": {c: int(counts[c]) for c in fill},
        "peak_rss": peak_rss(),
    }


class _Manifest:
    """The JSON-lines manifest of a `finish_data_shards` run: a header (`fingerprint` of the settings and shards,
    and the columns decided to `drop` and `keep`), then a line per shard done (`shard`, `size`, `mtime_ns` of the
    file written, `filled` counts). A truncated last line (an interrupted append) is ignored."""

    def __init__(self, fp: Path | None) -> None:
        self.fp = fp
        self.header: dict[str, Any] | None = None
        self.done: dict[str, dict[str, Any]] = {}

    def load(self, fingerprint: str) -> None:
        if self.fp is None or not self.fp.is_file():
            return
        lines = []
        for line in self.fp.read_text().splitlines():
            try:
                lines.append(json.loads(line))
            except json.JSONDecodeError:
                continue
        if not lines or lines[0].get("fingerprint") != fingerprint:
            if lines:
                logger.info(
                    f"The settings or shards changed since {self.fp} was written: rewriting every shard."
                )
            return
        self.header = lines[0]
        self.done = {r["shard"]: r for r in lines[1:] if "shard" in r}

    def start(self, header: dict[str, Any]) -> None:
        self.header, self.done = header, {}
        if self.fp is None:
            return
        self.fp.parent.mkdir(parents=True, exist_ok=True)
        tmp = self.fp.with_name(f".{self.fp.name}.tmp")
        tmp.write_text(json.dumps(header) + "\n")
        os.replace(tmp, self.fp)

    def append(self, record: dict[str, Any]) -> None:
        self.done[record["shard"]] = record
        if self.fp is None:
            return
        with self.fp.open("a") as f:
            f.write(json.dumps(record) + "\n")
            f.flush()
            os.fsync(f.fileno())


def finish_data_shards(
    cohort_dir: Path,
    fill_columns: list[str],
    off_columns: list[str],
    work_dir: Path | None = None,
    max_workers: int = 0,
) -> tuple[dict[str, int], list[str]]:
    """Give every event of a visit its visit's values of `fill_columns` and leave out the `off_columns` no event
    has a value in, rewriting each data shard once; returns, per filled column, how many events got a value, and
    the columns left out.

    The same as `OMOP_MEDS.utils.fill_visit_columns` then `OMOP_MEDS.utils.drop_empty_columns`, in one pass:

    1. The off columns that are empty in every shard are found from the Parquet footers' null counts, reading a
       column only where its statistics are missing. A column with a value somewhere is kept, with a warning.
    2. Each shard is read once, filled, and written once without the empty columns (to a temporary file, then
       swapped in), keeping its row and column order. Shards with nothing to change are not rewritten.
    3. Shards are rewritten in spawned worker processes, largest first: as many as fit in the job's CPUs and in
       `OMOP_MEDS.resources.MEMORY_SHARE` of its memory (`OMOP_MEDS.precheck.allocation`,
       `OMOP_MEDS.resources.plan_workers`), at first at `WORKER_BASE_BYTES` plus `WORKER_BYTES_PER_SHARD_BYTE`
       times the largest shard each, then at the workers' measured peak; a killed worker (out of memory?) halves
       them and its shards are rewritten again. `max_workers` above 0 caps them, 1 rewrites in this process. Each
       worker gets its share of the CPUs as `POLARS_MAX_THREADS`.
    4. With `work_dir`, each shard done is recorded in its `MANIFEST_FILE`; a rerun with the same columns and
       shards skips the shards recorded (if they are unchanged since) and keeps the counts and decisions recorded.
       Other settings or shards start over.

    Examples:
        >>> import tempfile
        >>> from datetime import datetime
        >>> import polars as pl
        >>> with tempfile.TemporaryDirectory() as d:
        ...     fp = Path(d, "data", "train", "0.parquet")
        ...     fp.parent.mkdir(parents=True)
        ...     pl.DataFrame({
        ...         "subject_id": [1, 1, 1], "time": [datetime(2020, 1, 1, h) for h in range(3)],
        ...         "code": ["Visit//IP//start", "LOINC//1", "X"], "visit_occurrence_id": [7, 7, None],
        ...         "visit_specialty": ["NUCC//X", None, None], "record_type": [None, None, None],
        ...         "source_block": ["visit_occurrence/visit", "measurement/measurement", "person/gender"],
        ...     }, schema_overrides={"record_type": pl.String}).write_parquet(fp)
        ...     work = Path(d, "work")
        ...     result = finish_data_shards(Path(d), ["visit_specialty"], ["record_type"], work, max_workers=1)
        ...     out = pl.read_parquet(fp)
        ...     rerun = finish_data_shards(Path(d), ["visit_specialty"], ["record_type"], work, max_workers=1)
        >>> result, rerun == result
        (({'visit_specialty': 1}, ['record_type']), True)
        >>> out.columns, out["visit_specialty"].to_list()
        (['subject_id', 'time', 'code', 'visit_occurrence_id', 'visit_specialty', 'source_block'], ['NUCC//X', 'NUCC//X', None])
    """
    data_dir = cohort_dir / "data"
    shards = sorted(data_dir.rglob("*.parquet"))
    rels = [_rel(fp, data_dir) for fp in shards]
    fingerprint = sha256(
        json.dumps(
            {
                "version": MANIFEST_VERSION,
                "fill": list(fill_columns),
                "off": list(off_columns),
                "shards": rels,
            }
        ).encode()
    ).hexdigest()
    manifest = _Manifest(work_dir / MANIFEST_FILE if work_dir is not None else None)
    manifest.load(fingerprint)
    footers = {fp: pq.ParquetFile(fp).metadata for fp in shards}
    names = {fp: footers[fp].schema.to_arrow_schema().names for fp in shards}

    def unchanged(fp: Path, record: dict[str, Any]) -> bool:
        st = fp.stat()
        return (
            st.st_size == record["size"]
            and st.st_mtime_ns == record["mtime_ns"]
            and not set(manifest.header["drop"]) & set(names[fp])
        )

    if manifest.header is not None:
        done = {
            fp
            for fp, rel in zip(shards, rels)
            if rel in manifest.done and unchanged(fp, manifest.done[rel])
        }
        if manifest.done and not done:
            logger.info(
                f"No shard recorded in {manifest.fp} is unchanged: rewriting every shard."
            )
            manifest.header = None
    if manifest.header is None:
        done = set()
        present = [c for c in off_columns if any(c in names[fp] for fp in shards)]
        has_value: set[str] = set()
        for fp in shards:
            if todo := [c for c in present if c not in has_value]:
                empty = _empty_columns(fp, footers[fp], todo)
                has_value |= {c for c, e in empty.items() if not e}
        manifest.start(
            {
                "fingerprint": fingerprint,
                "drop": [c for c in present if c not in has_value],
                "keep": [c for c in present if c in has_value],
            }
        )
    drop: list[str] = manifest.header["drop"]
    if kept := manifest.header["keep"]:
        logger.warning(
            f"Keeping {kept} although their option is off: some events have a value in them (a site spec?)."
        )

    tasks = []
    for fp, rel in zip(shards, rels):
        if fp in done:
            continue
        here = names[fp]
        fill = visit_columns_present(here, fill_columns)
        drop_here = [c for c in drop if c in here]
        if fill or drop_here:
            tasks.append((fp, rel, fill, drop_here))
        else:
            st = fp.stat()
            manifest.append(
                {
                    "shard": rel,
                    "size": st.st_size,
                    "mtime_ns": st.st_mtime_ns,
                    "filled": {},
                }
            )
    tasks.sort(key=lambda t: t[0].stat().st_size, reverse=True)
    _run(tasks, manifest, len(shards), len(done), max_workers)

    filled: dict[str, int] = {}
    for c in fill_columns:
        counts = [r["filled"][c] for r in manifest.done.values() if c in r["filled"]]
        if counts:
            filled[c] = sum(counts)
    if missing := [c for c in fill_columns if c not in filled]:
        logger.warning(
            f"No events have the column(s) {missing} (and a visit_occurrence_id): not filled from visits."
        )
    return filled, list(drop)


def _gib(n: float) -> str:
    return f"{n / 2**30:.1f} GiB"


def _run(
    tasks: list[tuple[Path, str, list[str], list[str]]],
    manifest: _Manifest,
    n_shards: int,
    n_done: int,
    max_workers: int,
) -> None:
    """Rewrite the shards of `tasks` (largest first), recording each in `manifest` before its file is swapped in:
    a crash in between leaves the old shard, which a rerun rewrites again."""
    from .resources import MEMORY_SHARE, current_rss, plan_workers

    def finish(fp: Path, rel: str, result: dict[str, Any]) -> None:
        manifest.append(
            {
                "shard": rel,
                "size": result["size"],
                "mtime_ns": result["mtime_ns"],
                "filled": result["filled"],
            }
        )
        os.replace(result["tmp"], fp)

    head = f"omop_codes_metadata: {n_shards} data shards, {n_done} already done, {len(tasks)} to rewrite"
    if not tasks:
        logger.info(f"{head}.")
        return
    if max_workers == 1 or len(tasks) == 1:
        logger.info(f"{head}, in this process.")
        for fp, rel, fill, drop in tasks:
            finish(fp, rel, rewrite_shard(str(fp), fill, drop))
        return

    from .precheck import allocation

    hw = allocation()
    sizes = [fp.stat().st_size for fp, *_ in tasks]
    plan = {
        "cpus": hw["cpus"],
        "memory_bytes": hw["ram_bytes"],
        "shard_bytes": sizes,
        "per_worker_bytes": WORKER_BASE_BYTES
        + WORKER_BYTES_PER_SHARD_BYTE * max(sizes),
    }
    limit = plan_workers(**plan, max_workers=max_workers, parent_bytes=current_rss())
    budget = MEMORY_SHARE * hw["ram_bytes"]
    if hw["in_job"] and hw["ram_source"] == "physical memory":
        logger.warning(
            "omop_codes_metadata: running in a job whose memory limit is not visible (no cgroup limit or SLURM "
            "variable): the memory budget is taken from the machine's memory."
        )
    logger.info(
        f"{head}: {limit} workers ({hw['cpus']} CPUs {hw['cpu_source']}, {_gib(hw['ram_bytes'])} "
        f"{hw['ram_source']}, budget {_gib(budget)})."
    )
    if limit == 1:
        for fp, rel, fill, drop in tasks:
            finish(fp, rel, rewrite_shard(str(fp), fill, drop))
        return

    queue = deque(range(len(tasks)))  # largest first
    peak = 0
    threads = max(1, hw["cpus"] // limit)
    previous = os.environ.get("POLARS_MAX_THREADS")
    # Workers are spawned (not forked, which is unsafe with Polars' threads) and read their thread count when they
    # import Polars; they are started throughout the run (`MAX_TASKS_PER_CHILD`), so it stays set until the end.
    os.environ["POLARS_MAX_THREADS"] = str(threads)
    try:
        while queue:
            pending: dict[Future, int] = {}
            executor = ProcessPoolExecutor(
                max_workers=limit,
                mp_context=multiprocessing.get_context("spawn"),
                max_tasks_per_child=MAX_TASKS_PER_CHILD,
            )
            # Fewer workers from now on: the running shards finish, then a smaller pool replaces this one, so that
            # no idle worker keeps the memory of its last shard.
            shrink = False
            try:
                while (queue and not shrink) or pending:
                    while queue and not shrink and len(pending) < limit:
                        fp, _, fill, drop = tasks[queue[0]]
                        # Taken off the queue once submitted: submitting to a broken pool raises.
                        pending[executor.submit(rewrite_shard, str(fp), fill, drop)] = (
                            queue.popleft()
                        )
                    finished, _ = wait(pending, return_when=FIRST_COMPLETED)
                    for future in finished:
                        # Popped once done: a shard whose worker was killed is rewritten again.
                        result = future.result()
                        fp, rel, *_ = tasks[pending.pop(future)]
                        finish(fp, rel, result)
                        if result["peak_rss"] > peak and queue:
                            peak = result["peak_rss"]
                            fitting = plan_workers(
                                **plan,
                                max_workers=limit,
                                peak_bytes=peak,
                                parent_bytes=current_rss(),
                            )
                            if fitting < limit:
                                logger.warning(
                                    f"omop_codes_metadata: a worker peaked at {_gib(peak)}: {fitting} workers from "
                                    f"now on (budget {_gib(budget)})."
                                )
                                limit, shrink = fitting, True
            except BrokenProcessPool:
                queue.extendleft(sorted(pending.values(), reverse=True))
                if limit == 1:
                    logger.error(
                        "omop_codes_metadata: the one worker was killed (out of memory?); give the job more memory."
                    )
                    raise
                limit = max(1, limit // 2)
                logger.warning(
                    f"omop_codes_metadata: a worker was killed (out of memory?): rewriting the {len(queue)} shards "
                    f"not done with {limit} workers."
                )
            finally:
                executor.shutdown(wait=True, cancel_futures=True)
    finally:
        if previous is None:
            os.environ.pop("POLARS_MAX_THREADS", None)
        else:
            os.environ["POLARS_MAX_THREADS"] = previous
