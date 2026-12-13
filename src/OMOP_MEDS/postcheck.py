"""`OMOP_MEDS-postcheck` (also `omop-meds-postcheck`): check a MEDS dataset built by OMOP_MEDS for temporal leakage, and profile it.

The counterpart of `omop-meds-precheck`, run on the finished `data/` and `metadata/` of a build. It checks, from the
events alone, the timing rules the conversion promises (the ones its tests check on small data): a visit never ends
before it starts, context is never timed before its anchor, billed rows are not dated inside their stay when
`billing_leak_guard` was on, nothing but demographics is untimed, splits do not share subjects, shards are sorted.
It also reports where events come from, what values and units they carry, and which columns are empty.

Each shard is read with lazy Polars queries, so memory follows the largest shard, not the dataset. The command
checks several shards at once, in worker processes, as many as the job's CPUs and memory allow (`run_checks`,
`--workers`); `--workers 1` checks one at a time. On a cluster, each array task can also check some shards and write
its partial counts (`--part i/n --partial-out`), and `OMOP_MEDS-postcheck merge` combines them; the result is the
same as one run over every shard.

The report holds aggregates only: counts (1 to 10 shown as `"<11"`), shares, years and months, table, column and code names.
Never a subject ID, an exact time or a text value. Partial files hold counts too, and a checksum of the subject IDs
per split instead of the IDs.
"""

from __future__ import annotations

import argparse
import json
import logging
import multiprocessing
import os
import re
import sys
from collections import defaultdict, deque
import tempfile
from collections.abc import Iterable, Mapping, Sequence
from concurrent.futures import FIRST_COMPLETED, ProcessPoolExecutor, wait
from concurrent.futures.process import BrokenProcessPool
from datetime import date, datetime, timedelta
from pathlib import Path
from typing import Any

import polars as pl

from .disclosure import MIN_CELL, Disclosure
from .omop_versions import get_schema_loader
from .pre_meds import find_omop_root, unprefixed_view
from .pre_meds_data_loader import load_raw_file
from .pre_meds_utils import get_table_path, join_concept_lookups
from .utils import event_table

try:
    import resource
except ImportError:  # Windows
    resource = None

logger = logging.getLogger(__name__)

PARTIAL_FORMAT = 2
#: The schema the concept table is read in; it is the same in every supported CDM version.
DEFAULT_SCHEMA = "5.4"
#: Codes whose events carry no time: the static demographics (`person`).
STATIC_PREFIXES = ("GENDER", "RACE", "ETHNICITY")
VISIT_TABLES = ("visit_occurrence", "visit_detail")
#: Context events and the end of their visit (or segment) they must be timed at: (code prefix, visit table, side).
CONTEXT = {
    "ADMITTED_FROM": ("visit_occurrence", "start"),
    "DISCHARGED_TO": ("visit_occurrence", "end"),
    "VISIT_DETAIL_ADMITTED_FROM": ("visit_detail", "start"),
    "VISIT_DETAIL_DISCHARGED_TO": ("visit_detail", "end"),
}
VISIT_ID = {
    "visit_occurrence": "visit_occurrence_id",
    "visit_detail": "visit_detail_id",
}
#: Where an event with a visit ID lies relative to that visit.
TIMING_CLASSES = (
    "before_start",
    "during",
    "at_end",
    "after_end",
    "after_end_1d",
    "no_visit_end",
)
#: Era tables whose events carry a count (`dose_era` carries its constant dose).
ERA_TABLES = ("condition_era", "drug_era")
#: The event column a site spec puts the source of its custom visit times in (`<x>_start_datetime_source`, ...).
TIME_SOURCE = "time_source"
#: Event-per-subject buckets: [2**k, 2**(k+1)).
SEP = "\t"
#: Parallel checking. The workers together may use this share of the job's memory: the rest is headroom for the
#: parent (which holds the merged counts), the page cache and Polars' spikes.
MEMORY_SHARE = 0.65
#: A worker's memory before its first shard is measured: a process with Polars loaded (about 110 MiB) and Polars'
#: fixed costs, plus this many times the size of the largest shard file. Measured peak RSS over a fresh process, on
#: synthetic shards with the output's columns (0.25-8 M events, 3-140 MiB files, 1 and 4 Polars threads): 0.1-0.7
#: GiB in all, 4-8 times the file size above the process at 50-140 MiB files (the streaming engine keeps it low),
#: more for small files whose fixed costs dominate. The estimate takes about twice the measured peak.
WORKER_BASE_BYTES = 512 * 2**20
SHARD_MEMORY_FACTOR = 10
#: A worker process is replaced after this many shards, so that memory its allocator keeps goes back to the system;
#: its peak RSS (`getrusage`) covers all its shards, so the measured peak only errs high.
SHARDS_PER_WORKER_PROCESS = 4
#: With `--workers 0` (automatic), datasets smaller than this are checked in one process: starting workers would take
#: longer than the check.
PARALLEL_MIN_BYTES = 64 * 2**20


def _key(*parts: Any) -> str:
    return SEP.join("" if p is None else str(p) for p in parts)


def _unkey(key: str) -> list[str | None]:
    return [p or None for p in key.split(SEP)]


class Partial:
    """Counts of one or more shards that add up across shards: `counts[section][key]`, plus minima and maxima."""

    def __init__(self) -> None:
        self.counts: dict[str, dict[str, float]] = defaultdict(lambda: defaultdict(int))
        self.mins: dict[str, float] = {}
        self.maxs: dict[str, float] = {}
        self.shards: list[str] = []

    def add(self, section: str, key: str, value: float) -> None:
        if value:
            self.counts[section][key] += value

    def add_rows(self, section: str, df: pl.DataFrame, value: str = "n") -> None:
        """Add `df`'s `value` column under the key of its other columns."""
        keys = [c for c in df.columns if c != value]
        for row in df.iter_rows(named=True):
            self.add(section, _key(*(row[k] for k in keys)), row[value])

    def extreme(self, key: str, lo: float | None, hi: float | None) -> None:
        if lo is not None:
            self.mins[key] = min(lo, self.mins.get(key, lo))
        if hi is not None:
            self.maxs[key] = max(hi, self.maxs.get(key, hi))

    def merge(self, other: Partial) -> Partial:
        for section, counts in other.counts.items():
            for k, v in counts.items():
                self.counts[section][k] += v
        for k, v in other.mins.items():
            self.extreme(k, v, None)
        for k, v in other.maxs.items():
            self.extreme(k, None, v)
        self.shards += other.shards
        return self

    def to_json(self) -> dict[str, Any]:
        return {
            "format": PARTIAL_FORMAT,
            "shards": self.shards,
            "counts": {s: dict(c) for s, c in self.counts.items()},
            "mins": self.mins,
            "maxs": self.maxs,
        }

    @classmethod
    def from_json(cls, data: dict[str, Any]) -> Partial:
        if data.get("format") != PARTIAL_FORMAT:
            raise ValueError(f"not a postcheck partial of format {PARTIAL_FORMAT}")
        p = cls()
        p.shards = list(data["shards"])
        for s, c in data["counts"].items():
            p.counts[s].update(c)
        p.mins, p.maxs = dict(data["mins"]), dict(data["maxs"])
        return p


def shard_files(meds_dir: Path) -> list[Path]:
    """The data shards, `data/<split>/<shard>.parquet`, in a stable order."""
    return sorted((meds_dir / "data").rglob("*.parquet"))


def read_events(meds_dir: Path) -> pl.DataFrame:
    """Every event of the dataset in `meds_dir` in one frame, for small datasets such as the tests' (the post-check
    itself reads one shard at a time). It fails when shards differ in their columns or types, as the post-check's
    `shard_schemas` does: MEDS readers expect one schema. Each event's table is added as `table_name`
    (`OMOP_MEDS.utils.event_table`) when the data has no such column, as from 0.7.0."""
    events = pl.concat([pl.read_parquet(fp) for fp in shard_files(meds_dir)])
    if "table_name" in events.columns:
        return events
    return events.with_columns(event_table(events.schema))


def _col(schema: pl.Schema, name: str, dtype: pl.DataType = pl.String) -> pl.Expr:
    return pl.col(name) if name in schema else pl.lit(None, dtype).alias(name)


def _suffix() -> pl.Expr:
    return pl.col("code").str.extract(r"//(start|end)$").fill_null("-").alias("suffix")


def _prefix() -> pl.Expr:
    return pl.col("code").str.split("//").list.first().alias("prefix")


def visit_intervals(
    events: pl.LazyFrame, table: str = "visit_occurrence"
) -> pl.LazyFrame:
    """Each visit's (or `visit_detail` segment's) start and end, from its //start and //end events: `subject_id`,
    its ID column (a segment's visit too), `start`, `end`."""
    vid = VISIT_ID[table]
    side = pl.col("code").str.extract(r"//(start|end)$")
    visit = (
        [pl.col("visit_occurrence_id").first()]
        if vid != "visit_occurrence_id"
        and "visit_occurrence_id" in events.collect_schema()
        else []
    )
    return (
        events.filter((pl.col("table_name") == table) & side.is_not_null())
        .group_by("subject_id", vid)
        .agg(
            *visit,
            start=pl.col("time").filter(side == "start").min(),
            end=pl.col("time").filter(side == "end").max(),
        )
        .filter(pl.col(vid).is_not_null())
    )


def _collect(lf: pl.LazyFrame) -> pl.DataFrame:
    return lf.collect(engine="streaming")


# ----------------------------------------------------------------------------------------------------------------
# The rules. Each takes the events (of whole subjects: a shard, or a test's output) and counts what breaks it; the
# post-check adds the counts up over the shards, and the tests that check the rule on small inputs call the same
# function, so that both check one definition.


def untimed_events(events: pl.LazyFrame) -> pl.DataFrame:
    """Events without a time other than the static demographics, per table and code prefix (`n`). An untimed event is
    visible at every prediction time."""
    return _collect(
        events.filter(pl.col("time").is_null())
        .group_by("table_name", _prefix())
        .agg(n=pl.len())
        .filter(~pl.col("prefix").is_in(list(STATIC_PREFIXES)))
    )


def interval_counts(intervals: pl.DataFrame) -> dict[str, int]:
    """Of `visit_intervals`: how many (`n`), without an end, and ending before they start."""
    return {
        "n": intervals.height,
        "no_end": int(intervals["end"].is_null().sum()),
        "end_before_start": int((intervals["end"] < intervals["start"]).sum()),
    }


def context_counts(
    events: pl.LazyFrame, intervals: dict[str, pl.DataFrame] | None = None
) -> dict[str, dict[str, int]]:
    """Per context prefix (`CONTEXT`: admission sources, discharge destinations, of visits and segments): its events
    (`n`), those before their anchor (the visit's start or end; a leak), after it (an unknown time at the end of its
    date), and without a visit."""
    schema = events.collect_schema()
    if intervals is None:
        intervals = {
            t: visit_intervals(events, t).collect()
            for t in VISIT_TABLES
            if VISIT_ID[t] in schema
        }
    out = {}
    for prefix, (t, side) in CONTEXT.items():
        if t not in intervals:
            continue
        vid = VISIT_ID[t]
        counts = _collect(
            events.filter(pl.col("code").str.starts_with(prefix + "//"))
            .select("subject_id", vid, "time")
            .join(intervals[t].lazy(), on=["subject_id", vid], how="left")
            .select(
                n=pl.len(),
                before=(pl.col("time") < pl.col(side)).sum(),
                after=(pl.col("time") > pl.col(side)).sum(),
                unanchored=pl.col(side).is_null().sum(),
            )
        ).row(0, named=True)
        if counts["n"]:
            out[prefix] = {k: int(v) for k, v in counts.items()}
    return out


def visit_timing(
    events: pl.LazyFrame, intervals: pl.DataFrame | None = None
) -> pl.DataFrame:
    """Events with a `visit_occurrence_id`, other than the visit's own, by table, record type, condition status and
    where they lie relative to that visit (`TIMING_CLASSES`): `n`."""
    schema = events.collect_schema()
    iv = (visit_intervals(events).collect() if intervals is None else intervals).lazy()
    return _collect(
        events.filter(
            pl.col("visit_occurrence_id").is_not_null()
            & pl.col("time").is_not_null()
            & ~pl.col("table_name").is_in(list(VISIT_TABLES))
            & ~pl.col("code").str.starts_with("ADMITTED_FROM//")
            & ~pl.col("code").str.starts_with("DISCHARGED_TO//")
        )
        .select(
            "subject_id",
            "visit_occurrence_id",
            "time",
            "table_name",
            _col(schema, "record_type"),
            _col(schema, "condition_status"),
        )
        .join(iv, on=["subject_id", "visit_occurrence_id"], how="left")
        .with_columns(
            timing=pl.when(pl.col("end").is_null())
            .then(pl.lit("no_visit_end"))
            .when(pl.col("time") < pl.col("start"))
            .then(pl.lit("before_start"))
            .when(pl.col("time") < pl.col("end"))
            .then(pl.lit("during"))
            .when(pl.col("time") == pl.col("end"))
            .then(pl.lit("at_end"))
            .when(pl.col("time") <= pl.col("end") + timedelta(days=1))
            .then(pl.lit("after_end"))
            .otherwise(pl.lit("after_end_1d"))
        )
        .group_by("table_name", "record_type", "condition_status", "timing")
        .agg(n=pl.len())
    )


def guard_codes(
    rules: Mapping[str, Iterable[int]], concept_df: pl.LazyFrame | None = None
) -> dict[str, set[str]]:
    """The `record_type` and `condition_status` codes of `billing_leak_guard`'s `rules` (`known_at_visit_end`),
    built as the conversion builds them (`join_concept_lookups`): `vocabulary_id//concept_code` for a concept in
    `concept_df` (the OMOP concept table), `concept_id//<id>` for one missing from it.

    Examples:
        >>> concept = pl.LazyFrame({"concept_id": [32821], "vocabulary_id": ["Type Concept"],
        ...                         "concept_code": ["OMOP4976890"]})
        >>> codes = guard_codes({"type_concept_id": [32821, 32019]}, concept)
        >>> sorted(codes["record_type"]), codes["condition_status"]
        (['Type Concept//OMOP4976890', 'concept_id//32019', 'concept_id//32821'], set())
    """
    out = {}
    for column, key in (
        ("type_concept_id", "record_type"),
        ("condition_status_concept_id", "condition_status"),
    ):
        ids = [int(i) for i in rules.get(column, [])]
        # Without the concept, the conversion keeps the ID.
        codes = {f"concept_id//{i}" for i in ids}
        if ids and concept_df is not None:
            lookup = pl.LazyFrame(
                {"guard_concept_id": ids}, schema={"guard_concept_id": pl.Int64}
            )
            built = join_concept_lookups(
                lookup, concept_df, {"guard_concept_id": "code"}
            )
            codes |= set(
                _collect(built.select("guard_code"))["guard_code"].drop_nulls()
            )
        out[key] = codes
    return out


def guarded_inside_stay(
    timing: Iterable[tuple[str, str | None, str | None, str, float]],
    codes: Mapping[str, set[str]],
) -> dict[tuple[str, str | None, str | None], dict[str, float]]:
    """Of `visit_timing` rows (table, record type, condition status, timing, n): the groups whose record type, or
    condition status, is one of `billing_leak_guard`'s (`guard_codes`) with events dated before their visit's end
    (`inside`), and their `n`."""
    types, statuses = (
        codes.get("record_type", set()),
        codes.get("condition_status", set()),
    )
    groups: dict[tuple, dict[str, float]] = defaultdict(lambda: {"inside": 0, "n": 0})
    for table, rtype, cstatus, cls, n in timing:
        if rtype in types or (table == "condition_occurrence" and cstatus in statuses):
            g = groups[(table, rtype, cstatus)]
            g["n"] += n
            if cls in ("before_start", "during"):
                g["inside"] += n
    return {k: v for k, v in groups.items() if v["inside"]}


def preceding_visit_counts(
    events: pl.LazyFrame, intervals: pl.DataFrame | None = None
) -> dict[str, int]:
    """Visit starts with a `preceding_visit_occurrence_id` (`n`): that visit not found, starting later (wrong),
    starting at the same time, and still running at the start (`ends_after_start`)."""
    if "preceding_visit_occurrence_id" not in events.collect_schema():
        return {}
    iv = (visit_intervals(events).collect() if intervals is None else intervals).lazy()
    counts = _collect(
        events.filter(
            (pl.col("table_name") == "visit_occurrence")
            & pl.col("preceding_visit_occurrence_id").is_not_null()
            & pl.col("code").str.ends_with("//start")
        )
        .select("subject_id", "visit_occurrence_id", "preceding_visit_occurrence_id")
        .unique()
        .join(iv, on=["subject_id", "visit_occurrence_id"])
        .join(
            iv.select(
                "subject_id",
                pl.col("visit_occurrence_id").alias("preceding_visit_occurrence_id"),
                pl.col("start").alias("prev_start"),
                pl.col("end").alias("prev_end"),
            ),
            on=["subject_id", "preceding_visit_occurrence_id"],
            how="left",
        )
        .select(
            n=pl.len(),
            missing=pl.col("prev_start").is_null().sum(),
            starts_later=(pl.col("prev_start") > pl.col("start")).sum(),
            same_start=(pl.col("prev_start") == pl.col("start")).sum(),
            ends_after_start=(pl.col("prev_end") > pl.col("start")).sum(),
        )
    ).row(0, named=True)
    return {k: int(v) for k, v in counts.items()}


def _with_birth_and_death(events: pl.LazyFrame) -> pl.LazyFrame:
    timed = pl.col("time").is_not_null()
    anchors = (
        events.filter(pl.col("code").is_in(["MEDS_BIRTH", "MEDS_DEATH"]) & timed)
        .group_by("subject_id")
        .agg(
            birth=pl.col("time").filter(pl.col("code") == "MEDS_BIRTH").min(),
            death=pl.col("time").filter(pl.col("code") == "MEDS_DEATH").min(),
        )
    )
    return (
        events.filter(timed & ~pl.col("code").is_in(["MEDS_BIRTH", "MEDS_DEATH"]))
        .select("subject_id", "time", "table_name", "code")
        .join(anchors, on="subject_id", how="left")
    )


def life_counts(events: pl.LazyFrame) -> pl.DataFrame:
    """Per table: events before their subject's birth, after the death, and more than 30 days after it (`what`, `n`)."""
    return _collect(
        _with_birth_and_death(events)
        .group_by("table_name")
        .agg(
            before_birth=(pl.col("time") < pl.col("birth")).sum(),
            after_death=(pl.col("time") > pl.col("death")).sum(),
            after_death_30d=(
                pl.col("time") > pl.col("death") + timedelta(days=30)
            ).sum(),
        )
        .unpivot(index="table_name", variable_name="what", value_name="n")
    )


def death_cause_counts(events: pl.LazyFrame) -> dict[str, int]:
    """Causes of death (`n`): before the subject's `MEDS_DEATH` (a leak), after it, and without one."""
    counts = _collect(
        _with_birth_and_death(events)
        .filter(pl.col("code").str.starts_with("DEATH_CAUSE//"))
        .select(
            n=pl.len(),
            before=(pl.col("time") < pl.col("death")).sum(),
            after=(pl.col("time") > pl.col("death")).sum(),
            no_death=pl.col("death").is_null().sum(),
        )
    ).row(0, named=True)
    return {k: int(v) for k, v in counts.items()}


def observation_period_counts(events: pl.LazyFrame) -> pl.DataFrame:
    """Per table: events of subjects without observation periods, before the first period's start and after the last
    one's end (`what`, `n`)."""
    timed = pl.col("time").is_not_null()
    periods = (
        events.filter((pl.col("table_name") == "observation_period") & timed)
        .group_by("subject_id")
        .agg(
            first=pl.col("time").filter(pl.col("code").str.ends_with("//start")).min(),
            last=pl.col("time").filter(pl.col("code").str.ends_with("//end")).max(),
        )
    )
    return _collect(
        events.filter(timed & (pl.col("table_name") != "observation_period"))
        .select("subject_id", "time", "table_name")
        .join(periods, on="subject_id", how="left")
        .group_by("table_name")
        .agg(
            no_period=pl.col("first").is_null().sum(),
            before_first=(pl.col("time") < pl.col("first")).sum(),
            after_last=(pl.col("time") > pl.col("last")).sum(),
        )
        .unpivot(index="table_name", variable_name="what", value_name="n")
    )


def note_nlp_counts(events: pl.LazyFrame) -> dict[str, int]:
    """NLP terms (`n`): without their note (by `link_id`), before it (a leak) and after it."""
    if "link_id" not in events.collect_schema():
        return {}
    notes = (
        events.filter(pl.col("table_name") == "note")
        .group_by("subject_id", "link_id")
        .agg(note_time=pl.col("time").max())
    )
    counts = _collect(
        events.filter(pl.col("table_name") == "note_nlp")
        .select("subject_id", "link_id", "time")
        .join(notes, on=["subject_id", "link_id"], how="left")
        .select(
            n=pl.len(),
            no_note=pl.col("note_time").is_null().sum(),
            before_note=(pl.col("time") < pl.col("note_time")).sum(),
            after_note=(pl.col("time") > pl.col("note_time")).sum(),
        )
    ).row(0, named=True)
    return {k: int(v) for k, v in counts.items()}


def era_counts(events: pl.LazyFrame) -> pl.DataFrame:
    """Per era table and start/end: events and those with a `numeric_value` (the era's count, known only at its end)
    (`prefix`, `suffix`, `what`, `n`). By table: builds before 0.7 code eras without the CONDITION_ERA// prefix."""
    return _collect(
        events.filter(pl.col("table_name").is_in(list(ERA_TABLES)))
        .group_by(pl.col("table_name").alias("prefix"), _suffix())
        .agg(events=pl.len(), with_count=pl.col("numeric_value").is_not_null().sum())
        .unpivot(index=["prefix", "suffix"], variable_name="what", value_name="n")
    )


def read_dataset_json(meds_dir: Path) -> dict[str, Any]:
    """`metadata/dataset.json`, or `{}` without one."""
    fp = meds_dir / "metadata" / "dataset.json"
    return json.loads(fp.read_text()) if fp.is_file() else {}


def release_dates(dataset: Mapping[str, Any]) -> dict[str, date]:
    """The data cut-offs `dataset.json` records, the one `after_release` uses first: `dataset_version` when it is
    a date (`YYYY-MM-DD`, e.g. the export date a site names its build by), then the input's `cdm_source`
    `source_release_date` and `cdm_release_date` (the `omop_meds` block). A value that is not a date is left out:
    `cdm_source` is often not updated for a new export, so its dates can be years older than the data.

    Examples:
        >>> release_dates({"dataset_version": "2026-06-03", "omop_meds": {"source_release_date": "2023-06-08"}})
        {'dataset_version': datetime.date(2026, 6, 3), 'source_release_date': datetime.date(2023, 6, 8)}
        >>> release_dates({"dataset_version": "2023-06-08:0.8.0", "omop_meds": {"cdm_release_date": "2023-06-08"}})
        {'cdm_release_date': datetime.date(2023, 6, 8)}
    """
    settings = dataset.get("omop_meds", {})
    candidates = {
        "dataset_version": dataset.get("dataset_version"),
        "source_release_date": settings.get("source_release_date"),
        "cdm_release_date": settings.get("cdm_release_date"),
    }
    out = {}
    for source, value in candidates.items():
        if value is None:
            continue
        text = str(value) if source == "dataset_version" else str(value)[:10]
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
            try:
                out[source] = date.fromisoformat(text)
            except ValueError:
                pass
    return out


def check_shard(
    fp: Path, meds_dir: Path, splits: pl.LazyFrame | None, release: date | None = None
) -> Partial:
    """The partial counts of one shard. Every check is within a subject, and a subject is in one shard. With
    `release`, the events after that date are counted per table and month (`after_release`)."""
    p = Partial()
    rel = fp.relative_to(meds_dir / "data")
    split = rel.parts[0] if len(rel.parts) > 1 else ""
    p.shards.append(str(rel))
    lf = pl.scan_parquet(fp)
    schema = lf.collect_schema()
    # The shard's columns and types as written; every shard must have the same (`shard_schemas`).
    for name, dtype in schema.items():
        p.add("schema", _key(name, dtype), 1)
    # The IDs the checks join on, as integers: a shard that types them otherwise fails `shard_schemas`, and the
    # other checks still run on it.
    ids = [
        c for c in (*VISIT_ID.values(), "preceding_visit_occurrence_id") if c in schema
    ]
    lf = lf.with_columns(pl.col(ids).cast(pl.Int64, strict=False))
    if "table_name" not in schema:
        # From 0.7.0 the table is the first part of `source_block`.
        lf = lf.with_columns(event_table(schema))
        schema = lf.collect_schema()
    lf = lf.with_columns(pl.col("table_name").fill_null("<none>"))
    timed = pl.col("time").is_not_null()

    # --- Profile: events, subjects, columns filled, times, values per table.
    extension = [
        c
        for c in schema
        if c not in ("subject_id", "time", "code", "numeric_value", "table_name")
    ]
    day_time = pl.col("time") - pl.col("time").dt.truncate("1d")
    tables = _collect(
        lf.group_by("table_name").agg(
            n=pl.len(),
            subjects=pl.col("subject_id").n_unique(),
            untimed=pl.col("time").is_null().sum(),
            midnight=(day_time == timedelta(0)).sum(),
            end_of_day=(day_time == timedelta(hours=23, minutes=59, seconds=59)).sum(),
            numeric=pl.col("numeric_value").is_not_null().sum(),
            num_sum=pl.col("numeric_value").cast(pl.Float64).sum(),
            num_sumsq=(pl.col("numeric_value").cast(pl.Float64) ** 2).sum(),
            num_min=pl.col("numeric_value").min(),
            num_max=pl.col("numeric_value").max(),
            min_year=pl.col("time").dt.year().min(),
            max_year=pl.col("time").dt.year().max(),
            **{f"filled:{c}": pl.col(c).is_not_null().sum() for c in extension},
        )
    )
    for row in tables.iter_rows(named=True):
        t = row["table_name"]
        for k, v in row.items():
            if k in ("table_name", "num_min", "num_max", "min_year", "max_year"):
                continue
            p.add("tables", _key(t, k), v or 0)
        p.extreme(_key("numeric", t), row["num_min"], row["num_max"])
        p.extreme(_key("year", t), row["min_year"], row["max_year"])
    p.add_rows(
        "years",
        _collect(
            lf.filter(timed)
            .group_by("table_name", year=pl.col("time").dt.year())
            .agg(n=pl.len())
        ),
    )
    if release is not None:
        after = datetime(release.year, release.month, release.day) + timedelta(days=1)
        p.add_rows(
            "after_release",
            _collect(
                lf.filter(pl.col("time") >= after)
                .group_by("table_name", month=pl.col("time").dt.strftime("%Y-%m"))
                .agg(n=pl.len())
            ),
        )
    p.add_rows(
        "midnights",
        _collect(
            lf.filter(timed)
            .group_by("table_name", _suffix())
            .agg(
                n=pl.len(),
            )
        ),
    )
    p.add_rows(
        "midnights_at_00",
        _collect(
            lf.filter(timed & (day_time == timedelta(0)))
            .group_by("table_name", _suffix())
            .agg(n=pl.len())
        ),
    )
    p.add_rows("codes", _collect(lf.group_by("table_name", "code").agg(n=pl.len())))
    p.add_rows(
        "units",
        _collect(
            lf.filter(pl.col("numeric_value").is_not_null())
            .group_by("code", _col(schema, "unit"))
            .agg(n=pl.len())
        ),
    )
    p.add_rows(
        "record_types",
        _collect(
            lf.group_by("table_name", _col(schema, "record_type")).agg(n=pl.len())
        ),
    )
    if TIME_SOURCE in schema:
        p.add_rows(
            "time_sources",
            _collect(
                lf.filter(pl.col("table_name").is_in(VISIT_TABLES))
                .with_columns(_suffix())
                .filter(pl.col("suffix") != "-")
                .group_by("table_name", "suffix", pl.col(TIME_SOURCE).cast(pl.String))
                .agg(n=pl.len())
            ),
        )
    per_subject = _collect(
        lf.group_by("subject_id")
        .agg(n=pl.len())
        .group_by(bucket=pl.col("n").log(2).floor().cast(pl.Int64))
        .agg(n=pl.len())
    )
    p.add_rows("events_per_subject", per_subject)
    p.add("splits", _key(split, "events"), tables["n"].sum())

    # --- MEDS layout: sorted by subject and time (untimed first), every subject in its split.
    order = _collect(
        lf.select("subject_id", "time")
        .with_columns(
            prev_subject=pl.col("subject_id").shift(1),
            prev_time=pl.col("time").shift(1),
        )
        .select(
            subject_decreases=(pl.col("subject_id") < pl.col("prev_subject")).sum(),
            time_decreases=(
                (pl.col("subject_id") == pl.col("prev_subject"))
                & (
                    (pl.col("time") < pl.col("prev_time"))
                    | (pl.col("time").is_null() & pl.col("prev_time").is_not_null())
                )
            ).sum(),
        )
    ).row(0, named=True)
    for k, v in order.items():
        p.add("order", k, v)
    subjects = lf.select("subject_id").unique()
    p.add("splits", _key(split, "subjects"), _collect(subjects.select(pl.len())).item())
    p.add(
        "splits",
        _key(split, "subject_checksum"),
        _collect(
            subjects.select(pl.col("subject_id").hash(7).cast(pl.UInt64).sum() % 2**61)
        ).item(),
    )
    if splits is not None:
        joined = _collect(
            subjects.join(splits, on="subject_id", how="left").select(
                missing=pl.col("split").is_null().sum(),
                other_split=(
                    pl.col("split").is_not_null() & (pl.col("split") != split)
                ).sum(),
            )
        ).row(0, named=True)
        for k, v in joined.items():
            p.add("split_membership", k, v)

    # --- The rules, one function each (the tests call the same functions).
    p.add_rows("untimed", untimed_events(lf))
    intervals = {
        t: visit_intervals(lf, t).collect()
        for t in VISIT_TABLES
        if VISIT_ID[t] in schema
    }
    for t, iv in intervals.items():
        for k, v in interval_counts(iv).items():
            p.add("intervals", _key(t, k), v)
    for prefix, counts in context_counts(lf, intervals).items():
        for k, v in counts.items():
            p.add("context", _key(prefix, k), v)
    if "visit_occurrence" in intervals:
        iv = intervals["visit_occurrence"]
        p.add_rows("visit_timing", visit_timing(lf, iv))
        for k, v in preceding_visit_counts(lf, iv).items():
            p.add("preceding_visit", k, v)
    p.add_rows("life", life_counts(lf))
    for k, v in death_cause_counts(lf).items():
        p.add("death_cause", k, v)
    p.add_rows("observation_periods", observation_period_counts(lf))
    for k, v in note_nlp_counts(lf).items():
        p.add("note_nlp", k, v)
    p.add_rows("eras", era_counts(lf))
    return p


def _read_splits(meds_dir: Path) -> pl.LazyFrame | None:
    fp = meds_dir / "metadata" / "subject_splits.parquet"
    if not fp.is_file():
        return None
    return pl.scan_parquet(fp).select("subject_id", "split")


def _release(meds_dir: Path) -> date | None:
    return next(iter(release_dates(read_dataset_json(meds_dir)).values()), None)


def check_shards(meds_dir: Path, files: Sequence[Path]) -> Partial:
    """The merged partial counts of `files`, checked one after the other in this process."""
    splits = _read_splits(meds_dir)
    release = _release(meds_dir)
    total = Partial()
    for i, fp in enumerate(files, 1):
        logger.info(f"postcheck: shard {i}/{len(files)}: {fp.relative_to(meds_dir)}")
        total.merge(check_shard(fp, meds_dir, splits, release))
    return total


def validate_metadata(meds_dir: Path) -> None:
    """Fail before any shard is checked when the report could not be made from `metadata/`: `dataset.json` that is
    not a JSON object, `subject_splits.parquet` without `subject_id` and `split`, `codes.parquet` without `code`.
    Each file is optional; `codes.parquet` without `description` is reported, not an error."""
    meta = meds_dir / "metadata"
    fp = meta / "dataset.json"
    if fp.is_file():
        try:
            dataset = json.loads(fp.read_text())
        except json.JSONDecodeError as e:
            raise ValueError(f"{fp} is not valid JSON: {e}") from e
        if not isinstance(dataset, dict):
            raise ValueError(f"{fp} is not a JSON object")
    for name, required in (
        ("subject_splits.parquet", ("subject_id", "split")),
        ("codes.parquet", ("code",)),
    ):
        fp = meta / name
        if not fp.is_file():
            continue
        try:
            columns = set(pl.read_parquet_schema(fp))
        except Exception as e:  # noqa: BLE001 - re-raised with the file named
            raise ValueError(f"{fp} cannot be read as Parquet: {e}") from e
        if missing := [c for c in required if c not in columns]:
            raise ValueError(
                f"{fp} has no column {', '.join(missing)}: it has {sorted(columns)}"
            )
        if name == "codes.parquet" and "description" not in columns:
            logger.warning(
                f"postcheck: {fp} has no description column: codes_metadata reports it, and no code is named "
                "in a shareable report"
            )


def worker_memory_estimate(shard_bytes: int) -> int:
    """The memory one worker is expected to need for a shard file of `shard_bytes` (see `SHARD_MEMORY_FACTOR`).

    Examples:
        >>> worker_memory_estimate(100 * 2**20) / 2**30
        1.4765625
    """
    return WORKER_BASE_BYTES + SHARD_MEMORY_FACTOR * shard_bytes


def plan_workers(
    cpus: int,
    memory_bytes: int,
    shard_bytes: Sequence[int],
    max_workers: int = 0,
    peak_bytes: int | None = None,
    parent_bytes: int = 0,
) -> int:
    """How many shards to check at once: at most one per CPU and per shard, and as many as fit in the memory budget
    (`MEMORY_SHARE` of `memory_bytes`, less what the parent process holds, `parent_bytes`), each needing the peak
    RSS a worker has been measured at (`peak_bytes`), else the estimate for the largest shard
    (`worker_memory_estimate`). `max_workers` (0: none) caps it, e.g. at `--workers` or at the current count, so
    that a measured peak only lowers it. At least 1.

    Examples:
        >>> GiB = 2**30
        >>> plan_workers(8, 200 * GiB, [70 * 2**20] * 1298)  # CPU-bound
        8
        >>> plan_workers(8, 4 * GiB, [70 * 2**20] * 1298)  # memory-bound: 2.6 GiB budget, 1.2 GiB per worker
        2
        >>> plan_workers(8, 200 * GiB, [70 * 2**20] * 1298, max_workers=8, peak_bytes=40 * GiB)
        3
        >>> plan_workers(8, 200 * GiB, [70 * 2**20] * 3)  # no more workers than shards
        3
    """
    budget = int(MEMORY_SHARE * memory_bytes) - parent_bytes
    per_worker = peak_bytes or worker_memory_estimate(max(shard_bytes, default=0))
    n = min(cpus, len(shard_bytes), budget // max(per_worker, 1))
    if max_workers:
        n = min(n, max_workers)
    return max(1, n)


def _peak_rss() -> int:
    """This process's peak resident memory, in bytes (0 where unknown)."""
    if resource is None:
        return 0
    peak = resource.getrusage(resource.RUSAGE_SELF).ru_maxrss
    return (
        peak if sys.platform == "darwin" else peak * 1024
    )  # bytes on macOS, kilobytes on Linux


def _current_rss() -> int:
    """This process's resident memory now (Linux), else its peak."""
    try:
        for line in Path("/proc/self/status").read_text().splitlines():
            if line.startswith("VmRSS:"):
                return int(line.split()[1]) * 1024
    except OSError:
        pass
    return _peak_rss()


def _check_shard_task(
    fp: str, meds_dir: str, release: str | None
) -> tuple[dict[str, Any], int]:
    """A worker's task: the partial counts of one shard, as JSON-ready data (a `Partial` holds lambdas, which do not
    pickle), and the worker's peak RSS."""
    root = Path(meds_dir)
    p = check_shard(
        Path(fp),
        root,
        _read_splits(root),
        None if release is None else date.fromisoformat(release),
    )
    return p.to_json(), _peak_rss()


def _gib(n: float) -> str:
    return f"{n / 2**30:.1f} GiB"


def check_shards_parallel(
    meds_dir: Path,
    files: Sequence[Path],
    workers: int,
    cpus: int,
    memory_bytes: int,
) -> Partial:
    """The merged partial counts of `files`, checked by `workers` processes at once, the largest shards first so
    that the peak shows early. Each worker uses `cpus // workers` Polars threads. When a worker's measured peak RSS
    times the workers would exceed the memory budget (`plan_workers`), fewer shards are checked at once from then on;
    when a worker is killed (e.g. by the kernel's out-of-memory killer), the shards not done are checked again with
    half as many. The counts are those of `check_shards`."""
    release = _release(meds_dir)
    release_arg = None if release is None else release.isoformat()
    sizes = [fp.stat().st_size for fp in files]
    queue = deque(sorted(range(len(files)), key=lambda i: -sizes[i]))
    total = Partial()
    done, peak, limit = 0, 0, workers
    threads = max(1, cpus // workers)
    previous = os.environ.get("POLARS_MAX_THREADS")
    # Workers are spawned (not forked, which is unsafe with Polars' threads) and read their thread count when they
    # import Polars; they are started throughout the run (`SHARDS_PER_WORKER_PROCESS`), so it stays set until the end.
    os.environ["POLARS_MAX_THREADS"] = str(threads)
    try:
        while queue:
            pending: dict[Any, int] = {}
            executor = ProcessPoolExecutor(
                max_workers=limit,
                mp_context=multiprocessing.get_context("spawn"),
                max_tasks_per_child=SHARDS_PER_WORKER_PROCESS,
            )
            # Fewer workers from now on: the running shards finish, then a smaller pool replaces this one, so that
            # no idle worker keeps the memory of its last shard.
            shrink = False
            try:
                while (queue and not shrink) or pending:
                    while queue and not shrink and len(pending) < limit:
                        # Taken off the queue once submitted: submitting to a broken pool raises.
                        task = executor.submit(
                            _check_shard_task,
                            str(files[queue[0]]),
                            str(meds_dir),
                            release_arg,
                        )
                        pending[task] = queue.popleft()
                    finished, _ = wait(pending, return_when=FIRST_COMPLETED)
                    for task in finished:
                        # Popped once done: a shard whose worker was killed is checked again.
                        partial, task_peak = task.result()
                        i = pending.pop(task)
                        total.merge(Partial.from_json(partial))
                        done += 1
                        logger.info(
                            f"postcheck: shard {done}/{len(files)} ({limit} workers): "
                            f"{files[i].relative_to(meds_dir)}"
                        )
                        if task_peak > peak and queue:
                            peak = task_peak
                            fitting = plan_workers(
                                cpus,
                                memory_bytes,
                                sizes,
                                max_workers=limit,
                                peak_bytes=peak,
                                parent_bytes=_current_rss(),
                            )
                            if fitting < limit:
                                logger.warning(
                                    f"postcheck: a worker peaked at {_gib(peak)}: {fitting} workers from now on "
                                    f"(budget {_gib(MEMORY_SHARE * memory_bytes)})"
                                )
                                limit, shrink = fitting, True
            except BrokenProcessPool:
                queue.extendleft(sorted(pending.values(), key=lambda i: sizes[i]))
                if limit == 1:
                    logger.error(
                        "postcheck: the one worker was killed (out of memory?); give the job more memory"
                    )
                    raise
                limit = max(1, limit // 2)
                logger.warning(
                    f"postcheck: a worker was killed (out of memory?): checking the {len(queue)} shards not done "
                    f"again with {limit} workers"
                )
            finally:
                executor.shutdown(wait=True, cancel_futures=True)
    finally:
        if previous is None:
            os.environ.pop("POLARS_MAX_THREADS", None)
        else:
            os.environ["POLARS_MAX_THREADS"] = previous
    # The shards in the order of a serial run.
    order = {str(fp.relative_to(meds_dir / "data")): k for k, fp in enumerate(files)}
    total.shards.sort(key=lambda s: order.get(s, len(order)))
    return total


def run_checks(
    meds_dir: Path,
    files: Sequence[Path],
    workers: int = 0,
    memory_gb: float | None = None,
) -> Partial:
    """Check `files`: with `workers` 1 one after the other in this process (`check_shards`); otherwise in parallel
    (`check_shards_parallel`) with as many workers as the CPUs and memory allow (`plan_workers`, at most `workers`
    when given). CPUs and memory are those of the job (`precheck.allocation`: LSF, SLURM, cgroups), else the
    machine's; `memory_gb` overrides the memory."""
    if workers == 1 or len(files) <= 1:
        return check_shards(meds_dir, files)
    from .precheck import allocation

    hw = allocation(memory_gb=memory_gb)
    sizes = [fp.stat().st_size for fp in files]
    n = plan_workers(
        hw["cpus"],
        hw["ram_bytes"],
        sizes,
        max_workers=workers,
        parent_bytes=_current_rss(),
    )
    if workers == 0 and sum(sizes) < PARALLEL_MIN_BYTES:
        n = 1
    if hw["in_job"] and hw["ram_source"] == "physical memory":
        logger.warning(
            "postcheck: running in a job whose memory limit is not visible (no cgroup limit or SLURM variable): "
            "the budget is taken from the machine's memory; pass the job's memory with --memory-gb"
        )
    logger.info(
        f"postcheck: {hw['cpus']} CPUs ({hw['cpu_source']}), {_gib(hw['ram_bytes'])} ({hw['ram_source']}); "
        f"{n} workers x {max(1, hw['cpus'] // n)} Polars threads, budget {_gib(MEMORY_SHARE * hw['ram_bytes'])}, "
        f"~{_gib(worker_memory_estimate(max(sizes)))} per worker for the largest shard ({max(sizes) / 2**20:.0f} MiB)"
        + (f" (--workers {workers})" if workers else "")
    )
    if n == 1:
        return check_shards(meds_dir, files)
    return check_shards_parallel(meds_dir, files, n, hw["cpus"], hw["ram_bytes"])


# ----------------------------------------------------------------------------------------------------------------
# The report: the checks and the profile, from merged counts and metadata/.


def omop_guard_codes(
    omop_dir: Path | None, rules: Mapping[str, Iterable[int]]
) -> tuple[dict[str, set[str]], bool]:
    """`guard_codes` with the concept table of the OMOP input in `omop_dir`, read as the conversion reads it (any
    layout it accepts); and whether that table was found."""
    if omop_dir is None or not rules:
        return guard_codes(rules), False
    with tempfile.TemporaryDirectory() as tmp:
        root = unprefixed_view(find_omop_root(omop_dir), Path(tmp) / "view")
        fp = get_table_path(root, "concept")
        concept = load_raw_file(fp, get_schema_loader(DEFAULT_SCHEMA)) if fp else None
        if concept is None:
            logger.warning(
                "postcheck: no concept table in --omop-dir; record types are matched by concept_id// only"
            )
            return guard_codes(rules), False
        return guard_codes(rules, concept), True


def _check(
    cid: str, title: str, status: str, explanation: str, **detail: Any
) -> dict[str, Any]:
    return {
        "id": cid,
        "title": title,
        "status": status,
        "explanation": explanation,
        **detail,
    }


def report(
    p: Partial,
    meds_dir: Path,
    omop_dir: Path | None = None,
    min_cell: int = MIN_CELL,
    top_codes: int = 20,
    exact: bool = False,
) -> dict[str, Any]:
    """The checks (`pass`, `warn`, `fail`, `info`, `skipped`) and the profile, from the merged counts: shareable, or
    with `exact` everything (see `Disclosure`)."""
    c = p.counts
    dataset = read_dataset_json(meds_dir)
    settings = dataset.get("omop_meds", {})
    codes_fp = meds_dir / "metadata" / "codes.parquet"
    meta = None
    if codes_fp.is_file():
        # `description` is optional in MEDS: without it no code counts as described (none is named in a shareable
        # report), and the codes_metadata check says the column is missing.
        columns = [
            c for c in ("code", "description") if c in pl.read_parquet_schema(codes_fp)
        ]
        meta = pl.read_parquet(codes_fp, columns=columns)
    has_description = meta is not None and "description" in meta.columns
    described = (
        set(meta.filter(pl.col("description").is_not_null())["code"])
        if has_description
        else set()
    )
    d = Disclosure(exact, min_cell, described)
    min_cell = d.min_cell
    S = d.count
    checks: list[dict[str, Any]] = []

    table_rows: dict[str, dict[str, float]] = defaultdict(dict)
    for k, v in c["tables"].items():
        t, what = _unkey(k)
        table_rows[t][what] = v
    n_events = sum(r.get("n", 0) for r in table_rows.values())

    # Layout.
    order = c["order"]
    bad_order = order.get("subject_decreases", 0) + order.get("time_decreases", 0)
    n_shards = len(p.shards)
    types: dict[str, dict[str, int]] = defaultdict(dict)
    for k, v in c["schema"].items():
        column, dtype = _unkey(k)
        types[column][dtype] = int(v)
    mismatched = {
        column: {
            "types": by_type,
            "shards_without_it": n_shards - sum(by_type.values()),
        }
        for column, by_type in types.items()
        if len(by_type) > 1 or sum(by_type.values()) < n_shards
    }
    checks.append(
        _check(
            "shard_schemas",
            "Every shard has the same columns and types",
            "fail" if mismatched else "pass",
            "MEDS readers expect one schema for the dataset: a column missing from some shards, or typed differently "
            "in them, fails a strict reader or is silently filled or cast by a loose one. Counts are of shards.",
            columns=sorted(types),
            mismatched_columns=mismatched,
        )
    )
    checks.append(
        _check(
            "sorted",
            "Shards are sorted by subject and time",
            "fail" if bad_order else "pass",
            "MEDS shards are sorted by subject_id, then time (untimed events first). Tools that read events in order "
            "would otherwise see later events first.",
            out_of_order=S(bad_order),
        )
    )
    split_rows: dict[str, dict[str, float]] = defaultdict(dict)
    for k, v in c["splits"].items():
        s, what = _unkey(k)
        split_rows[s or ""][what] = v
    splits_fp = meds_dir / "metadata" / "subject_splits.parquet"
    membership = c.get("split_membership", {})
    status, detail = "skipped", {}
    if splits_fp.is_file():
        sp = pl.read_parquet(splits_fp, columns=["subject_id", "split"])
        dup = sp.height - sp["subject_id"].n_unique()
        expected = dict(
            sp.group_by("split")
            .agg(
                subjects=pl.len(),
                checksum=pl.col("subject_id").hash(7).cast(pl.UInt64).sum() % 2**61,
            )
            .select("split", pl.struct("subjects", "checksum"))
            .iter_rows()
        )
        # A subject in two shards of one split, or one in the data but not the splits, changes the checksum.
        mismatched = (
            sorted(
                s
                for s, row in split_rows.items()
                if s in expected
                and (
                    int(row.get("subjects", 0)) != expected[s]["subjects"]
                    or int(row.get("subject_checksum", 0)) % 2**61
                    != expected[s]["checksum"]
                )
            )
            if not p.shards or len(p.shards) == len(shard_files(meds_dir))
            else []
        )
        bad = (
            dup
            + membership.get("missing", 0)
            + membership.get("other_split", 0)
            + len(mismatched)
        )
        status = "fail" if bad else "pass"
        detail = {
            "subjects_in_more_than_one_split": S(dup),
            "subjects_not_in_subject_splits": S(membership.get("missing", 0)),
            "subjects_in_another_splits_shard": S(membership.get("other_split", 0)),
            "splits_whose_subjects_differ_from_subject_splits": mismatched,
        }
    checks.append(
        _check(
            "splits",
            "No subject is in more than one split",
            status,
            "A subject in two splits (or two shards) leaks its events between training and evaluation.",
            **detail,
        )
    )

    # Untimed events.
    untimed = {
        tuple(_unkey(k)): v
        for k, v in c["untimed"].items()
        if _unkey(k)[1] not in STATIC_PREFIXES
    }
    checks.append(
        _check(
            "untimed",
            "Only the static demographics are untimed",
            "fail" if untimed else "pass",
            "An untimed (static) event is visible at every prediction time; anything but gender, race and "
            "ethnicity known only later would leak.",
            untimed_by_table_and_prefix={
                _key(*k).replace(SEP, " / "): S(v) for k, v in untimed.items()
            },
        )
    )

    # Visits.
    iv: dict[str, dict[str, float]] = defaultdict(dict)
    for k, v in c["intervals"].items():
        t, what = _unkey(k)
        iv[t][what] = v
    bad = {t: r.get("end_before_start", 0) for t, r in iv.items()}
    checks.append(
        _check(
            "visit_end_before_start",
            "No visit or segment ends before it starts",
            "fail" if any(bad.values()) else ("pass" if iv else "skipped"),
            "A //end before its //start reveals the stay's length (and discharge) at admission.",
            **{
                t: {
                    "intervals": S(r.get("n", 0)),
                    "end_before_start": S(r.get("end_before_start", 0)),
                    "without_end": S(r.get("no_end", 0)),
                }
                for t, r in iv.items()
            },
        )
    )
    ctx: dict[str, dict[str, float]] = defaultdict(dict)
    for k, v in c["context"].items():
        prefix, what = _unkey(k)
        ctx[prefix][what] = v
    early = sum(r.get("before", 0) for r in ctx.values())
    checks.append(
        _check(
            "context_at_anchor",
            "Admission sources at the start, discharge destinations at the end",
            "fail" if early else ("pass" if ctx else "skipped"),
            "ADMITTED_FROM must not precede its visit's start, DISCHARGED_TO must not precede its end; earlier, they "
            "leak the visit's outcome. Later is no leak: with unknown times, an admission source is at the end of "
            "the start's date while the start falls back to 00:00.",
            **{
                prefix: {
                    "events": S(r.get("n", 0)),
                    "before_anchor": S(r.get("before", 0)),
                    "after_anchor": S(r.get("after", 0)),
                    "visit_not_found": S(r.get("unanchored", 0)),
                }
                for prefix, r in ctx.items()
            },
        )
    )

    # Billing guard: rows of the guard's types inside their stay.
    timing: dict[tuple, dict[str, float]] = defaultdict(
        lambda: dict.fromkeys(TIMING_CLASSES, 0)
    )
    for k, v in c["visit_timing"].items():
        t, rtype, status_, cls = _unkey(k)
        timing[(t, rtype, status_)][cls] += v
    rules = settings.get("known_at_visit_end") or {}
    codes, concepts_found = omop_guard_codes(omop_dir, rules)
    rows = [
        (t, r, st, cls, n) for (t, r, st), by in timing.items() for cls, n in by.items()
    ]
    early_guarded: dict[str, dict[str, Any]] = {}
    for (t, rtype, cstatus), g in guarded_inside_stay(rows, codes).items():
        label = f"{t} / {d.label(rtype)}" + (
            f" / {d.label(cstatus)}" if cstatus else ""
        )
        early_guarded[label] = {
            "inside_stay": S(g["inside"]),
            "share": d.share(g["inside"], g["n"]),
        }
    guard_on = settings.get("billing_leak_guard")
    # Without a `record_type` column (off by default) no row can be matched to the guard's rules: nothing checked.
    has_record_types = any(r for (_, r, _) in timing)
    resolvable = concepts_found or any(
        r and r.startswith("concept_id//") for (_, r, _) in timing
    )
    checks.append(
        _check(
            "billing_guard",
            "Rows known only at their visit's end are not dated inside the stay",
            (
                "skipped"
                if not guard_on or not has_record_types
                else (
                    "fail"
                    if early_guarded
                    else ("pass" if resolvable or not rules else "skipped")
                )
            ),
            "With billing_leak_guard on, billing and claim records and discharge diagnoses are moved to their "
            "visit's end. Skipped when the guard was off (see record_type_timing), when the build has no "
            "record_type column (record_type=true, off by default), or when record types cannot be matched to the "
            "guard's concept ids (pass --omop-dir for the concept table).",
            billing_leak_guard=guard_on,
            guarded_rows_inside_their_stay=early_guarded,
        )
    )

    # Context and NLP: at their anchors.
    dc = c["death_cause"]
    checks.append(
        _check(
            "death_cause_at_death",
            "Causes of death at the death",
            "fail"
            if dc.get("before")
            else (
                "warn"
                if dc.get("after") or dc.get("no_death")
                else ("pass" if dc.get("n") else "skipped")
            ),
            "A cause of death before MEDS_DEATH announces the death.",
            events=S(dc.get("n", 0)),
            before_death=S(dc.get("before", 0)),
            after_death=S(dc.get("after", 0)),
            without_death=S(dc.get("no_death", 0)),
        )
    )
    nlp = c.get("note_nlp", {})
    checks.append(
        _check(
            "note_nlp_at_note",
            "NLP terms at their note's time",
            "fail"
            if nlp.get("before_note")
            else (
                "warn"
                if nlp.get("after_note") or nlp.get("no_note")
                else ("pass" if nlp.get("n") else "skipped")
            ),
            "A term extracted from a note must not be known before the note.",
            events=S(nlp.get("n", 0)),
            before_note=S(nlp.get("before_note", 0)),
            after_note=S(nlp.get("after_note", 0)),
            note_not_found=S(nlp.get("no_note", 0)),
        )
    )

    # Eras.
    eras: dict[str, dict[str, float]] = defaultdict(dict)
    for k, v in c["eras"].items():
        prefix, suffix, what = _unkey(k)
        eras[f"{prefix}//{suffix}"][what] = v
    counted_starts = {
        k: r.get("with_count", 0) for k, r in eras.items() if k.endswith("//start")
    }
    checks.append(
        _check(
            "era_values",
            "Era starts do not carry what is known only at the era's end",
            "warn" if any(counted_starts.values()) else ("pass" if eras else "skipped"),
            "An era's occurrence or exposure count (numeric_value) is known only when the era ends, and an era is "
            "known to have ended only after its persistence window (30 days in the OHDSI build) has passed without "
            "a new occurrence. Exclude era events, or their values, from features at times inside the era.",
            **{
                k: {
                    "events": S(r.get("events", 0)),
                    "with_count": S(r.get("with_count", 0)),
                }
                for k, r in eras.items()
            },
        )
    )

    # Birth, death, observation periods, release date.
    life: dict[str, dict[str, float]] = defaultdict(dict)
    for k, v in c["life"].items():
        t, what = _unkey(k)
        life[t][what] = v
    before_birth = sum(r.get("before_birth", 0) for r in life.values())
    after_death = sum(r.get("after_death_30d", 0) for r in life.values())
    checks.append(
        _check(
            "life",
            "Events between birth and death",
            "warn" if before_birth or after_death else "pass",
            "Events before birth are data errors; events more than 30 days after death (claims and billing can "
            "trail it) reveal the death to a model that sees them, e.g. in a mortality task's history.",
            **{
                t: {k: S(v) for k, v in r.items()}
                for t, r in life.items()
                if any(r.values())
            },
        )
    )
    op: dict[str, dict[str, float]] = defaultdict(dict)
    for k, v in c["observation_periods"].items():
        t, what = _unkey(k)
        op[t][what] = v
    checks.append(
        _check(
            "observation_periods",
            "Events inside the observation periods",
            "info" if "observation_period" in table_rows else "skipped",
            "Events outside every observation period of their subject (from the first period start to the last "
            "end); a cohort built on observation periods misses or mistimes them.",
            **{
                t: {
                    **{k: S(v) for k, v in r.items()},
                    "share_outside": d.share(
                        r.get("before_first", 0) + r.get("after_last", 0),
                        table_rows[t].get("n", 0),
                    ),
                }
                for t, r in op.items()
                if any(r.values())
            },
        )
    )
    releases = release_dates(dataset)
    release_source, release = next(iter(releases.items()), (None, None))
    late: dict[str, int] = defaultdict(int)
    late_months: dict[str, int] = defaultdict(int)
    for k, v in c["after_release"].items():
        t, month = _unkey(k)
        late[t] += v
        late_months[month] += v
    checks.append(
        _check(
            "after_release",
            "No events after the source's release date",
            "warn" if late else ("pass" if release else "skipped"),
            "Events after the data cut-off are future-dated or shifted wrongly. The cut-off is dataset_version "
            "when it is a date (YYYY-MM-DD, e.g. the export date), else cdm_source's source_release_date, else its "
            "cdm_release_date (release_source says which); cdm_source is often not updated for a new export. "
            "Counts are of events after the release date, per table and per month (months with fewer than "
            f"{min_cell} events are not shown).",
            release=None if release is None else release.isoformat(),
            release_source=release_source,
            other_release_dates={
                s: r.isoformat() for s, r in releases.items() if r != release
            },
            events_after_release=S(sum(late.values())),
            events_after_release_by_table={t: S(v) for t, v in sorted(late.items())},
            events_after_release_by_month={
                m: S(v)
                for m, v in sorted(late_months.items())
                if d.exact or v >= min_cell
            },
        )
    )

    # Timing of events with a visit, per table and record type: informative, the basis of the guard check.
    rt_timing: dict[str, dict[str, Any]] = {}
    for (t, rtype, _), cls in sorted(
        timing.items(), key=lambda kv: (-sum(kv[1].values()), _key(*kv[0]))
    ):
        key = f"{t} / {d.label(rtype)}"
        acc = rt_timing.setdefault(key, dict.fromkeys(TIMING_CLASSES, 0))
        for k, v in cls.items():
            acc[k] += v
    record_type_timing = {}
    for key, cls in rt_timing.items():
        n = sum(cls.values())
        if n < min_cell:
            continue
        record_type_timing[key] = {
            "events": S(n),
            **{f"share_{k}": d.share(v, n) for k, v in cls.items() if v},
        }
    prev = c.get("preceding_visit", {})
    checks.append(
        _check(
            "preceding_visit",
            "The previous visit never starts after the visit",
            "fail"
            if prev.get("starts_later")
            else ("pass" if prev.get("n") else "skipped"),
            "preceding_visit_occurrence_id is an ID, not a time window: the previous visit can still be running "
            "(ends_after_start). Joining on it can reach events after the current admission.",
            visits=S(prev.get("n", 0)),
            previous_not_found=S(prev.get("missing", 0)),
            previous_starts_later=S(prev.get("starts_later", 0)),
            previous_same_start=S(prev.get("same_start", 0)),
            previous_ends_after_start=S(prev.get("ends_after_start", 0)),
            share_overlapping=d.share(
                prev.get("ends_after_start", 0), prev.get("n", 0)
            ),
        )
    )
    checks.append(
        _check(
            "record_type_timing",
            "Where events with a visit lie relative to it, per record type",
            "info",
            "Shares of each table's events (by record type) dated before the visit's start, during it, at its end, "
            "after it (within a day) or more than a day after. Billing-like types dated 'during' would leak "
            "discharge information into the stay; events far outside their visit show that visit IDs are not "
            "time windows.",
            by_table_and_record_type=record_type_timing,
        )
    )

    # Where custom visit times come from, when the site spec records it.
    sources: dict[str, dict[str, float]] = defaultdict(lambda: defaultdict(int))
    for k, v in c["time_sources"].items():
        t, side, source = _unkey(k)
        sources[f"{t}//{side}"][d.label(source) or "<none>"] += v
    checks.append(
        _check(
            "visit_time_sources",
            "Where visit start and end times come from",
            "info" if sources else "skipped",
            f"Shares of visit (and segment) //start and //end events by their {TIME_SOURCE} column, which a site "
            "spec fills from the <x>_start_datetime_source and <x>_end_datetime_source columns that custom visit "
            "times (start_datetime_cols, end_datetime_cols) add: a listed column, the CDM column, date (no time), "
            "end_of_date (an end time before the start, treated as unknown) or moved_to_start (an end date before "
            "the start date). Skipped without that column.",
            **{
                k: {"events": S(sum(by.values())), **d.counted(by, sum(by.values()))}
                for k, by in sorted(sources.items())
            },
        )
    )

    # Codes covered by codes.parquet.
    codes_in_data = {_unkey(k)[1] for k in c["codes"]}
    if meta is not None:
        missing = codes_in_data - set(meta["code"])
        if has_description:
            undescribed = codes_in_data & set(
                meta.filter(pl.col("description").is_null())["code"]
            )
            descriptions = {
                "without_description": len(undescribed),
                "share_without_description": d.share(
                    len(undescribed), len(codes_in_data)
                ),
            }
        else:
            descriptions = {"without_description": "missing in metadata"}
        checks.append(
            _check(
                "codes_metadata",
                "Every code is in codes.parquet",
                "warn" if missing or not has_description else "pass",
                "Codes missing from metadata/codes.parquet have no description or parents. Warns as well when "
                "codes.parquet has no description column.",
                codes=len(codes_in_data),
                missing=len(missing),
                **descriptions,
            )
        )

    profile = _profile(c, table_rows, split_rows, p, n_events, d, top_codes)
    worst = max(
        (
            ("info", "skipped", "pass", "warn", "fail").index(x["status"])
            for x in checks
        ),
        default=0,
    )
    return {
        "dataset": {
            k: dataset.get(k)
            for k in (
                "dataset_name",
                "dataset_version",
                "etl_name",
                "etl_version",
                "meds_version",
            )
        },
        "settings": {
            k: settings.get(k)
            for k in (
                "omop_version",
                "midnight_is_unknown_time",
                "billing_leak_guard",
                "record_type",
                "prefer_source",
            )
            if k in settings
        },
        "disclosure": d.describe(
            [
                f"years only with {d.min_cell}+ events",
                "source-value text replaced by <text>",
                "only concept-built codes named",
                "units not named",
            ]
        ),
        "shards": len(p.shards),
        "status": ("info", "skipped", "pass", "warn", "fail")[worst],
        "checks": checks,
        "profile": profile,
    }


def _by_count(item: tuple[str | None, float]) -> tuple[float, str]:
    """Most frequent first, ties by name: shard counts come in no fixed order (Polars' `group_by`), and the
    report must not depend on it."""
    return -item[1], item[0] or ""


def _profile(
    c, table_rows, split_rows, p, n_events, d: Disclosure, top_codes
) -> dict[str, Any]:
    S, min_cell = d.count, d.min_cell
    years: dict[str, dict[str, Any]] = defaultdict(dict)
    for k, v in c["years"].items():
        t, y = _unkey(k)
        years[t][y] = v
    tables = {}
    for t, r in sorted(
        table_rows.items(), key=lambda kv: (-kv[1].get("n", 0), kv[0] or "")
    ):
        n = r.get("n", 0)
        numeric = r.get("numeric", 0)
        mean = r.get("num_sum", 0) / numeric if numeric else None
        var = r.get("num_sumsq", 0) / numeric - mean**2 if numeric else None
        if d.exact:
            lo, hi = p.mins.get(_key("year", t)), p.maxs.get(_key("year", t))
        else:
            # The span of the years with enough events: a lone event's year is not shown.
            shown = [int(y) for y, v in years.get(t, {}).items() if v >= min_cell]
            lo, hi = (min(shown), max(shown)) if shown else (None, None)
        lo_value, hi_value = (
            p.mins.get(_key("numeric", t)),
            p.maxs.get(_key("numeric", t)),
        )
        tables[t] = {
            "events": S(n),
            "share_of_events": d.share(n, n_events),
            "subjects_summed_over_shards": S(r.get("subjects", 0)),
            "share_untimed": d.share(r.get("untimed", 0), n),
            "share_at_00:00:00": d.share(r.get("midnight", 0), n),
            "share_at_23:59:59": d.share(r.get("end_of_day", 0), n),
            "years": None if lo is None else f"{int(lo)}-{int(hi)}",
            "numeric_value": {
                "share_filled": d.share(numeric, n),
                **(
                    {
                        "mean": round(mean, 4),
                        "std": round(max(var, 0) ** 0.5, 4),
                        **({"min": lo_value, "max": hi_value} if d.exact else {}),
                    }
                    if numeric and numeric >= min_cell
                    else {}
                ),
            },
            "share_filled": {
                k.removeprefix("filled:"): d.share(v, n)
                for k, v in sorted(r.items())
                if k.startswith("filled:") and v
            },
        }
    midnights = {}
    for k, v in c["midnights"].items():
        t, suffix = _unkey(k)
        at = c["midnights_at_00"].get(k, 0)
        if at:
            midnights[f"{t} {suffix}"] = {
                "timed": S(v),
                "share_at_00:00:00": d.share(at, v),
            }
    codes_by_table: dict[str, list[tuple[str, float]]] = defaultdict(list)
    for k, v in c["codes"].items():
        t, code = _unkey(k)
        codes_by_table[t].append((code, v))
    units: dict[str, dict[str, float]] = defaultdict(dict)
    for k, v in c["units"].items():
        code, unit = _unkey(k)
        units[code][unit] = v
    multi = {code: u for code, u in units.items() if len(u) > 1}
    record_types: dict[str, dict[str, Any]] = defaultdict(dict)
    for k, v in c["record_types"].items():
        t, rtype = _unkey(k)
        label = d.label(rtype) or "<none>"
        record_types[t][label] = record_types[t].get(label, 0) + v
    buckets = {int(_unkey(k)[0]): v for k, v in c["events_per_subject"].items()}
    return {
        "events": n_events,
        "splits": {
            s or "<root>": {k: S(v) for k, v in r.items() if k != "subject_checksum"}
            for s, r in sorted(split_rows.items())
        },
        "events_per_subject": {
            f"{2**b}-{2 ** (b + 1) - 1}": S(v) for b, v in sorted(buckets.items())
        },
        "tables": tables,
        "years": {
            t: {y: S(v) for y, v in sorted(ys.items()) if v >= min_cell}
            for t, ys in years.items()
        },
        "midnights_by_table_and_suffix": midnights,
        "codes": {
            t: {
                "distinct": len(cs),
                **(
                    {
                        "top": {
                            code: S(v)
                            for code, v in sorted(
                                (x for x in cs if d.listable(x[0])), key=_by_count
                            )[:top_codes]
                            if v >= min_cell
                        }
                    }
                    if top_codes
                    else {}
                ),
            }
            for t, cs in codes_by_table.items()
        },
        "units": {
            "codes_with_values": len(units),
            "codes_with_more_than_one_unit": len(multi),
            "share_of_valued_codes_with_more_than_one_unit": d.share(
                len(multi), len(units)
            ),
            # Unit strings fall back to the export's unit_source_value: named only in exact reports.
            "largest": {
                code: (
                    {
                        (u or "<none>"): S(v)
                        for u, v in sorted(us.items(), key=_by_count)
                    }
                    if d.exact
                    else {
                        "units": len(us),
                        "event_shares": [
                            d.share(v, sum(us.values()))
                            for v in sorted(us.values(), reverse=True)
                        ],
                    }
                )
                for code, us in sorted(
                    ((k, u) for k, u in multi.items() if d.listable(k)),
                    key=lambda kv: (-sum(kv[1].values()), kv[0] or ""),
                )[: top_codes or 0]
                if sum(us.values()) >= min_cell
            },
        },
        "record_types": {
            t: {
                rt: {"events": S(v), "share": d.share(v, sum(rs.values()))}
                for rt, v in sorted(rs.items(), key=_by_count)
            }
            for t, rs in record_types.items()
        },
    }


def postcheck(
    meds_dir: Path,
    omop_dir: Path | None = None,
    min_cell: int = MIN_CELL,
    top_codes: int = 20,
    exact: bool = False,
    workers: int = 1,
    memory_gb: float | None = None,
) -> dict[str, Any]:
    """Check every shard of `meds_dir` and report: shareable, or with `exact` everything (see `Disclosure`).
    `workers` and `memory_gb` as in `run_checks` (one process by default here; the command's default is 0, as
    many workers as fit)."""
    validate_metadata(meds_dir)
    files = shard_files(meds_dir)
    if not files:
        raise FileNotFoundError(f"no data/**/*.parquet under {meds_dir}")
    return report(
        run_checks(meds_dir, files, workers, memory_gb),
        meds_dir,
        omop_dir,
        min_cell,
        top_codes,
        exact,
    )


def failures(report_: dict[str, Any]) -> list[str]:
    """The ids of the failed checks."""
    return [x["id"] for x in report_["checks"] if x["status"] == "fail"]


def _format(report_: dict[str, Any]) -> str:
    import yaml

    lines = [
        f"report: {report_['disclosure']}",
        f"status: {report_['status']} ({report_['shards']} shards)",
    ]
    for x in report_["checks"]:
        lines.append(f"  [{x['status'].upper():7}] {x['id']}: {x['title']}")
    return (
        "\n".join(lines) + "\n\n" + yaml.safe_dump(report_, sort_keys=False, width=120)
    )


def _part(spec: str) -> tuple[int, int]:
    i, n = (int(x) for x in spec.split("/"))
    if not 0 <= i < n:
        raise argparse.ArgumentTypeError("--part is i/n with 0 <= i < n")
    return i, n


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="OMOP_MEDS-postcheck",
        description="Check a MEDS dataset built by OMOP_MEDS for temporal leakage and profile it. Read-only; "
        "prints aggregates only.",
    )
    sub = parser.add_subparsers(dest="command")
    run = sub.add_parser("run", help="check shards (the default)")
    merge = sub.add_parser(
        "merge", help="combine partial files of `run --partial-out` into a report"
    )
    for sp in (run, merge):
        sp.add_argument(
            "--meds-dir",
            type=Path,
            required=True,
            help="the dataset (with data/ and metadata/)",
        )
        sp.add_argument(
            "--omop-dir",
            type=Path,
            help="the OMOP input, to name the guard's type concepts",
        )
        sp.add_argument("--json", type=Path, help="write the report as JSON here")
        sp.add_argument(
            "--min-cell",
            type=int,
            default=MIN_CELL,
            help=f"shareable reports: counts below this are shown as '<N' ({MIN_CELL})",
        )
        sp.add_argument(
            "--exact",
            action="store_true",
            help="exact counts, source-value text, all codes and unit strings: to read where the data is, not "
            "to share (default: a shareable report)",
        )
        sp.add_argument(
            "--top-codes",
            type=int,
            default=20,
            help="most frequent codes per table (0: none)",
        )
        sp.add_argument(
            "--strict", action="store_true", help="exit with status 1 if a check fails"
        )
    run.add_argument(
        "--part",
        type=_part,
        help="i/n: check only every n-th shard from the i-th (array tasks)",
    )
    run.add_argument(
        "--partial-out",
        type=Path,
        help="write the partial counts here instead of a report",
    )
    run.add_argument(
        "--workers",
        type=int,
        default=0,
        help="shards checked at once, each by its own process (default 0: as many as the job's CPUs and memory "
        "allow; 1: one at a time in this process)",
    )
    run.add_argument(
        "--memory-gb",
        type=float,
        help="the job's memory in GiB, when the post-check cannot see it (default: SLURM's variables, the cgroup's "
        "limit, else the machine's memory); the workers use at most "
        f"{MEMORY_SHARE:.0%} of it",
    )
    merge.add_argument("partials", nargs="+", type=Path)
    argv = sys.argv[1:] if argv is None else list(argv)
    if argv and argv[0] not in ("run", "merge", "-h", "--help"):
        argv = ["run", *argv]
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    validate_metadata(args.meds_dir)
    if args.command == "merge":
        total = Partial()
        for fp in args.partials:
            total.merge(Partial.from_json(json.loads(fp.read_text())))
        expected = len(shard_files(args.meds_dir))
        if len(set(total.shards)) != len(total.shards):
            raise SystemExit("a shard is in more than one partial file")
        if len(total.shards) != expected:
            logger.warning(
                f"postcheck: the partials hold {len(total.shards)} of {expected} shards"
            )
    else:
        files = shard_files(args.meds_dir)
        if args.part:
            i, n = args.part
            files = files[i::n]
        if args.workers < 0:
            parser.error("--workers is 0 (automatic) or more")
        total = run_checks(args.meds_dir, files, args.workers, args.memory_gb)
        if args.partial_out:
            args.partial_out.write_text(json.dumps(total.to_json()))
            print(f"wrote partial counts of {len(files)} shards to {args.partial_out}")
            return
    rep = report(
        total, args.meds_dir, args.omop_dir, args.min_cell, args.top_codes, args.exact
    )
    if args.json:
        args.json.write_text(json.dumps(rep, indent=2, default=str))
    print(_format(rep))
    if args.strict and failures(rep):
        sys.exit(1)


if __name__ == "__main__":
    main()
