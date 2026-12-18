"""`billing_leak_guard` drops a billing row without a visit that copies a billing row with a visit (#122).

The guard moves the row with a visit to its visit's end; the copy, without a visit, would keep the original date
and give the code away before the visit ends. FEMR up to June 2024 (behind EHRSHOT and INSPECT) drops such copies;
billing rows without a visit that copy nothing are kept, as by every FEMR version.

Every test runs on synthetic conditions over a private copy of `tests/demo_resources` (OMOP 5.3) under `tmp_path`.
"""

import logging
from datetime import date, datetime, timedelta
from pathlib import Path

import polars as pl
import pytest
from helpers import CDM, CONFIGS, stage_local_demo_omop, write_export
from omop_schema.utils import get_schema_loader

from OMOP_MEDS.pre_meds import main as pre_meds_main
from OMOP_MEDS.pre_meds_utils import (
    VISIT_TABLES,
    billing_copies,
    drop_billing_copies,
    event_start_time,
)
from OMOP_MEDS.stages import pre_meds_config

BILLING = 32821  # Type Concept: EHR billing record
EHR = 32817  # Type Concept: EHR
CODE, OTHER_CODE = 201826, 320128
RULES = {"type_concept_id": [BILLING]}


def _visits(raw: Path) -> pl.DataFrame:
    """Three visits of three persons of the demo, each ending after the day it starts."""
    return (
        pl.read_csv(raw / "visit_occurrence.csv", infer_schema=False)
        .filter(pl.col("visit_end_date") > pl.col("visit_start_date"))
        .unique("person_id", keep="first")
        .sort("visit_occurrence_id")
        .head(3)
        .select(
            pl.col("person_id").cast(pl.Int64),
            pl.col("visit_occurrence_id").cast(pl.Int64),
            pl.col("visit_start_datetime").str.to_datetime(),
            pl.col("visit_end_datetime").str.to_datetime(),
        )
    )


def _conditions(visits: pl.DataFrame) -> pl.DataFrame:
    """Billing rows with a visit and their copies and near-copies without one; `dropped` marks the copies."""
    (p1, v1, start1, _), (p2, v2, start2, _), (p3, _, start3, _) = visits.rows()
    day2 = start2.date()
    rows = [
        # id, person, visit, type, concept, start date, start datetime, dropped
        (1, p1, v1, BILLING, CODE, start1.date(), start1, False),  # the original: moved
        (2, p1, None, BILLING, CODE, start1.date(), start1, True),  # its copy
        (
            3,
            p1,
            None,
            BILLING,
            OTHER_CODE,
            start1.date(),
            start1,
            False,
        ),  # another code
        (
            4,
            p1,
            None,
            BILLING,
            CODE,
            start1.date(),
            start1 + timedelta(hours=1),
            False,
        ),  # another time
        (5, p2, None, BILLING, CODE, start1.date(), start1, False),  # another person
        (6, p1, None, EHR, CODE, start1.date(), start1, False),  # not a billing row
        (7, p3, None, BILLING, CODE, start3.date(), start3, False),  # copies nothing
        (8, p2, v2, BILLING, CODE, day2, None, False),  # a date-only original: moved
        (9, p2, None, BILLING, CODE, day2, None, True),  # its date-only copy
        # Same date, but timed at 23:59:59 as a date-only row is: another time than the original's datetime.
        (10, p1, None, BILLING, CODE, start1.date(), None, False),
    ]
    return pl.DataFrame(
        rows,
        schema={
            "condition_occurrence_id": pl.Int64,
            "person_id": pl.Int64,
            "visit_occurrence_id": pl.Int64,
            "condition_type_concept_id": pl.Int64,
            "condition_concept_id": pl.Int64,
            "condition_start_date": pl.Date,
            "condition_start_datetime": pl.Datetime("us"),
            "dropped": pl.Boolean,
        },
        orient="row",
    )


def _stage(raw: Path, sharded: bool) -> tuple[pl.DataFrame, pl.DataFrame]:
    """Write the conditions into the demo copy: one CSV, or one parquet shard per row (each its own batch, so a
    copy and its original are in different batches)."""
    stage_local_demo_omop(raw)
    visits = _visits(raw)
    conditions = _conditions(visits)
    export = conditions.drop("dropped")
    if not sharded:
        write_export(
            export.with_columns(pl.all().cast(pl.String)),
            CDM["5.3"]["condition_occurrence"],
            raw / "condition_occurrence.csv",
        )
    else:
        cdm = get_schema_loader(5.3).get_polars_schema("condition_occurrence")
        typed = export.select(
            pl.col(c).cast(cdm[c])
            if c in export.columns
            else pl.lit(None, cdm[c]).alias(c)
            for c in cdm
        )
        (raw / "condition_occurrence").mkdir()
        # The copy first, its original in a later batch.
        for i, row in enumerate(
            typed.sort("condition_occurrence_id", descending=True).iter_slices(1)
        ):
            row.write_parquet(raw / "condition_occurrence" / f"part_{i:02d}.parquet")
    return conditions, visits


BATCH_EVERY_SHARD = {
    "pre_meds_chunked_tables": ["condition_occurrence"],
    "pre_meds_batching_row_threshold": 0,
    "pre_meds_batch_mode": "per_shard",
    "pre_meds_batch_input_rows": 0,
}


def _pre_meds(raw: Path, out: Path, sharded: bool, **options) -> pl.DataFrame:
    pre_meds_main(
        pre_meds_config(
            raw,
            out,
            do_overwrite=True,
            **(BATCH_EVERY_SHARD if sharded else {}),
            **options,
        )
    )
    written = out / "condition_occurrence"
    if sharded:
        assert written.is_dir(), "the batched table is written as parts"
        return pl.read_parquet(written / "*.parquet")
    return pl.read_parquet(out / "condition_occurrence.parquet")


def _expected_starts(
    conditions: pl.DataFrame, visits: pl.DataFrame, guard: bool
) -> list[tuple]:
    """(id, start date, start datetime) of each row the guard keeps: the rows with a visit at its end."""
    ends = visits.select("visit_occurrence_id", "visit_end_datetime")
    df = conditions.join(ends, on="visit_occurrence_id", how="left")
    if guard:
        df = df.filter(~pl.col("dropped")).with_columns(
            condition_start_datetime=pl.when(
                pl.col("condition_type_concept_id") == BILLING
            )
            .then(pl.coalesce("visit_end_datetime", "condition_start_datetime"))
            .otherwise("condition_start_datetime"),
            condition_start_date=pl.when(pl.col("condition_type_concept_id") == BILLING)
            .then(
                pl.coalesce(
                    pl.col("visit_end_datetime").dt.date(), "condition_start_date"
                )
            )
            .otherwise("condition_start_date"),
        )
    return sorted(
        df.select(
            "condition_occurrence_id",
            "condition_start_date",
            "condition_start_datetime",
        ).rows()
    )


@pytest.mark.parametrize("sharded", [False, True], ids=["one_file", "batched"])
def test_the_guard_drops_visitless_copies_of_billing_rows_with_a_visit(
    tmp_path: Path, sharded: bool, caplog
):
    conditions, visits = _stage(tmp_path / "raw", sharded)
    with caplog.at_level(logging.INFO, logger="OMOP_MEDS.pre_meds"):
        written = _pre_meds(tmp_path / "raw", tmp_path / "pre_MEDS", sharded)
    kept_ids = set(written["condition_occurrence_id"].to_list())
    assert written.height == conditions.height - 2
    # The copies (2: datetime, 9: date only) are dropped; every near-copy, and the copy of nothing, is kept.
    assert kept_ids == set(range(1, 11)) - {2, 9}
    got = sorted(
        written.select(
            "condition_occurrence_id",
            pl.col("condition_start_date").cast(pl.Date),
            pl.col("condition_start_datetime").cast(pl.Datetime("us")),
        ).rows()
    )
    assert got == _expected_starts(conditions, visits, guard=True)
    # The originals are at their visits' ends.
    ends = dict(visits.select("visit_occurrence_id", "visit_end_datetime").rows())
    moved = written.filter(pl.col("condition_occurrence_id").is_in([1, 8]))
    for visit, start in moved.select(
        "visit_occurrence_id", "condition_start_datetime"
    ).rows():
        assert start == ends[visit]
    assert "dropped 2 rows of condition_occurrence without a visit" in caplog.text


@pytest.mark.parametrize("sharded", [False, True], ids=["one_file", "batched"])
def test_without_the_guard_nothing_is_dropped_or_moved(tmp_path: Path, sharded: bool):
    conditions, visits = _stage(tmp_path / "raw", sharded)
    written = _pre_meds(
        tmp_path / "raw", tmp_path / "pre_MEDS", sharded, billing_leak_guard=False
    )
    assert written.height == conditions.height
    got = sorted(
        written.select(
            "condition_occurrence_id",
            pl.col("condition_start_date").cast(pl.Date),
            pl.col("condition_start_datetime").cast(pl.Datetime("us")),
        ).rows()
    )
    assert got == _expected_starts(conditions, visits, guard=False)


def _frame(**overrides) -> pl.LazyFrame:
    row = {
        "i": [1],
        "person_id": [1],
        "visit_occurrence_id": [None],
        "condition_type_concept_id": [BILLING],
        "condition_start_date": [date(2020, 1, 1)],
        "condition_start_datetime": [datetime(2020, 1, 1, 9)],
        "preferred_vocabulary_name": ["ICD10CM"],
        "preferred_concept_name": ["I10"],
    }
    return pl.LazyFrame(row | {k: [v] for k, v in overrides.items()}).with_columns(
        pl.col("visit_occurrence_id").cast(pl.Int64)
    )


@pytest.mark.parametrize(
    "copy, dropped",
    [
        ({}, True),
        ({"preferred_concept_name": "I11"}, False),
        ({"preferred_vocabulary_name": "SNOMED"}, False),
        ({"condition_start_datetime": datetime(2020, 1, 1, 10)}, False),
        ({"person_id": 2}, False),
        ({"condition_type_concept_id": EHR}, False),
        ({"visit_occurrence_id": 8}, False),  # a second row with a visit is not dropped
    ],
    ids=[
        "copy",
        "other_code",
        "other_vocabulary",
        "other_time",
        "other_person",
        "not_billing",
        "with_visit",
    ],
)
def test_only_an_exact_copy_without_a_visit_is_dropped(copy: dict, dropped: bool):
    original = _frame(i=0, visit_occurrence_id=7)
    candidate = _frame(**copy)
    df = pl.concat([original, candidate])
    copies = billing_copies(
        original.select(
            "person_id",
            pl.col("condition_start_datetime").alias("_copy_time"),
            "preferred_vocabulary_name",
            "preferred_concept_name",
        ),
        df,
        RULES,
    )
    kept = drop_billing_copies(df, copies, RULES).collect()["i"].sort().to_list()
    assert kept == ([0] if dropped else [0, 1])


@pytest.mark.parametrize("version", sorted(CONFIGS))
def test_every_guarded_table_has_an_event_start_time(version: str):
    """Each table the guard can move (a visit and a type concept, not a visit table) has the time copies compare."""
    for table, block in CONFIGS[version].items():
        cols = block.get("output_data_cols") or []
        if table in VISIT_TABLES or "visit_occurrence_id" not in cols:
            continue
        if not any(c.endswith("type_concept_id") for c in cols):
            continue
        schema = dict.fromkeys(cols, pl.String)
        if block.get("datetime_resolver"):
            schema["preferred_time"] = pl.Datetime("us")
        assert event_start_time(schema) is not None, (version, table)


def test_open_visit_known_at_end_places_billing_rows_of_visits_without_an_end(
    tmp_path: Path, caplog
):
    """A billing row of a visit without an end cannot be moved to it: kept at its time by default (`keep`), placed
    at its table's query time (`query_time`: the option, else the input's `_manifest.json`), or left out (`drop`).
    With `open_visit_stale_days`, an open visit that started long before the query time ends at its last event.
    Other rows of these visits, and billing rows of a visit with an end, are unaffected."""
    import json

    from OMOP_MEDS.pre_meds import OPEN_VISITS_FILE

    raw = tmp_path / "raw"
    stage_local_demo_omop(raw)
    (p1, open_visit, start1, _), (p2, closed_visit, start2, end2), (p3, *_) = _visits(
        raw
    ).rows()
    visits_fp = raw / "visit_occurrence.csv"
    visits = pl.read_csv(visits_fp, infer_schema=False)
    is_open = pl.col("visit_occurrence_id") == str(open_visit)
    # A visit of p3 without an end, more than a year before the others: stale with open_visit_stale_days=30.
    stale_visit, stale_start = 999_999_001, start1 - timedelta(days=400)
    stale_row = visits.head(1).with_columns(
        visit_occurrence_id=pl.lit(str(stale_visit)),
        person_id=pl.lit(str(p3)),
        visit_start_date=pl.lit(str(stale_start.date())),
        visit_start_datetime=pl.lit(str(stale_start)),
        preceding_visit_occurrence_id=pl.lit(None, pl.String),
    )
    pl.concat([visits, stale_row]).with_columns(
        visit_end_date=pl.when(
            is_open | (pl.col("visit_occurrence_id") == str(stale_visit))
        )
        .then(None)
        .otherwise("visit_end_date"),
        visit_end_datetime=pl.when(
            is_open | (pl.col("visit_occurrence_id") == str(stale_visit))
        )
        .then(None)
        .otherwise("visit_end_datetime"),
    ).write_csv(visits_fp)
    stale_last = stale_start + timedelta(days=5)
    rows = [
        # id, person, visit, type, concept, start date, start datetime
        (1, p1, open_visit, BILLING, CODE, start1.date(), start1),  # open visit
        (2, p1, open_visit, EHR, CODE, start1.date(), start1),  # not a billing row
        (3, p2, closed_visit, BILLING, CODE, start2.date(), start2),  # moved to its end
        (
            4,
            p3,
            stale_visit,
            BILLING,
            CODE,
            stale_start.date(),
            stale_start,
        ),  # stale visit
        (
            5,
            p3,
            stale_visit,
            EHR,
            CODE,
            stale_last.date(),
            stale_last,
        ),  # its last event
    ]
    write_export(
        pl.DataFrame(
            rows,
            schema=[
                "condition_occurrence_id",
                "person_id",
                "visit_occurrence_id",
                "condition_type_concept_id",
                "condition_concept_id",
                "condition_start_date",
                "condition_start_datetime",
            ],
            orient="row",
        ).with_columns(pl.all().cast(pl.String)),
        CDM["5.3"]["condition_occurrence"],
        raw / "condition_occurrence.csv",
    )

    def run(name: str, **options) -> tuple[dict[int, datetime], dict]:
        written = _pre_meds(raw, tmp_path / name, sharded=False, **options)
        fp = tmp_path / name / OPEN_VISITS_FILE
        record = json.loads(fp.read_text()) if fp.exists() else {}
        starts = written.select("condition_occurrence_id", "condition_start_datetime")
        return dict(starts.iter_rows()), record

    unchanged = {2: start1, 3: end2, 5: stale_last}
    starts, record = run("keep")
    assert starts == {1: start1, 4: stale_start, **unchanged}
    assert record == {}

    with caplog.at_level(logging.INFO, logger="OMOP_MEDS.pre_meds"):
        starts, record = run("drop", open_visit_known_at_end="drop")
    assert starts == unchanged
    assert record["rows"]["condition_occurrence"] == {"drop": 2}
    assert (
        "condition_occurrence: 2 rows known only at their visit's end whose visit has no end left out"
        in caplog.text
    )

    query_time = start1 + timedelta(days=2)
    starts, record = run(
        "query_time",
        open_visit_known_at_end="query_time",
        query_time=query_time.isoformat(),
        open_visit_stale_days=30,
    )
    assert starts == {1: query_time, 4: stale_last, **unchanged}
    assert record["rows"]["condition_occurrence"] == {
        "query_time": 1,
        "stale_last_event": 1,
    }
    assert record["visits"] == {"without_end": 2, "stale": 1}
    assert record["query_times"]["condition_occurrence"] == {
        "query_time": query_time.isoformat(),
        "source": "option",
    }

    # The exporter's manifest: the table's queried_until, its UTC offset dropped (the data's local time).
    queried_until = start1 + timedelta(days=3, hours=1, seconds=2)
    (raw / "_manifest.json").write_text(
        json.dumps(
            {
                "timezone": "CET",
                "tables": {
                    "condition_occurrence": {
                        "queried_at": start1.isoformat() + "+01:00",
                        "queried_until": queried_until.isoformat() + "+01:00",
                    }
                },
            }
        )
    )
    starts, record = run("manifest", open_visit_known_at_end="query_time")
    assert starts == {1: queried_until, 4: queried_until, **unchanged}
    assert record["query_times"]["condition_occurrence"]["source"] == "manifest"
