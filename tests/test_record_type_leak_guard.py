"""`record_type` and `condition_status` extension columns, and `billing_leak_guard`, which moves the rows known only
at their visit's end (billing and claim records, discharge diagnoses) to that end."""

import json
from datetime import timedelta
from pathlib import Path

import polars as pl
import pytest
from omop_run import run_omop
from test_omop_versions import CDM, _stage_demo_as
from test_visit_detail import _write_export

from OMOP_MEDS.pre_meds import main as pre_meds_main
from OMOP_MEDS.precheck import precheck
from OMOP_MEDS.stages import pre_meds_config

DIABETES = "SNOMED//44054006"
EHR_BILLING = "32821"
EHR = "32817"
DISCHARGE_DIAGNOSIS = "32896"
PRIMARY_ADMISSION_DIAGNOSIS = "32901"
#: Concepts added to the demo's concept table. The demo's table lacks the Type Concept vocabulary, so its own
#: type concept, 32817 (EHR), stays unresolved: `concept_id//32817`.
CONCEPTS = {
    # concept_id: (vocabulary_id, concept_code)
    "201826": ("SNOMED", "44054006"),
    EHR_BILLING: ("Type Concept", "OMOP4976894"),
    DISCHARGE_DIAGNOSIS: ("Condition Status", "TEST_DISCHARGE"),
    PRIMARY_ADMISSION_DIAGNOSIS: ("Condition Status", "TEST_PRIMARY_ADMISSION"),
}
N_BILLED = 12
BILLING_RECORD_TYPE = "Type Concept//OMOP4976894"


def _stage(raw: Path) -> pl.DataFrame:
    """The demo (OMOP 5.4) plus conditions of its multi-day visits; returns them with their visit's start and end."""
    _stage_demo_as("5.4", raw)
    concept = pl.read_csv(raw / "concept.csv", infer_schema=False)
    new = pl.DataFrame(
        {
            "concept_id": list(CONCEPTS),
            "concept_name": list(CONCEPTS),
            "domain_id": "Condition",
            "vocabulary_id": [v for v, _ in CONCEPTS.values()],
            "concept_class_id": "Clinical Finding",
            "concept_code": [c for _, c in CONCEPTS.values()],
        }
    )
    pl.concat([concept, new], how="diagonal").write_csv(raw / "concept.csv")
    visits = (
        pl.read_csv(raw / "visit_occurrence.csv", infer_schema=False)
        .filter(pl.col("visit_end_date") > pl.col("visit_start_date"))
        .sort("visit_occurrence_id")
        .head(100)
        .select(
            "person_id",
            "visit_occurrence_id",
            pl.col("visit_start_datetime").str.to_datetime(),
            pl.col("visit_end_datetime").str.to_datetime(),
        )
    )
    # (type, status concept, status text, has a visit, start after the visit's end, expected moved)
    rows = [(EHR_BILLING, None, None, True, False, True)] * N_BILLED + [
        *[(EHR, None, None, True, False, False)] * 10,
        (EHR, DISCHARGE_DIAGNOSIS, None, True, False, True),
        (EHR, PRIMARY_ADMISSION_DIAGNOSIS, "admitting", True, False, False),
        (EHR, "0", " final ", True, False, False),
        (EHR_BILLING, None, None, False, False, False),
        (EHR_BILLING, None, None, True, True, False),
    ]
    type_id, status, status_text, has_visit, late, moved = map(list, zip(*rows))
    start = (
        pl.when(pl.Series(late))
        .then(pl.col("visit_end_datetime") + timedelta(days=1))
        .otherwise(pl.col("visit_start_datetime"))
    )
    conditions = visits.head(len(rows)).with_columns(
        condition_occurrence_id=pl.int_range(1, pl.len() + 1),
        condition_concept_id=pl.lit("201826"),
        condition_type_concept_id=pl.Series(type_id),
        condition_status_concept_id=pl.Series(status, dtype=pl.String),
        condition_status_source_value=pl.Series(status_text, dtype=pl.String),
        visit_occurrence_id=pl.when(pl.Series(has_visit)).then("visit_occurrence_id"),
        condition_start_datetime=start,
        moved=pl.Series(moved),
    )
    # The first billed row also has an end, before its visit's end: it is moved too.
    conditions = conditions.with_columns(
        condition_end_datetime=pl.when(pl.col("condition_occurrence_id") == 1).then(
            pl.col("condition_start_datetime") + timedelta(hours=1)
        )
    )
    _write_export(
        conditions.with_columns(
            pl.col("condition_start_datetime", "condition_end_datetime").dt.strftime(
                "%Y-%m-%d %H:%M:%S"
            ),
            condition_start_date=pl.col("condition_start_datetime").dt.date(),
            condition_end_date=pl.col("condition_end_datetime").dt.date(),
        ).with_columns(pl.all().cast(pl.String)),
        CDM["5.4"]["condition_occurrence"],
        raw / "condition_occurrence.csv",
    )
    return conditions.with_columns(pl.col("person_id").cast(pl.Int64))


@pytest.fixture(scope="module")
def runs(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("leak_guard")
    conditions = _stage(tmp / "raw")
    # The guard is on by default; "unguarded" turns it off.
    run_omop(
        tmp / "default",
        tmp / "raw",
        "skip_stages=[sumeds_enrich]",
        env={"OMOP_VERSION": "5.4"},
    )
    run_omop(
        tmp / "unguarded",
        tmp / "raw",
        "skip_stages=[sumeds_enrich]",
        "overrides=['++stage_cfg.billing_leak_guard=false']",
        env={"OMOP_VERSION": "5.4"},
    )
    events = {
        run: pl.concat(
            pl.read_parquet(fp)
            for fp in sorted((tmp / run / "data").rglob("*.parquet"))
        )
        for run in ("default", "unguarded")
    }
    datasets = {
        run: json.loads((tmp / run / "metadata" / "dataset.json").read_text())
        for run in ("default", "unguarded")
    }
    return tmp / "raw", conditions, events, datasets


def _condition_starts(events: pl.DataFrame) -> pl.DataFrame:
    return events.filter(pl.col("code") == f"{DIABETES}//start")


def test_every_event_carries_its_record_type(runs):
    _, conditions, events, _ = runs
    default = events["default"]
    starts = _condition_starts(default)
    assert starts.height == conditions.height
    assert sorted(starts["record_type"].value_counts().rows()) == [
        (BILLING_RECORD_TYPE, N_BILLED + 2),
        ("concept_id//32817", conditions.height - N_BILLED - 2),
    ]
    # The demo's visits and deaths are EHR (32817), which its concept table lacks; its notes have note types.
    for table, code in (
        ("visit_occurrence", "//start"),
        ("person_death", "MEDS_DEATH"),
    ):
        typed = default.filter(
            (pl.col("table_name") == table) & pl.col("code").str.contains(code)
        )
        assert typed.height and (typed["record_type"] == "concept_id//32817").all()
    for table in ("observation", "note"):
        typed = default.filter(pl.col("table_name") == table)
        assert typed.height and typed["record_type"].is_not_null().all(), table
    # Birth, gender, race: no record type.
    assert default.filter(pl.col("code") == "MEDS_BIRTH")["record_type"].is_null().all()


def test_record_type_can_be_turned_off(runs, tmp_path: Path, monkeypatch):
    raw = runs[0]
    monkeypatch.setenv("OMOP_VERSION", "5.4")
    pre_meds_main(pre_meds_config(raw, tmp_path, do_overwrite=True, record_type=False))
    for table in ("condition_occurrence", "visit_occurrence", "person_birth_death"):
        df = pl.read_parquet(tmp_path / f"{table}.parquet")
        assert df.height and df["record_type"].is_null().all(), table
    assert (
        pl.read_parquet(tmp_path / "condition_occurrence.parquet")[
            "condition_status_code"
        ]
        .is_not_null()
        .any()
    )


def test_conditions_carry_their_status(runs):
    _, _, events, _ = runs
    statuses = _condition_starts(events["default"])["condition_status"]
    assert sorted(statuses.drop_nulls().to_list()) == [
        "Condition Status//TEST_DISCHARGE",
        "Condition Status//TEST_PRIMARY_ADMISSION",
        "condition_status_source_value//final",
    ]
    assert (
        events["default"]
        .filter(pl.col("table_name") != "condition_occurrence")["condition_status"]
        .is_null()
        .all()
    )


def test_the_guard_moves_only_rows_known_at_their_visits_end(runs):
    _, conditions, events, _ = runs
    unguarded, guard = events["unguarded"], events["default"]
    assert conditions["moved"].sum() == N_BILLED + 1
    visit_ends = unguarded.filter(
        (pl.col("table_name") == "visit_occurrence")
        & pl.col("code").str.ends_with("//end")
    ).select("visit_occurrence_id", visit_end="time")
    known = (pl.col("record_type") == BILLING_RECORD_TYPE) | (
        pl.col("condition_status") == "Condition Status//TEST_DISCHARGE"
    )
    expected = (
        unguarded.join(visit_ends, on="visit_occurrence_id", how="left")
        .with_columns(
            time=pl.when(known & ~pl.col("table_name").is_in(["visit_occurrence"]))
            .then(pl.max_horizontal("time", "visit_end"))
            .otherwise("time")
        )
        .drop("visit_end")
    )
    # Every event of a billing record (the demo has billed observations too) and of a discharge diagnosis is at
    # or after its visit's end; nothing else moves.
    assert expected.sort(pl.all()).equals(guard.select(expected.columns).sort(pl.all()))
    assert not unguarded.sort(pl.all()).equals(
        guard.select(unguarded.columns).sort(pl.all())
    )
    # Of the conditions, the billed rows with a visit dated before its end, and the discharge diagnosis.
    moved = unguarded.join(visit_ends, on="visit_occurrence_id").filter(
        (pl.col("code") == f"{DIABETES}//start")
        & known
        & (pl.col("visit_end") > pl.col("time"))
    )
    assert moved.height == N_BILLED + 1
    # The billed row's end, an hour after its start, moves with it: to the visit's end.
    first = conditions.filter(pl.col("condition_occurrence_id") == 1)
    end_events = guard.filter(pl.col("code") == f"{DIABETES}//end")
    assert end_events["time"].to_list() == first["visit_end_datetime"].to_list()


def test_the_guard_and_its_rules_are_recorded(runs):
    _, _, _, datasets = runs
    assert datasets["unguarded"]["omop_meds"]["billing_leak_guard"] is False
    assert "known_at_visit_end" not in datasets["unguarded"]["omop_meds"]
    guard = datasets["default"]["omop_meds"]
    assert guard["billing_leak_guard"] is True and guard["record_type"] is True
    rules = guard["known_at_visit_end"]
    assert int(EHR_BILLING) in rules["type_concept_id"]
    assert int(DISCHARGE_DIAGNOSIS) in rules["condition_status_concept_id"]


def test_precheck_counts_the_rows_the_guard_would_move(runs):
    raw, conditions, _, _ = runs
    report = precheck(raw, omop_version="5.4")
    # 13 moved; 2 billed rows are not (no visit, dated after the visit's end), a count shown as "<11".
    moves = report["visit_end_moves"]
    # The demo's billed observations would move too.
    assert moves["observation"]["moved"] > 0
    assert moves | {"observation": None} == {
        "observation": None,
        "condition_occurrence": {
            "rows": conditions.height,
            "moved": N_BILLED + 1,
            "moved_share": round((N_BILLED + 1) / conditions.height, 4),
            "not_moved": "<11",
            "not_moved_share": None,
        },
    }
    assert any("billing_leak_guard" in w for w in report["warnings"])
