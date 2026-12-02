"""`record_type` and `condition_status` extension columns, and `billing_leak_guard`, which moves the rows known only
at their visit's end (billing and claim records, discharge diagnoses) to that end."""

import json
from datetime import timedelta
from pathlib import Path

import polars as pl
import pytest
from helpers import CDM, stage_demo_as, write_export
from omop_run import run_omop

from OMOP_MEDS.pre_meds import main as pre_meds_main
from OMOP_MEDS.postcheck import (
    guarded_inside_stay,
    omop_guard_codes,
    read_events,
    visit_intervals,
    visit_timing,
)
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
    stage_demo_as("5.4", raw)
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
    write_export(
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
    # The guard is on by default; "unguarded" turns it off. Both turn the `record_type` column on (off by
    # default), which these tests read.
    run_omop(
        tmp / "default",
        tmp / "raw",
        "skip_stages=[sumeds_enrich]",
        "overrides=['++stage_cfg.record_type=true']",
        env={"OMOP_VERSION": "5.4"},
    )
    run_omop(
        tmp / "unguarded",
        tmp / "raw",
        "skip_stages=[sumeds_enrich]",
        "overrides=['++stage_cfg.billing_leak_guard=false','++stage_cfg.record_type=true']",
        env={"OMOP_VERSION": "5.4"},
    )
    events = {run: read_events(tmp / run) for run in ("default", "unguarded")}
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
        ("death", "MEDS_DEATH"),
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
    for table in ("condition_occurrence", "visit_occurrence", "death"):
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
    raw, conditions, events, datasets = runs
    unguarded, guard = events["unguarded"], events["default"]
    assert conditions["moved"].sum() == N_BILLED + 1
    visit_ends = (
        visit_intervals(unguarded.lazy())
        .collect()
        .select("visit_occurrence_id", visit_end="end")
    )
    # The codes the recorded rules' concepts get, as the post-check builds them from the input's concept table:
    # the billing record type, the discharge status, and the demo's discharge notes, whose retired Note Type
    # "Discharge summary" is missing from its concepts (`concept_id//44814637`).
    rules = datasets["default"]["omop_meds"]["known_at_visit_end"]
    codes, found = omop_guard_codes(raw, rules)
    assert found
    assert {BILLING_RECORD_TYPE, "concept_id//44814637"} <= codes["record_type"]
    assert "Condition Status//TEST_DISCHARGE" in codes["condition_status"]
    known = pl.col("record_type").is_in(codes["record_type"]) | pl.col(
        "condition_status"
    ).is_in(codes["condition_status"])
    expected = (
        unguarded.join(visit_ends, on="visit_occurrence_id", how="left")
        .with_columns(
            time=pl.when(known & ~pl.col("table_name").is_in(["visit_occurrence"]))
            .then(pl.max_horizontal("time", "visit_end"))
            .otherwise("time")
        )
        .drop("visit_end")
    )
    # Every event of a billing record (the demo has billed observations too), of a discharge diagnosis and of a
    # discharge summary is at or after its visit's end; nothing else moves.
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
    # The post-check's guard check, as on real builds: no row of the recorded rules is dated inside its stay with the
    # guard, and the billed and discharge diagnoses are without it.
    assert guarded_inside_stay(visit_timing(guard.lazy()).rows(), codes) == {}
    inside = guarded_inside_stay(visit_timing(unguarded.lazy()).rows(), codes)
    assert ("condition_occurrence", BILLING_RECORD_TYPE, None) in inside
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
    # The demo's billed observations and discharge summaries (retired Note Type 44814637) would move too.
    assert moves["observation"]["moved"] > 0
    assert moves["note"]["moved"] == "<11"
    assert moves | {"observation": None, "note": None} == {
        "observation": None,
        "note": None,
        "condition_occurrence": {
            "rows": conditions.height,
            "moved": N_BILLED + 1,
            "moved_share": round((N_BILLED + 1) / conditions.height, 4),
            "not_moved": "<11",
            "not_moved_share": None,
        },
    }
    assert any("billing_leak_guard" in w for w in report["warnings"])


@pytest.mark.parametrize("version", ["5.3", "5.4", "5.5"])
def test_the_default_rules_catch_retired_billing_and_claim_types(version):
    """Exports that still use the per-domain type concepts OHDSI retired in 2020 date billing diagnoses with
    Condition Type "EHR billing diagnosis" (32019): the default rules move those, the claim positions and the old
    discharge summaries, but not encounter diagnoses, problem-list entries or cost records."""
    from datetime import date, datetime

    from omegaconf import OmegaConf

    from OMOP_MEDS.omop_versions import load_pre_meds_config
    from OMOP_MEDS.pre_meds_utils import move_to_visit_end

    rules = OmegaConf.to_container(
        load_pre_meds_config(version)[1]["known_at_visit_end"]
    )
    types = {
        32019: True,  # Condition Type: EHR billing diagnosis
        38000200: True,  # Condition Type: Inpatient header - 1st position
        45756843: True,  # Condition Type: Carrier claim detail - 1st position
        38003566: True,  # Condition Type: Medical claim discharge status "Died"
        32821: True,  # Type Concept: EHR billing record
        32020: False,  # Condition Type: EHR encounter diagnosis
        38000245: False,  # Condition Type: EHR problem list entry
        257: False,  # Procedure Type: Hospitalization Cost Record
        32817: False,  # Type Concept: EHR
    }
    n = len(types)
    df = pl.LazyFrame(
        {
            "i": list(range(n)),
            "visit_occurrence_id": [1] * n,
            "condition_type_concept_id": list(types),
            "condition_start_date": [date(2020, 1, 1)] * n,
            "condition_start_datetime": [datetime(2020, 1, 1, 9)] * n,
        }
    )
    ends = pl.LazyFrame(
        {"visit_occurrence_id": [1], "_visit_end": [datetime(2020, 1, 3, 10)]}
    )
    moved = (
        move_to_visit_end(df, ends, rules, moved_col="moved")
        .sort("i")
        .collect()["moved"]
    )
    assert dict(zip(types, moved.to_list())) == types
    # Notes: the retired Note Type "Discharge summary" like its successor, EHR discharge summary.
    assert {32824, 44814637} <= set(rules["type_concept_id"])


def test_the_guard_uses_visit_ends_corrected_to_not_precede_their_start(tmp_path: Path):
    """A visit whose end time precedes its start (a 00:00 placeholder on the start date) ends at 23:59:59 of that
    date (#103). The guard and the pre-check must read that corrected end: with the raw one, a billed diagnosis
    timed later on the admission day would count as already after the end and keep its time in the stay."""
    raw = tmp_path / "raw"
    stage_demo_as("5.4", raw)
    concept = pl.read_csv(raw / "concept.csv", infer_schema=False)
    pl.concat(
        [
            concept,
            pl.DataFrame(
                {
                    "concept_id": ["201826", EHR_BILLING],
                    "concept_name": ["diabetes", "EHR billing record"],
                    "domain_id": "Condition",
                    "vocabulary_id": ["SNOMED", "Type Concept"],
                    "concept_class_id": "Clinical Finding",
                    "concept_code": ["44054006", "OMOP4976894"],
                }
            ),
        ],
        how="diagonal",
    ).write_csv(raw / "concept.csv")
    n = 11  # enough that the pre-check's counts are not suppressed
    visits = pl.read_csv(raw / "visit_occurrence.csv", infer_schema=False)
    staged = visits.sort("visit_occurrence_id").head(n)["visit_occurrence_id"]
    is_staged = pl.col("visit_occurrence_id").is_in(staged.implode())
    visits.with_columns(
        visit_start_datetime=pl.when(is_staged)
        .then(pl.col("visit_start_date") + " 10:00:00")
        .otherwise(pl.col("visit_start_datetime")),
        visit_end_date=pl.when(is_staged)
        .then(pl.col("visit_start_date"))
        .otherwise(pl.col("visit_end_date")),
        visit_end_datetime=pl.when(is_staged)
        .then(pl.col("visit_start_date") + " 00:00:00")
        .otherwise(pl.col("visit_end_datetime")),
    ).write_csv(raw / "visit_occurrence.csv")
    conditions = (
        visits.filter(is_staged)
        .select("person_id", "visit_occurrence_id", "visit_start_date")
        .with_columns(
            condition_occurrence_id=pl.int_range(1, pl.len() + 1).cast(pl.String),
            condition_concept_id=pl.lit("201826"),
            condition_type_concept_id=pl.lit(EHR_BILLING),
            condition_start_date=pl.col("visit_start_date"),
            condition_start_datetime=pl.col("visit_start_date") + " 12:00:00",
        )
        .drop("visit_start_date")
    )
    write_export(
        conditions, CDM["5.4"]["condition_occurrence"], raw / "condition_occurrence.csv"
    )

    run_omop(
        tmp_path / "out",
        raw,
        "skip_stages=[sumeds_enrich]",
        env={"OMOP_VERSION": "5.4"},
    )
    events = read_events(tmp_path / "out")
    ends = visit_intervals(events.lazy()).collect().select("visit_occurrence_id", "end")
    starts = _condition_starts(events).select("visit_occurrence_id", "time")
    moved = starts.join(ends, on="visit_occurrence_id")
    assert moved.height == n
    # At the corrected end, 23:59:59 of the admission day, not at 12:00 after the raw 00:00 end.
    assert moved.select((pl.col("time") == pl.col("end")).all()).item()
    assert moved.select((pl.col("time").dt.time() == pl.time(23, 59, 59)).all()).item()

    report = precheck(raw, omop_version="5.4")
    assert report["visit_end_moves"]["condition_occurrence"]["moved"] == n


def test_the_postcheck_verifies_the_guard(runs, tmp_path: Path):
    """With `record_type` on, the post-check finds every guarded row at or after its visit's end. Without the
    guard, or without the `record_type` column (off by default), it checks nothing and says so: skipped, also when
    the concept table resolves the guard's concepts."""
    import shutil

    from OMOP_MEDS.postcheck import postcheck

    raw = runs[0]

    def billing_guard(cohort: Path) -> str:
        checks = postcheck(cohort, omop_dir=raw, exact=True)["checks"]
        return next(c["status"] for c in checks if c["id"] == "billing_guard")

    assert billing_guard(raw.parent / "default") == "pass"
    assert billing_guard(raw.parent / "unguarded") == "skipped"
    without = tmp_path / "without_record_type"
    shutil.copytree(raw.parent / "default", without)
    for fp in (without / "data").rglob("*.parquet"):
        pl.read_parquet(fp).drop("record_type").write_parquet(fp)
    assert billing_guard(without) == "skipped"
