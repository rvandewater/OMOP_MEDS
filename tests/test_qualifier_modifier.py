"""An observation's qualifier (`qualifier`) and a procedure's modifier (`modifier`), in every OMOP version."""

from pathlib import Path

import polars as pl
import pytest
from helpers import (
    CDM,
    assert_same_pre_meds,
    run_pre_meds_stage,
    stage_demo_as,
    write_export,
)
from omop_run import run_omop

from OMOP_MEDS.omop_versions import SUPPORTED_OMOP_VERSIONS
from OMOP_MEDS.postcheck import read_events

CONCEPT_COLUMNS = [
    "concept_id",
    "concept_name",
    "domain_id",
    "vocabulary_id",
    "concept_class_id",
    "concept_code",
]
#: Synthetic qualifier and modifier concepts.
QUALIFIER = ("2000900101", "Severe", "Observation", "TEST", "Qualifier Value", "SEV")
MODIFIER = (
    "2000900102",
    "Bilateral procedure",
    "Observation",
    "TEST",
    "CPT4 Modifier",
    "50",
)
#: Observations and procedures: (concept ID, source value, expected column value). A concept 0 or null falls back
#: to the source value, as every `code` lookup does; without either the column is null.
OBSERVATIONS = [
    (QUALIFIER[0], "severe", "TEST//SEV"),
    ("0", " mild ", "qualifier_source_value//mild"),
    ("0", None, None),
    (None, None, None),
]
PROCEDURES = [
    (MODIFIER[0], "50", "TEST//50"),
    ("0", "RT", "modifier_source_value//RT"),
    (None, None, None),
]


def _stage(version: str, raw: Path) -> None:
    stage_demo_as(version, raw)
    concept_fp = raw / "concept.csv"
    concepts = pl.read_csv(concept_fp, infer_schema=False)
    new = pl.DataFrame([QUALIFIER, MODIFIER], schema=CONCEPT_COLUMNS, orient="row")
    pl.concat([concepts, new], how="diagonal").write_csv(concept_fp)

    visit = pl.read_csv(raw / "visit_occurrence.csv", infer_schema=False).row(
        0, named=True
    )
    date = visit["visit_start_date"]
    ids = {
        "person_id": pl.lit(visit["person_id"]),
        "visit_occurrence_id": pl.lit(visit["visit_occurrence_id"]),
    }
    n = pl.int_range(1, pl.len() + 1).cast(pl.Utf8)

    observations = pl.DataFrame(
        [row[:2] for row in OBSERVATIONS],
        schema=["qualifier_concept_id", "qualifier_source_value"],
        orient="row",
    ).with_columns(
        observation_id=n,
        observation_concept_id=pl.lit("2000900103"),
        observation_date=pl.lit(date),
        # One time per row, so that no two events collapse into one.
        observation_datetime=pl.lit(f"{date} 08:00:0") + n,
        observation_type_concept_id=pl.lit("32817"),
        **ids,
    )
    write_export(observations, CDM[version]["observation"], raw / "observation.csv")

    procedures = pl.DataFrame(
        [row[:2] for row in PROCEDURES],
        schema=["modifier_concept_id", "modifier_source_value"],
        orient="row",
    ).with_columns(
        procedure_occurrence_id=n,
        procedure_concept_id=pl.lit("2000900104"),
        procedure_date=pl.lit(date),
        procedure_datetime=pl.lit(f"{date} 09:00:0") + n,
        # CDM 5.4+ only: write_export leaves out what the version lacks.
        procedure_end_date=pl.lit(date),
        procedure_end_datetime=pl.lit(f"{date} 10:00:0") + n,
        procedure_type_concept_id=pl.lit("32817"),
        **ids,
    )
    write_export(
        procedures,
        CDM[version]["procedure_occurrence"],
        raw / "procedure_occurrence.csv",
    )


#: The versions run through the whole ETL: 5.3, which has no procedure end, and 5.4. CDM 5.5 has the same
#: columns as 5.4 here: it gives 5.4's pre-MEDS tables, so its events (`test_5_5_gives_the_pre_meds_tables_of_5_4`).
FULL_RUN_VERSIONS = ["5.3", "5.4"]


@pytest.fixture(scope="module", params=FULL_RUN_VERSIONS)
def events(request, tmp_path_factory) -> tuple[str, pl.DataFrame]:
    version = request.param
    tmp = tmp_path_factory.mktemp(f"qualifier_modifier_{version}")
    _stage(version, tmp / "raw")
    run_omop(
        tmp / "out",
        tmp / "raw",
        "skip_stages=[sumeds_enrich]",
        env={"OMOP_VERSION": version},
    )
    return version, read_events(tmp / "out")


def _table(events: pl.DataFrame, table: str) -> pl.DataFrame:
    return events.filter(pl.col("table_name") == table).sort("time")


def test_observation_qualifier(events):
    _, events = events
    observations = _table(events, "observation")

    assert observations["qualifier"].to_list() == [q for *_, q in OBSERVATIONS]
    assert events.schema["qualifier"] == pl.String
    others = events.filter(pl.col("table_name") != "observation")
    assert others["qualifier"].null_count() == others.height


def test_procedure_modifier_on_start_and_end(events):
    version, events = events
    procedures = _table(events, "procedure_occurrence")
    starts = procedures.filter(~pl.col("code").str.ends_with("//end"))
    ends = procedures.filter(pl.col("code").str.ends_with("//end"))
    expected = [m for *_, m in PROCEDURES]

    assert starts["modifier"].to_list() == expected
    # It describes the procedure as performed: on its end too, like record_type. CDM 5.3 has no procedure end.
    assert ends["modifier"].to_list() == ([] if version == "5.3" else expected)
    assert events.schema["modifier"] == pl.String
    others = events.filter(pl.col("table_name") != "procedure_occurrence")
    assert others["modifier"].null_count() == others.height


def test_5_5_gives_the_pre_meds_tables_of_5_4(tmp_path: Path):
    assert set(SUPPORTED_OMOP_VERSIONS) == {*FULL_RUN_VERSIONS, "5.5"}
    pre_meds = {}
    for version in ("5.4", "5.5"):
        _stage(version, tmp_path / f"raw_{version}")
        pre_meds[version] = run_pre_meds_stage(
            tmp_path / f"raw_{version}",
            tmp_path / f"pre_meds_{version}",
            omop_version=version,
        )
    procedures = pl.read_parquet(pre_meds["5.5"] / "procedure_occurrence.parquet")
    assert procedures.height == len(PROCEDURES)
    assert procedures["procedure_end_datetime"].null_count() == 0
    assert_same_pre_meds(pre_meds["5.5"], pre_meds["5.4"])
