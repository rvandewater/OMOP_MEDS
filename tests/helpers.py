"""Helpers shared by the test modules: the CDM schemas and staging the checked-in demo resources as OMOP input.

Imported as `from helpers import ...`, like `omop_run`: `tests/` has no `__init__.py`, so pytest puts it on
`sys.path`.
"""

import shutil
from pathlib import Path

import polars as pl
from omegaconf import OmegaConf

from OMOP_MEDS.omop_versions import (
    SUPPORTED_OMOP_VERSIONS,
    get_schema_loader,
    load_pre_meds_tables,
)

DEMO_RESOURCES_DIR = Path(__file__).resolve().parent / "demo_resources"


def _cdm_fields(version: str) -> dict[str, dict[str, object]]:
    """{table: {field: Arrow type}} of every CDM table of an OMOP version."""
    schema = get_schema_loader(version)
    return {table: dict(schema.get_schema(table)) for table in schema.get_table_names()}


CDM = {version: _cdm_fields(version) for version in SUPPORTED_OMOP_VERSIONS}
CONFIGS = {
    version: OmegaConf.to_container(load_pre_meds_tables(version))
    for version in SUPPORTED_OMOP_VERSIONS
}

# OMOP CDM 5.4 renamed the visit admission and discharge columns (cdm54Changes.html).
VISIT_COLUMNS_RENAMED_IN_5_4 = {
    "admitting_source_concept_id": "admitted_from_concept_id",
    "admitting_source_value": "admitted_from_source_value",
    "discharge_to_concept_id": "discharged_to_concept_id",
    "discharge_to_source_value": "discharged_to_source_value",
}
N_SPECIMENS = 3


def write_export(df: pl.DataFrame, cdm_columns, fp: Path) -> None:
    """Like an OMOP export, with every CDM column of the version, empty where unknown."""
    df.select(
        pl.col(c) if c in df.columns else pl.lit(None, pl.Utf8).alias(c)
        for c in cdm_columns
    ).write_csv(fp)


def map_demo_concepts_to_themselves(raw: Path) -> None:
    """Write `raw/concept_relationship.csv` mapping every concept of the demo's concept table to itself.

    The demo resources ship no concept_relationship table.
    """
    pl.read_csv(DEMO_RESOURCES_DIR / "concept.csv").select(
        pl.col("concept_id").cast(pl.Int64).alias("concept_id_1"),
        pl.col("concept_id").cast(pl.Int64).alias("concept_id_2"),
    ).with_columns(
        relationship_id=pl.lit("Maps to"),
        valid_start_date=pl.lit("1970-01-01"),
        valid_end_date=pl.lit("2099-12-31"),
        invalid_reason=pl.lit(None, dtype=pl.Utf8),
    ).write_csv(raw / "concept_relationship.csv")


def stage_local_demo_omop(raw_input_dir: Path) -> Path:
    """Copy the demo resources (OMOP 5.3) into an OMOP input dir, with concept_relationship added."""
    raw_input_dir.mkdir(parents=True, exist_ok=True)
    for fp in DEMO_RESOURCES_DIR.glob("*.csv"):
        shutil.copy2(fp, raw_input_dir / fp.name)
    if not (raw_input_dir / "concept_relationship.csv").exists():
        map_demo_concepts_to_themselves(raw_input_dir)
    return raw_input_dir


def stage_demo_as(version: str, raw: Path) -> Path:
    """Write the OMOP 5.3 demo resources, plus a few specimens, in the column layout of `version`."""
    assert set(VISIT_COLUMNS_RENAMED_IN_5_4) <= set(CDM["5.3"]["visit_occurrence"])
    assert set(VISIT_COLUMNS_RENAMED_IN_5_4.values()) <= set(
        CDM["5.4"]["visit_occurrence"]
    )

    raw.mkdir(parents=True)
    for fp in DEMO_RESOURCES_DIR.glob("*.csv"):
        shutil.copy2(fp, raw / fp.name)
    map_demo_concepts_to_themselves(raw)

    visits = pl.read_csv(raw / "visit_occurrence.csv", infer_schema=False)
    first_visits = (
        visits.group_by("person_id")
        .agg(
            pl.col(
                "visit_occurrence_id", "visit_start_date", "visit_start_datetime"
            ).min()
        )
        .sort("person_id")
        .head(N_SPECIMENS)
    )
    # Like an OMOP export, with every CDM column of the version, empty where unknown.
    known = {
        "specimen_id": pl.int_range(1, pl.len() + 1).cast(pl.Utf8),
        "person_id": pl.col("person_id"),
        "specimen_concept_id": pl.lit("4001225"),
        "specimen_type_concept_id": pl.lit("32817"),
        "specimen_date": pl.col("visit_start_date"),
        "specimen_datetime": pl.col("visit_start_datetime"),
        "quantity": pl.lit("1"),
        "visit_occurrence_id": pl.col("visit_occurrence_id"),
    }
    first_visits.select(
        known.get(c, pl.lit(None, pl.Utf8)).alias(c) for c in CDM[version]["specimen"]
    ).write_csv(raw / "specimen.csv")

    if version != "5.3":
        visits.rename(VISIT_COLUMNS_RENAMED_IN_5_4).write_csv(
            raw / "visit_occurrence.csv"
        )
    if version == "5.5":
        observations = pl.read_csv(raw / "observation.csv", infer_schema=False)
        every_10th = pl.int_range(pl.len()) % 10 == 0
        observations.with_columns(
            value_as_date=pl.when(every_10th).then(pl.col("observation_date")),
            unit_source_concept_id=pl.when(every_10th).then(pl.lit("8587")),
            value_as_source_concept_id=pl.when(every_10th).then(pl.lit("45877994")),
        ).write_csv(raw / "observation.csv")
    return raw


VISIT_DETAIL_CONCEPTS = {
    # concept_id: (concept_name, concept_code)
    "32037": ("Intensive Care", "OMOP4822460"),
    "9201": ("Inpatient Visit", "IP"),
}
#: Concept 0, "No matching concept", as a real OMOP concept table has it (the demo's has none): a lookup that
#: treats it as a concept codes rows without one `None//No matching concept`.
CONCEPT_ZERO = {
    "concept_id": "0",
    "concept_name": "No matching concept",
    "domain_id": "Metadata",
    "vocabulary_id": "None",
    "concept_class_id": "Undefined",
    "standard_concept": None,
    "concept_code": "No matching concept",
    "valid_start_DATE": "1970-01-01",
    "valid_end_DATE": "2099-12-31",
}
CARE_SITES = {"1": "Medical ICU", "2": "Cardiology ward"}
# (visit_detail_concept_id, care_site_id, with datetimes, with an end)
VISIT_DETAIL_SEGMENTS = [
    ("32037", "1", True, True),
    ("9201", "2", True, True),
    # Date-only: the start at the start of its date (an anchor, like a visit start), the end at its end.
    ("32037", "1", False, True),
    # A care site missing from care_site; and concept 0, which no concept row resolves.
    ("0", "99", True, True),
    # No end date or datetime: a start, but no end event without a time.
    ("9201", "2", True, False),
]


def stage_visit_details(version: str, raw: Path) -> pl.DataFrame:
    """The demo in `version`'s layout plus the concepts (and concept 0, `CONCEPT_ZERO`), care sites and visit_detail
    rows above."""
    stage_demo_as(version, raw)
    concept = pl.read_csv(raw / "concept.csv", infer_schema=False)
    new = pl.DataFrame(
        {
            "concept_id": list(VISIT_DETAIL_CONCEPTS),
            "concept_name": [name for name, _ in VISIT_DETAIL_CONCEPTS.values()],
            "domain_id": "Visit",
            "vocabulary_id": "Visit",
            "concept_class_id": "Visit",
            "standard_concept": "S",
            "concept_code": [code for _, code in VISIT_DETAIL_CONCEPTS.values()],
            "valid_start_DATE": "1970-01-01",
            "valid_end_DATE": "2099-12-31",
        }
    )
    zero = pl.DataFrame([CONCEPT_ZERO], schema=dict.fromkeys(CONCEPT_ZERO, pl.String))
    pl.concat([concept, new, zero], how="diagonal").write_csv(raw / "concept.csv")
    relationship = pl.read_csv(raw / "concept_relationship.csv", infer_schema=False)
    pl.concat(
        [
            relationship,
            new.select(
                concept_id_1="concept_id",
                concept_id_2="concept_id",
                relationship_id=pl.lit("Maps to"),
                valid_start_date="valid_start_DATE",
                valid_end_date="valid_end_DATE",
            ),
        ],
        how="diagonal",
    ).write_csv(raw / "concept_relationship.csv")
    write_export(
        pl.DataFrame(
            {
                "care_site_id": list(CARE_SITES),
                "care_site_name": list(CARE_SITES.values()),
            }
        ),
        CDM[version]["care_site"],
        raw / "care_site.csv",
    )

    visits = (
        pl.read_csv(raw / "visit_occurrence.csv", infer_schema=False)
        .sort("visit_occurrence_id")
        .head(len(VISIT_DETAIL_SEGMENTS))
    )
    concept_id, care_site_id, timed, ended = (
        list(c) for c in zip(*VISIT_DETAIL_SEGMENTS)
    )
    segments = visits.select(
        "person_id",
        "visit_occurrence_id",
        pl.int_range(1, pl.len() + 1).cast(pl.Utf8).alias("visit_detail_id"),
        pl.Series("visit_detail_concept_id", concept_id),
        pl.Series("care_site_id", care_site_id),
        pl.lit("32817").alias("visit_detail_type_concept_id"),
        visit_detail_start_date=pl.col("visit_start_date"),
        visit_detail_start_datetime=pl.when(pl.Series(timed)).then(
            pl.col("visit_start_datetime")
        ),
        visit_detail_end_date=pl.when(pl.Series(ended)).then(pl.col("visit_end_date")),
        visit_detail_end_datetime=pl.when(pl.Series(timed) & pl.Series(ended)).then(
            pl.col("visit_end_datetime")
        ),
    )
    write_export(segments, CDM[version]["visit_detail"], raw / "visit_detail.csv")
    return segments.with_columns(
        pl.col("visit_occurrence_id", "person_id").cast(pl.Int64)
    )
