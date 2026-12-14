"""Helpers shared by the test modules: the CDM schemas and staging the checked-in demo resources as OMOP input.

Imported as `from helpers import ...`, like `omop_run`: `tests/` has no `__init__.py`, so pytest puts it on
`sys.path`.
"""

import shutil
from pathlib import Path

import polars as pl
from MEDS_extract.config import MessyConfig
from omegaconf import OmegaConf

from OMOP_MEDS.omop_versions import (
    SUPPORTED_OMOP_VERSIONS,
    get_schema_loader,
    load_pre_meds_tables,
)
from OMOP_MEDS.stages import _pre_meds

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
    """The demo in `version`'s layout plus the concepts, care sites and visit_detail rows above."""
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
    pl.concat([concept, new], how="diagonal").write_csv(raw / "concept.csv")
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


def writable_copy(src: Path, dst: Path) -> Path:
    """Copy `src` (a shared, read-only run's input or output: `conftest.SharedRun`) to `dst`, writable."""
    shutil.copytree(src, dst)
    for path in [dst, *dst.rglob("*")]:
        path.chmod(0o755 if path.is_dir() else 0o644)
    return dst


def run_pre_meds_stage(raw: Path, out: Path, **options) -> Path:
    """The `omop_pre_meds` stage of `meds-extract-run spec=OMOP` alone, in this process: `raw` to pre-MEDS tables
    in `out`, with the stage `options` (e.g. `omop_version`). Without MEDS-Extract's stages, it takes a second or
    two instead of a whole run."""
    _pre_meds(
        OmegaConf.create(
            {
                "worker": 0,
                "input_dir": str(raw),
                "MESSY_config_fp": "OMOP",
                "stages": [],
                "do_overwrite": True,
                "stage_cfg": {**options, "output_dir": str(out)},
            }
        )
    )
    return out


def _pre_meds_tables(pre_meds_dir: Path) -> dict[str, pl.DataFrame]:
    tables = {}
    for fp in pre_meds_dir.iterdir():
        if fp.suffix == ".parquet":
            tables[fp.stem] = pl.read_parquet(fp)
        elif fp.is_dir() and not fp.name.startswith("."):
            tables[fp.name] = pl.read_parquet(fp / "*.parquet")
    return tables


def assert_same_pre_meds(pre_meds_dir: Path, reference_dir: Path) -> None:
    """Assert that two pre-MEDS outputs (`run_pre_meds_stage`) convert to the same MEDS data and code metadata.

    MEDS-Extract's stages and the code metadata stage read only the pre-MEDS tables, the same spec for every OMOP
    version, and from the stage's settings only its options: two inputs whose pre-MEDS tables are the same in
    every column the spec reads give the same events, whatever their OMOP version. So a test of the MEDS output of
    one version covers another whose pre-MEDS tables this finds the same. They are compared in every column both
    have; a column only one of them has is one of its CDM version's own, which the spec must not read.
    """
    tables, reference = _pre_meds_tables(pre_meds_dir), _pre_meds_tables(reference_dir)
    assert tables.keys() == reference.keys()
    read = MessyConfig.load("OMOP").needed_source_columns()
    for name, df in tables.items():
        ref = reference[name]
        common = [c for c in ref.columns if c in df.columns]
        assert set(read.get(name, [])) <= set(common), (name, read[name], common)
        # With the dtypes: `equals` compares them too.
        assert (
            df.select(common)
            .sort(common, nulls_last=True)
            .equals(ref.select(common).sort(common, nulls_last=True))
        ), name


#: Synthetic concepts for a vocabulary hierarchy over the demo (`stage_demo_with_hierarchy`), with their ancestors:
#: a SNOMED condition with a parent, a grandparent and an invalid parent; a non-standard ICD10CM code that maps to
#: it; an RxNorm drug under two ATC classes; and two concepts that are each other's ancestor (a cycle).
HIERARCHY_CONCEPTS = pl.DataFrame(
    {
        "concept_id": [f"21000000{i:02d}" for i in (1, 2, 3, 4, 5, 10, 11, 12, 20, 21)],
        "concept_name": [
            "Heart failure",
            "Left heart failure",
            "Heart disease",
            "Retired heart failure",
            "Left ventricular failure (ICD)",
            "Drug A",
            "ATC level 4",
            "ATC level 3",
            "Cycle A",
            "Cycle B",
        ],
        "domain_id": ["Condition"] * 5 + ["Drug"] * 3 + ["Condition"] * 2,
        "vocabulary_id": ["SNOMED"] * 4
        + ["ICD10CM", "RxNorm", "ATC", "ATC", "SNOMED", "SNOMED"],
        "concept_class_id": ["Clinical Finding"] * 4
        + [
            "4-char billing code",
            "Ingredient",
            "ATC 4th",
            "ATC 3rd",
            "Clinical Finding",
            "Clinical Finding",
        ],
        "standard_concept": ["S", "S", "S", None, None, "S", "C", "C", "S", "S"],
        "concept_code": [
            "S1",
            "S2",
            "S3",
            "S4",
            "I50.1",
            "R10",
            "A11",
            "A12",
            "X20",
            "X21",
        ],
        "valid_start_DATE": ["1970-01-01"] * 10,
        "valid_end_DATE": ["2099-12-31"] * 10,
        "invalid_reason": [None, None, None, "D", None, None, None, None, None, None],
    }
)
#: (ancestor, descendant, min_levels_of_separation), by concept_code.
HIERARCHY = [
    ("S1", "S1", 0),
    ("S2", "S2", 0),
    ("S1", "S2", 1),
    ("S3", "S1", 1),
    ("S3", "S2", 2),
    ("S4", "S2", 1),
    ("A11", "R10", 1),
    ("A12", "R10", 2),
    ("A12", "A11", 1),
    ("X20", "X21", 1),
    ("X21", "X20", 1),
]


def stage_demo_with_hierarchy(raw: Path) -> Path:
    """The demo resources (`stage_local_demo_omop`) with `HIERARCHY_CONCEPTS` and a `concept_ancestor` of
    `HIERARCHY`, and events of them for one demo person: conditions of SNOMED S2, ICD10CM I50.1 (which "Maps to"
    S2, not to itself) and X21, a drug exposure and a drug era of RxNorm R10."""
    stage_local_demo_omop(raw)
    concept = pl.read_csv(raw / "concept.csv", infer_schema=False)
    pl.concat([concept, HIERARCHY_CONCEPTS.select(concept.columns)]).write_csv(
        raw / "concept.csv"
    )
    ids = dict(
        zip(
            HIERARCHY_CONCEPTS["concept_code"],
            HIERARCHY_CONCEPTS["concept_id"].cast(pl.Int64),
        )
    )
    relationship = pl.read_csv(raw / "concept_relationship.csv", infer_schema=False)
    maps_to = [(ids[c], ids["S2" if c == "I50.1" else c]) for c in ids]
    pl.concat(
        [
            relationship,
            pl.DataFrame(
                {
                    "concept_id_1": [str(a) for a, _ in maps_to],
                    "concept_id_2": [str(b) for _, b in maps_to],
                }
            )
            .with_columns(
                relationship_id=pl.lit("Maps to"),
                valid_start_date=pl.lit("1970-01-01"),
                valid_end_date=pl.lit("2099-12-31"),
                invalid_reason=pl.lit(None, pl.Utf8),
            )
            .select(relationship.columns),
        ]
    ).write_csv(raw / "concept_relationship.csv")
    pl.DataFrame(
        {
            "ancestor_concept_id": [ids[a] for a, _, _ in HIERARCHY],
            "descendant_concept_id": [ids[d] for _, d, _ in HIERARCHY],
            "min_levels_of_separation": [n for _, _, n in HIERARCHY],
            "max_levels_of_separation": [n for _, _, n in HIERARCHY],
        }
    ).write_csv(raw / "concept_ancestor.csv")
    person = pl.read_csv(raw / "person.csv", infer_schema=False)["person_id"][0]
    conditions = ["S2", "I50.1", "X21"]
    write_export(
        pl.DataFrame(
            {
                "condition_occurrence_id": [str(i + 1) for i in range(3)],
                "person_id": [person] * 3,
                "condition_concept_id": [str(ids[c]) for c in conditions],
                "condition_start_date": ["2150-01-01"] * 3,
                "condition_end_date": ["2150-01-05"] * 3,
                "condition_type_concept_id": ["32817"] * 3,
            }
        ),
        CDM["5.3"]["condition_occurrence"],
        raw / "condition_occurrence.csv",
    )
    write_export(
        pl.DataFrame(
            {
                "drug_exposure_id": ["1"],
                "person_id": [person],
                "drug_concept_id": [str(ids["R10"])],
                "drug_exposure_start_date": ["2150-01-01"],
                "drug_exposure_end_date": ["2150-01-03"],
                "drug_type_concept_id": ["32817"],
            }
        ),
        CDM["5.3"]["drug_exposure"],
        raw / "drug_exposure.csv",
    )
    write_export(
        pl.DataFrame(
            {
                "drug_era_id": ["1"],
                "person_id": [person],
                "drug_concept_id": [str(ids["R10"])],
                "drug_era_start_date": ["2150-01-01"],
                "drug_era_end_date": ["2150-01-03"],
            }
        ),
        CDM["5.3"]["drug_era"],
        raw / "drug_era.csv",
    )
    return raw
