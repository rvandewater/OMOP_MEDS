"""Codes built from an OMOP concept end in its `concept_code`, never in its `concept_id`.

A `concept_id` can equal the `concept_code` of another concept in the same vocabulary, so a code ending in one
collides with a real code (#48). Era codes carry a prefix, so they never equal the code of the drug exposure or
condition occurrence they are derived from (#88). All vocabularies, codes and names below are synthetic.
"""

import polars as pl
import pytest
from dftly import Parser
from omegaconf import OmegaConf

from OMOP_MEDS import EVENT_CFG
from OMOP_MEDS.omop_versions import SUPPORTED_OMOP_VERSIONS, load_pre_meds_tables
from OMOP_MEDS.pre_meds_utils import SUBJECT_ID, join_concept

# Concept 10's concept_code is "20", and concept 20 exists in the same vocabulary.
CONCEPT = pl.LazyFrame(
    {
        "concept_id": [10, 20],
        "concept_name": ["Ten", "Twenty"],
        "vocabulary_id": ["VOC", "VOC"],
        "concept_code": ["20", "D20"],
    }
)
# Concept 999 is not in the concept table; 0 means "no concept".
CONCEPT_IDS = [10, 20, 999, 0]
TABLES = ["drug_exposure", "drug_era", "condition_era", "specimen", "device_exposure"]
BOUNDARY = r"//(start|end)$"
# Each era table and the table whose rows the CDM collapses into its eras.
ERA_SOURCES = {
    "condition_era": "condition_occurrence",
    "drug_era": "drug_exposure",
    "dose_era": "drug_exposure",
}


def _codes(table: str, version: str) -> pl.DataFrame:
    """(event, full_code, code, concept_id) for each concept in `CONCEPT_IDS`; `code` is `full_code` without
    //start or //end and, for an era, without its `<TABLE>//` prefix."""
    block = OmegaConf.to_container(load_pre_meds_tables(version)[table])
    block.pop("datetime_resolver", None)
    rows = {SUBJECT_ID: [1] * len(CONCEPT_IDS)}
    rows |= {col: CONCEPT_IDS for col in block["reference_cols"]}
    pre_meds = join_concept(table, **block)(
        pl.LazyFrame(rows).with_columns(table_name=pl.lit(table)),
        CONCEPT,
        pl.LazyFrame({SUBJECT_ID: [1]}),
    )
    events = OmegaConf.load(EVENT_CFG)[table]
    era_prefix = f"^{table.upper()}//" if table in ERA_SOURCES else "^$"
    return pl.concat(
        pre_meds.select(
            event=pl.lit(name),
            full_code=Parser()(str(event["code"])).polars_expr,
            concept_id=pl.col("preferred_concept_id").fill_null(0),
        )
        .with_columns(
            code=pl.col("full_code")
            .str.replace(BOUNDARY, "")
            .str.replace(era_prefix, "")
        )
        .collect()
        for name, event in events.items()
    )


@pytest.mark.parametrize("version", SUPPORTED_OMOP_VERSIONS)
@pytest.mark.parametrize("table", TABLES)
def test_codes_end_in_the_concept_code(table, version):
    codes = _codes(table, version)
    by_concept = dict(
        codes.group_by("concept_id").agg(pl.col("code").unique().sort()).iter_rows()
    )
    first_col = load_pre_meds_tables(version)[table]["reference_cols"][0]

    assert by_concept[10] == ["VOC//20"]
    assert by_concept[20] == ["VOC//D20"]
    # A concept missing from the concept table names its column and id, under a prefix no vocabulary has.
    [missing] = by_concept[999]
    assert missing.startswith(f"OMOP_{table}//{first_col}:999")
    assert by_concept[0] == [f"OMOP_{table}//UNK"]
    # No two concepts render the same code.
    assert (
        codes.group_by("code").agg(pl.col("concept_id").n_unique())["concept_id"].max()
        == 1
    )


@pytest.mark.parametrize("version", SUPPORTED_OMOP_VERSIONS)
def test_device_start_and_end_codes_match(version):
    codes = _codes("device_exposure", version)
    start, end = (
        codes.filter(pl.col("event") == event)
        .drop("event", "full_code")
        .sort("concept_id")
        .rows()
        for event in ("device_exposure", "device_exposure_end")
    )

    assert len(start) == len(CONCEPT_IDS)
    assert start == end


@pytest.mark.parametrize("version", SUPPORTED_OMOP_VERSIONS)
@pytest.mark.parametrize("era, source", ERA_SOURCES.items())
def test_era_codes_do_not_collide_with_their_source_events(era, source, version):
    era_codes, source_codes = _codes(era, version), _codes(source, version)

    # Every era code, fallbacks included, carries the era's prefix, so a predicate for a diagnosis or a drug
    # exposure (e.g. `VOC//20//start`) never matches an era start or end.
    assert era_codes["full_code"].str.starts_with(f"{era.upper()}//").all()
    assert not set(era_codes["full_code"]) & set(source_codes["full_code"])
    # Behind the prefix, an era of a known concept has the code of the rows it was derived from.
    known = pl.col("concept_id").is_in([10, 20])
    assert set(era_codes.filter(known)["code"]) == set(
        source_codes.filter(known)["code"]
    )
