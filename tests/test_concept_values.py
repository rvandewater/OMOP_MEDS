"""Categorical results (`value_as_concept_id`) and units (`unit_concept_id`) reach MEDS as strings.

`concept_lookup_cols` adds a concept's `concept_name` or `concept_code`; the event configs use the name of a
categorical result as `text_value` and the UCUM code of a unit, else its source value, as `unit`. Its `code` field
builds a code component from a concept that is not the row's own (`join_concept_lookups`).
"""

from pathlib import Path

import polars as pl
import pytest
from helpers import CDM, CONFIGS, stage_demo_as
from omop_run import run_omop

from OMOP_MEDS.omop_versions import SUPPORTED_OMOP_VERSIONS
from OMOP_MEDS.pre_meds_utils import join_concept
from OMOP_MEDS.utils import code_concept_links
from OMOP_MEDS.postcheck import read_events

# Synthetic concepts, in the column layout of the demo's concept.csv.
CONCEPTS = pl.DataFrame(
    [
        (8840, "milligram per deciliter", "Unit", "UCUM", "Unit", "mg/dL"),
        (8587, "milliliter", "Unit", "UCUM", "Unit", "mL"),
        (9191, "Positive", "Meas Value", "SNOMED", "Qualifier Value", "10828004"),
        (9189, "Negative", "Meas Value", "SNOMED", "Qualifier Value", "260385009"),
        (45879404, "Never smoker", "Meas Value", "LOINC", "Answer", "LA18978-9"),
        (3013682, "Urea nitrogen", "Measurement", "LOINC", "Lab Test", "3094-0"),
    ],
    schema=[
        "concept_id",
        "concept_name",
        "domain_id",
        "vocabulary_id",
        "concept_class_id",
        "concept_code",
    ],
    orient="row",
).with_columns(
    standard_concept=pl.lit("S"),
    valid_start_DATE=pl.lit("1970-01-01"),
    valid_end_DATE=pl.lit("2099-12-31"),
    invalid_reason=pl.lit(None, pl.String),
)
# A known concept and the field a lookup gives for it, per field; and a concept missing from the vocabulary.
KNOWN = {
    "concept_code": (8840, "mg/dL"),
    "concept_name": (9191, "Positive"),
    "code": (8840, "UCUM//mg/dL"),
}
UNKNOWN = 999_999_999


@pytest.mark.parametrize("version", SUPPORTED_OMOP_VERSIONS)
def test_concept_lookups_of_each_versions_blocks(version):
    lookups = {
        table: block["concept_lookup_cols"]
        for table, block in CONFIGS[version].items()
        if block.get("concept_lookup_cols")
    }
    # device_exposure has no unit columns in 5.3, and its event config is shared by every version.
    assert lookups == {
        "observation": {
            "unit_concept_id": "concept_code",
            "value_as_concept_id": "concept_name",
            "qualifier_concept_id": "code",
        },
        "measurement": {
            "unit_concept_id": "concept_code",
            "value_as_concept_id": "concept_name",
            "operator_concept_id": "code",
        },
        "drug_exposure": {"route_concept_id": "code"},
        "condition_occurrence": {"condition_status_concept_id": "code"},
        "procedure_occurrence": {"modifier_concept_id": "code"},
        "specimen": {"unit_concept_id": "concept_code"},
        "dose_era": {"unit_concept_id": "concept_code"},
        "death": {"cause_concept_id": "code"},
        "visit_occurrence": {
            "admitted_from_concept_id": "code",
            "discharged_to_concept_id": "code",
        },
        "visit_detail": {
            "admitted_from_concept_id": "code",
            "discharged_to_concept_id": "code",
        },
        # episode is new in CDM 5.4.
        **(
            {"episode": {"episode_object_concept_id": "code"}}
            if version != "5.3"
            else {}
        ),
    }
    concept_df = CONCEPTS.lazy().with_columns(pl.col("concept_id").cast(pl.Int64))
    person_df = pl.LazyFrame(
        {"person_id": [1, 2, 3, 4]}, schema={"person_id": pl.Int64}
    )

    for table, table_lookups in lookups.items():
        block = dict(CONFIGS[version][table])
        block.pop("column_renames", None)
        # Concept known, 0 (no concept), null and missing from the vocabulary.
        df = pl.LazyFrame(
            # One person per row, to restore the row order after the joins.
            {"person_id": [1, 2, 3, 4]}
            | dict.fromkeys(block["reference_cols"], [None] * 4)
            | {
                col: [KNOWN[field][0], 0, None, UNKNOWN]
                for col, field in table_lookups.items()
            },
            schema_overrides=dict.fromkeys(
                [*block["reference_cols"], *table_lookups], pl.Int64
            ),
        )
        out = (
            join_concept(table, **block)(df, concept_df, person_df)
            .collect()
            .sort("person_id")
        )

        for col, field in table_lookups.items():
            name = f"{col.removesuffix('_concept_id')}_{field}"
            # A `code` keeps the ID of a concept missing from the vocabulary.
            unknown = f"concept_id//{UNKNOWN}" if field == "code" else None
            assert out.schema[name] == pl.String
            assert out[name].to_list() == [KNOWN[field][1], None, None, unknown], name

        # A lookup column missing from the input gives a null output column.
        missing = next(iter(table_lookups))
        out = join_concept(table, **block)(
            df.drop(missing), concept_df, person_df
        ).collect()
        name = f"{missing.removesuffix('_concept_id')}_{table_lookups[missing]}"
        assert out[name].null_count() == out.height == 4


def test_code_lookup_resolves_concept_source_value_and_id(tmp_path: Path):
    # `code` builds every code component and extension column from a concept that is not the row's own concept
    # (`join_concept_lookups`): no packaged block uses it yet, so a synthetic one does.
    block = {
        "output_data_cols": ["death_date", "cause_concept_id", "cause_source_value"],
        "concept_lookup_cols": {"cause_concept_id": "code"},
    }
    concept_df = CONCEPTS.lazy().with_columns(pl.col("concept_id").cast(pl.Int64))
    df = pl.LazyFrame(
        {
            "person_id": [1, 2, 3, 4, 5],
            # Known; 0 with a source value; missing from the vocabulary, with and without a source value; 0.
            "cause_concept_id": ["9191", "0", str(UNKNOWN), str(UNKNOWN), "0"],
            "cause_source_value": [" I21.9 ", " I21.9 ", "R99", " ", None],
            "death_date": ["2020-01-01"] * 5,
        }
    )
    persons = pl.LazyFrame(
        {"person_id": [1, 2, 3, 4, 5]}, schema={"person_id": pl.Int64}
    )

    out = (
        join_concept("death", **block)(df, concept_df, persons)
        .collect()
        .sort("person_id")
    )

    assert out.schema["cause_code"] == pl.String
    assert out.schema["cause_code_concept_id"] == pl.Int64
    assert out.select("cause_code", "cause_code_concept_id").rows() == [
        ("SNOMED//10828004", 9191),
        ("cause_source_value//I21.9", None),
        ("cause_source_value//R99", None),
        (f"concept_id//{UNKNOWN}", None),
        (None, None),
    ]
    # Without the concept ID or the source value column, the other fallbacks still apply.
    no_ids = join_concept("death", **block)(
        df.drop("cause_concept_id"), concept_df, persons
    )
    assert (
        no_ids.collect().sort("person_id")["cause_code"].to_list()[:2]
        == ["cause_source_value//I21.9"] * 2
    )
    no_text = join_concept("death", **block)(
        df.drop("cause_source_value"), concept_df, persons
    )
    assert no_text.collect().sort("person_id")["cause_code"].to_list() == [
        "SNOMED//10828004",
        None,
        f"concept_id//{UNKNOWN}",
        f"concept_id//{UNKNOWN}",
        None,
    ]

    # A code built only from `<x>_code` is linked to the concept in codes.parquet, through `<x>_code_concept_id`.
    out.write_parquet(tmp_path / "death.parquet")
    spec = {
        "death": {
            "death_cause": {
                "code": 'f"DEATH_CAUSE//{$cause_code}"',
                "time": "$death_date",
            }
        }
    }
    assert code_concept_links(tmp_path, spec).rows() == [
        ("DEATH_CAUSE//SNOMED//10828004", 9191)
    ]


@pytest.mark.parametrize("name", ["measurement.parquet", "measurement", "legacy"])
def test_codes_of_batched_tables_are_linked(tmp_path: Path, name: str) -> None:
    """A table is linked as one file, as a directory of parts `<table>/`, and as the older `<table>.parquet/`."""
    parts = [
        pl.DataFrame(
            {
                "preferred_vocabulary_name": ["LOINC"],
                "preferred_concept_name": [code],
                "preferred_concept_id": [concept_id],
            }
        )
        for code, concept_id in (("718-7", 3000963), ("2160-0", 3016723))
    ]
    if name == "measurement.parquet":
        pl.concat(parts).write_parquet(tmp_path / name)
    else:
        folder = tmp_path / ("measurement.parquet" if name == "legacy" else name)
        folder.mkdir()
        for i, part in enumerate(parts):
            part.write_parquet(folder / f"{i}.parquet")
    spec = {
        "measurement": {
            "measurement": {
                "code": 'f"{$preferred_vocabulary_name}//{$preferred_concept_name}"',
                "time": "$measurement_datetime",
            }
        }
    }
    assert sorted(code_concept_links(tmp_path, spec).rows()) == [
        ("LOINC//2160-0", 3016723),
        ("LOINC//718-7", 3000963),
    ]


def _stage_categorical_values_and_units(raw: Path) -> None:
    """Adds synthetic concepts, measurements and one categorical observation to staged demo resources."""
    concepts = pl.read_csv(raw / "concept.csv", infer_schema=False)
    pl.concat([concepts, CONCEPTS.cast(pl.String).select(concepts.columns)]).write_csv(
        raw / "concept.csv"
    )

    visit = pl.read_csv(raw / "visit_occurrence.csv", infer_schema=False).row(
        0, named=True
    )
    date = visit["visit_start_date"]
    # Categorical results without a number or string, and units by UCUM concept or by source value only. The
    # first two rows differ only in their result.
    known = pl.DataFrame(
        {
            "measurement_id": ["1", "2", "3", "4"],
            "measurement_concept_id": ["3013682"] * 4,
            "measurement_date": [date] * 4,
            "measurement_datetime": [f"{date} 08:00:00"] * 4,
            "measurement_type_concept_id": ["32817"] * 4,
            "value_as_number": [None, None, "5.4", "120"],
            "value_as_concept_id": ["9191", "9189", None, "0"],
            "unit_concept_id": [None, None, "8840", "0"],
            "unit_source_value": [None, None, "mg/dl", "mmHg"],
            "visit_occurrence_id": [visit["visit_occurrence_id"]] * 4,
            "person_id": [visit["person_id"]] * 4,
        }
    )
    # Like an OMOP export, with every CDM column, empty where unknown.
    known.select(
        pl.col(c) if c in known.columns else pl.lit(None, pl.String).alias(c)
        for c in CDM["5.3"]["measurement"]
    ).write_csv(raw / "measurement.csv")

    observations = pl.read_csv(raw / "observation.csv", infer_schema=False)
    bare = pl.all_horizontal(
        pl.col("value_as_number", "value_as_string", "value_as_concept_id").is_null()
    )
    first_bare = (
        pl.int_range(pl.len()) == observations.select(bare.arg_true().first()).item()
    )
    # Only a categorical result, and a unit by its source value only.
    changes = {
        "value_as_concept_id": "45879404",
        "unit_concept_id": "0",
        "unit_source_value": "kg",
    }
    observations.with_columns(
        pl.when(first_bare).then(pl.lit(v)).otherwise(c).alias(c)
        for c, v in changes.items()
    ).write_csv(raw / "observation.csv")

    # A single CSV file without `unit_source_value`, which the event config falls back to.
    specimens = pl.read_csv(raw / "specimen.csv", infer_schema=False)
    specimens.drop("unit_source_value").with_columns(
        unit_concept_id=pl.when(pl.int_range(pl.len()) == 0).then(pl.lit("8587"))
    ).write_csv(raw / "specimen.csv")


def test_categorical_values_and_unit_strings_reach_meds(tmp_path: Path, monkeypatch):
    raw = stage_demo_as("5.3", tmp_path / "raw")
    _stage_categorical_values_and_units(raw)
    monkeypatch.setenv("OMOP_VERSION", "5.3")

    run_omop(tmp_path / "out", raw, "skip_stages=[sumeds_enrich]")

    events = read_events(tmp_path / "out")

    def values(table: str, col: str) -> list:
        rows = events.filter(pl.col("table_name") == table)
        return sorted(rows[col].drop_nulls().to_list())

    assert events.filter(pl.col("table_name") == "measurement").height == 4
    assert values("measurement", "text_value") == ["Negative", "Positive"]
    assert values("measurement", "unit") == ["mg/dL", "mmHg"]
    assert values("observation", "text_value").count("Never smoker") == 1
    assert values("observation", "unit") == ["kg"]
    assert values("specimen", "unit") == ["mL"]
    assert events.schema["unit"] == pl.String
    assert events.filter(pl.col("unit").str.contains(r"^\d+$")).height == 0
