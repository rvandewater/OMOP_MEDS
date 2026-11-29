"""Branch coverage for `pre_meds_utils` helpers and `utils.finish_codes_metadata` on tiny synthetic data.

Each test pins one code path that the end-to-end runs over the demo resources never take: a table stored as a
directory, persons without a death table or birth datetime, concept joins with default or string arguments,
re-running metadata setup over existing outputs, and so on.
"""

import datetime as dt
import logging
import shutil
from pathlib import Path

import polars as pl
import polars.selectors as cs
import pytest
from loguru import logger
from omop_schema.utils import get_schema_loader

from OMOP_MEDS.pre_meds_utils import (
    SUBJECT_ID,
    build_preferred_event_datetime,
    calculate_nlp_features,
    col_selector,
    extract_nlp_features,
    get_patient_link,
    get_table_path,
    join_concept,
    set_up_metadata,
)
from OMOP_MEDS.pre_meds import unprefixed_view
from OMOP_MEDS.utils import finish_codes_metadata

DEMO_RESOURCES_DIR = Path(__file__).resolve().parent / "demo_resources"
SCHEMA_LOADER = get_schema_loader(5.3)
ALL_NLP_FEATURES = [
    "word_count",
    "char_count",
    "sentence_count",
    "avg_word_length",
    "avg_sentence_length",
    "punctuation_count",
    "digit_count",
    "uppercase_count",
    "unique_word_count",
    "lexical_diversity",
]


# --- get_table_path / build_preferred_event_datetime ------------------------------------------------------


def test_get_table_path_resolves_directories_files_and_missing_tables(tmp_path: Path):
    (tmp_path / "measurement").mkdir()
    (tmp_path / "person.csv.gz").write_bytes(b"")

    assert get_table_path(tmp_path, "measurement") == tmp_path / "measurement"
    assert get_table_path(tmp_path, "person") == tmp_path / "person.csv.gz"
    assert get_table_path(tmp_path, "death") is None


def test_preferred_datetime_without_override_or_usable_column_is_a_typed_null():
    schema = pl.Schema({"note_id": pl.Int64})

    expr = build_preferred_event_datetime(
        schema,
        primary_datetime_col="note_datetime",
        primary_date_col="note_date",
        use_override_if_later=False,
    )
    out = pl.DataFrame({"note_id": [1, 2]}).with_columns(expr)

    assert out.columns == ["note_id", "preferred_time"]
    assert out.schema["preferred_time"] == pl.Datetime("us")
    assert out["preferred_time"].null_count() == 2


# --- get_patient_link -------------------------------------------------------------------------------------


def _persons(with_gender: bool = True) -> pl.LazyFrame:
    data = {
        SUBJECT_ID: [1, 2, 3],
        "year_of_birth": [1980, 1990, 2000],
        "month_of_birth": [1, 2, 3],
        "day_of_birth": [1, 2, 3],
    }
    if with_gender:
        data["gender_concept_id"] = [8507, 8532, 0]
    return pl.LazyFrame(data)


VISITS = pl.LazyFrame({SUBJECT_ID: [1, 2, 3]})


def _link(person_df: pl.LazyFrame, death_df: pl.LazyFrame | None, **kwargs):
    return (
        get_patient_link(person_df, death_df, VISITS, SCHEMA_LOADER, **kwargs)
        .collect()
        .sort(SUBJECT_ID)
    )


def test_patient_link_uses_gender_concept_and_birth_parts_and_death_date():
    # No gender_source_concept_id and no birth_datetime: gender comes from gender_concept_id and the birth
    # datetime is assembled from year/month/day. A date-only death table falls back to death_date, at the end of
    # the day, like every event without a datetime.
    death = pl.LazyFrame({SUBJECT_ID: [2], "death_date": [dt.date(2020, 5, 1)]})

    out = _link(_persons(), death)

    assert out["gender"].to_list() == ["Male", "Female", "0"]
    assert out["date_of_birth"].to_list() == [
        dt.datetime(1980, 1, 1),
        dt.datetime(1990, 2, 2),
        dt.datetime(2000, 3, 3),
    ]
    assert out["date_of_death"].to_list() == [
        None,
        dt.datetime(2020, 5, 1, 23, 59, 59),
        None,
    ]
    assert out["table_name"].unique().to_list() == ["person"]


# Per person: standard filled and source 0; standard 0 and source filled; both filled and different; both 0;
# both null; standard null and source filled.
GENDER_STANDARD = [8507, 0, 8507, 0, None, None]
GENDER_SOURCE = [0, 8532, 8532, 0, None, 8507]


@pytest.mark.parametrize(
    ("prefer_source", "expected"),
    [
        (False, ["Male", "Female", "Male", "0", None, "Male"]),
        (True, ["Male", "Female", "Female", "0", None, "Male"]),
    ],
)
def test_patient_link_gender_prefers_one_concept_and_falls_back_to_the_other(
    prefer_source: bool, expected: list
):
    persons = pl.LazyFrame(
        {
            SUBJECT_ID: [1, 2, 3, 4, 5, 6],
            "year_of_birth": [1980] * 6,
            "month_of_birth": [1] * 6,
            "day_of_birth": [1] * 6,
            "gender_concept_id": GENDER_STANDARD,
            "gender_source_concept_id": GENDER_SOURCE,
        },
        schema_overrides={
            "gender_concept_id": pl.Int64,
            "gender_source_concept_id": pl.Int64,
        },
    )
    visits = pl.LazyFrame({SUBJECT_ID: [1, 2, 3, 4, 5, 6]})

    out = (
        get_patient_link(
            persons, None, visits, SCHEMA_LOADER, prefer_source=prefer_source
        )
        .collect()
        .sort(SUBJECT_ID)
    )

    assert out.schema["gender"] == pl.String
    assert out["gender"].to_list() == expected


@pytest.mark.parametrize("prefer_source", [False, True])
@pytest.mark.parametrize(
    ("column", "values", "expected"),
    [
        ("gender_concept_id", [8507, 8532, 0], ["Male", "Female", "0"]),
        (
            "gender_source_concept_id",
            [8532, 4214687, None],
            ["Female", "4214687", None],
        ),
    ],
)
def test_patient_link_gender_uses_the_only_gender_column(
    column: str, values: list, expected: list, prefer_source: bool
):
    persons = _persons(with_gender=False).with_columns(
        pl.Series(column, values, dtype=pl.Int64)
    )

    out = _link(persons, None, prefer_source=prefer_source)

    assert out["gender"].to_list() == expected


def test_patient_link_without_gender_columns_has_null_gender():
    out = _link(_persons(with_gender=False), None)

    assert out["gender"].null_count() == 3


def test_patient_link_without_death_table_has_typed_null_deaths():
    out = _link(_persons(), None)

    assert out.height == 3
    assert out.schema["date_of_death"] == pl.Datetime("us")
    assert out["date_of_death"].null_count() == 3


def test_patient_link_death_table_without_death_columns_yields_null_deaths():
    death = pl.LazyFrame({SUBJECT_ID: [2], "cause_source_value": ["x"]})

    out = _link(_persons(), death)

    assert out["date_of_death"].null_count() == 3


def test_patient_link_limit_and_missing_gender():
    out = _link(_persons(with_gender=False), None, limit=2)

    assert out[SUBJECT_ID].to_list() == [1, 2]
    assert out["gender"].null_count() == 2


# --- join_concept -----------------------------------------------------------------------------------------

CONCEPTS = pl.LazyFrame(
    {
        "concept_id": [10, 20],
        "vocabulary_id": ["LOINC", "SNOMED"],
        "concept_name": ["Heart rate", "Fever"],
        "concept_code": ["8867-4", "386661006"],
    }
)
PERSONS = pl.LazyFrame({SUBJECT_ID: [1, 2]})


def test_join_concept_with_defaults_keeps_subject_and_table_name_only():
    df = pl.LazyFrame(
        {
            SUBJECT_ID: [1, 2, 3],
            "value_as_number": [1.0, 2.0, 3.0],
            "table_name": ["observation"] * 3,
        }
    )

    out = join_concept("observation")(df, CONCEPTS, PERSONS).collect().sort(SUBJECT_ID)

    # Person 3 is not in the person table, so it is dropped.
    assert out.columns == [SUBJECT_ID, "table_name"]
    assert out.rows() == [(1, "observation"), (2, "observation")]


def test_join_concept_with_a_single_reference_column_given_as_str():
    df = pl.LazyFrame(
        {
            SUBJECT_ID: [1, 2],
            "observation_concept_id": [10, 0],
            "value_as_number": [70.0, 38.5],
        }
    )

    fn = join_concept(
        "observation",
        "observation_concept_id",
        output_data_cols=["value_as_number"],
        concept_cols=["concept_name"],
    )
    out = fn(df, CONCEPTS, PERSONS).collect().sort(SUBJECT_ID)

    assert out.columns == [
        "value_as_number",
        "concept_name",
        SUBJECT_ID,
        "preferred_concept_name",
        "preferred_vocabulary_name",
        "preferred_concept_id",
    ]
    # Concept id 0 means "no concept": it is nulled, joins nothing, and the vocabulary falls back to the
    # table-specific OMOP_<table> name. With one reference column the code ends in the concept_code, as
    # with two, and the concept the code metadata is joined on is the concept_id.
    assert out.select(
        "concept_name",
        "preferred_concept_name",
        "preferred_vocabulary_name",
        "preferred_concept_id",
    ).rows() == [
        ("Heart rate", "8867-4", "LOINC", 10),
        (None, None, "OMOP_observation", None),
    ]


# --- col_selector -----------------------------------------------------------------------------------------

WIDE = pl.DataFrame(
    {
        "person_id": [1],
        "visit_id": [2],
        "x_source_value": ["a"],
        "y_source_value": ["b"],
    }
)


def test_col_selector_requires_columns_or_patterns():
    with pytest.raises(ValueError, match="Provide at least one of"):
        col_selector()


@pytest.mark.parametrize(
    ("kwargs", "expected"),
    [
        ({"columns": ["person_id", "visit_id"]}, ["person_id", "visit_id"]),
        ({"patterns": "_source_value$"}, ["x_source_value", "y_source_value"]),
        (
            {"columns": ["person_id"], "patterns": ["^x_", "^y_"]},
            ["person_id", "x_source_value", "y_source_value"],
        ),
    ],
    ids=["columns", "str_pattern", "columns_and_patterns"],
)
def test_col_selector_selects_by_name_and_pattern(kwargs, expected):
    assert WIDE.select(col_selector(**kwargs)).columns == expected


# --- the MIMIC-IV OMOP demo's 2b_ prefix ------------------------------------------------------------------


def test_prefixed_demo_tables_are_read_through_links_and_never_renamed(tmp_path: Path):
    raw = tmp_path / "raw"
    raw.mkdir()
    for name in ["2b_concept.csv", "2b_vocabulary.csv", "person.csv"]:
        (raw / name).write_text(name)

    view = unprefixed_view(raw, tmp_path / "view")

    assert sorted(p.name for p in raw.iterdir()) == [
        "2b_concept.csv",
        "2b_vocabulary.csv",
        "person.csv",
    ]
    assert sorted(p.name for p in view.iterdir()) == [
        "concept.csv",
        "person.csv",
        "vocabulary.csv",
    ]
    assert get_table_path(view, "concept").read_text() == "2b_concept.csv"


# --- set_up_metadata --------------------------------------------------------------------------------------


def _stage_omop(raw: Path, tables=("concept", "person", "death", "visit_occurrence")):
    """Copy demo tables into `raw` and add a concept_relationship mapping each concept to itself."""
    raw.mkdir(parents=True)
    for table in tables:
        shutil.copy2(DEMO_RESOURCES_DIR / f"{table}.csv", raw / f"{table}.csv")
    concept_ids = pl.read_csv(DEMO_RESOURCES_DIR / "concept.csv")["concept_id"]
    pl.DataFrame(
        {
            "concept_id_1": concept_ids,
            "concept_id_2": concept_ids,
            "relationship_id": "Maps to",
            "valid_start_date": "1970-01-01",
            "valid_end_date": "2099-12-31",
            "invalid_reason": pl.Series([None] * len(concept_ids), dtype=pl.String),
        }
    ).write_csv(raw / "concept_relationship.csv")
    return raw


def _set_up(
    raw: Path,
    out: Path,
    do_overwrite: bool,
    join_on_visit: bool = True,
    prefer_source: bool = False,
):
    out.mkdir(parents=True, exist_ok=True)
    return set_up_metadata(
        MEDS_input_dir=out,
        do_overwrite=do_overwrite,
        OMOP_input_dir=raw,
        join_on_visit=join_on_visit,
        limit=0,
        schema_loader=SCHEMA_LOADER,
        selector=cs.all(),
        prefer_source=prefer_source,
    )


METADATA_FILES = [
    "codes.parquet",
    "concept.parquet",
    "concept_relationship.parquet",
    "person_birth_death.parquet",
]


def _persons_with_visits() -> int:
    visits = pl.read_csv(
        DEMO_RESOURCES_DIR / "visit_occurrence.csv", infer_schema=False
    )
    persons = pl.read_csv(DEMO_RESOURCES_DIR / "person.csv", infer_schema=False)
    return persons.join(visits.select(SUBJECT_ID), on=SUBJECT_ID, how="semi")[
        SUBJECT_ID
    ].n_unique()


def _plant_sentinels(out: Path) -> None:
    """Replace each metadata output with a recognisably different file.

    concept: 1 row; person: 2 rows; codes: 3 rows; concept_relationship: 4 rows with no "Maps to" link, so
    codes rebuilt from it carry no parent codes (the staged CSV maps every concept to itself).
    """
    pl.read_parquet(out / "concept.parquet").head(1).write_parquet(
        out / "concept.parquet"
    )
    pl.read_parquet(out / "person_birth_death.parquet").head(2).write_parquet(
        out / "person_birth_death.parquet"
    )
    pl.read_parquet(out / "codes.parquet").head(3).write_parquet(out / "codes.parquet")
    pl.read_parquet(out / "concept_relationship.parquet").head(4).with_columns(
        relationship_id=pl.lit("Is a")
    ).write_parquet(out / "concept_relationship.parquet")


def test_set_up_metadata_writes_then_reuses_existing_outputs(tmp_path: Path):
    raw = _stage_omop(tmp_path / "raw")
    out = tmp_path / "pre_MEDS"

    concept_df, patient_df = _set_up(raw, out, do_overwrite=False)

    assert sorted(p.name for p in out.iterdir()) == METADATA_FILES
    assert concept_df.collect().height == 3885
    assert patient_df.collect()[SUBJECT_ID].n_unique() == _persons_with_visits()
    assert pl.read_parquet(out / "codes.parquet")["parent_codes"].null_count() == 0

    _plant_sentinels(out)
    concept_df, patient_df = _set_up(raw, out, do_overwrite=False)

    assert concept_df.collect().height == 1
    assert patient_df.collect().height == 2
    assert pl.read_parquet(out / "codes.parquet").height == 3, "existing codes reused"

    # Missing codes are rebuilt, from the reused 1-row concept and link-free concept_relationship sentinels.
    (out / "codes.parquet").unlink()
    _set_up(raw, out, do_overwrite=False)

    codes = pl.read_parquet(out / "codes.parquet")
    assert codes.height == 1
    assert codes["parent_codes"].to_list() == [None]


def test_set_up_metadata_overwrite_rebuilds_every_output(tmp_path: Path):
    raw = _stage_omop(tmp_path / "raw")
    out = tmp_path / "pre_MEDS"
    _set_up(raw, out, do_overwrite=False)
    _plant_sentinels(out)

    concept_df, patient_df = _set_up(raw, out, do_overwrite=True)

    assert concept_df.collect().height == 3885
    assert patient_df.collect()[SUBJECT_ID].n_unique() == _persons_with_visits()
    assert pl.read_parquet(out / "concept_relationship.parquet").height == 3885
    assert pl.read_parquet(out / "codes.parquet").height > 3


def test_set_up_metadata_without_death_table_has_no_deaths(tmp_path: Path):
    raw = _stage_omop(
        tmp_path / "raw", tables=("concept", "person", "visit_occurrence")
    )

    _, patient_df = _set_up(raw, tmp_path / "pre_MEDS", do_overwrite=False)
    patients = patient_df.collect()

    assert patients.height == _persons_with_visits()
    assert patients["date_of_death"].null_count() == patients.height
    assert patients["table_name"].unique().to_list() == ["person_death"]


@pytest.mark.parametrize("prefer_source", [False, True])
def test_set_up_metadata_gender_follows_prefer_source(
    tmp_path: Path, prefer_source: bool
):
    # The demo fills gender_concept_id and leaves gender_source_concept_id 0. With a source concept of 8532
    # (FEMALE) for every person, prefer_source decides which column the gender comes from.
    raw = _stage_omop(tmp_path / "raw")
    persons = pl.read_csv(raw / "person.csv", infer_schema=False)
    persons.with_columns(gender_source_concept_id=pl.lit("8532")).write_csv(
        raw / "person.csv"
    )

    _, patient_df = _set_up(
        raw, tmp_path / "pre_MEDS", do_overwrite=False, prefer_source=prefer_source
    )
    genders = patient_df.collect()["gender"]

    if prefer_source:
        assert genders.to_list() == ["Female"] * genders.len()
    else:
        assert set(genders) == {"Male", "Female"}


@pytest.mark.parametrize(
    ("tables", "message"),
    [((), "No concept table"), (("concept",), "No person table")],
    ids=["concept", "person"],
)
def test_set_up_metadata_requires_core_tables(tmp_path: Path, tables, message):
    raw = _stage_omop(tmp_path / "raw", tables=tables)

    with pytest.raises(FileNotFoundError, match=message):
        _set_up(raw, tmp_path / "pre_MEDS", do_overwrite=False)


def test_set_up_metadata_without_concept_relationship_gives_codes_no_parents(
    tmp_path: Path,
):
    # Some exports ship only the concepts they use, without the vocabulary's relationships.
    raw = _stage_omop(tmp_path / "raw")
    (raw / "concept_relationship.csv").unlink()
    out = tmp_path / "pre_MEDS"

    warnings = []
    sink = logger.add(warnings.append, level="WARNING")
    try:
        _set_up(raw, out, do_overwrite=False)
    finally:
        logger.remove(sink)

    assert any("No concept_relationship table found" in w for w in warnings)
    assert pl.read_parquet(out / "concept_relationship.parquet").height == 0
    codes = pl.read_parquet(out / "codes.parquet")
    assert codes.height == pl.read_csv(raw / "concept.csv").height
    assert codes["parent_codes"].null_count() == codes.height


# --- NLP features -----------------------------------------------------------------------------------------


def test_calculate_nlp_features_defaults_to_every_feature():
    features = calculate_nlp_features("Pain improved. BP 120/80!")

    assert list(features) == [f"feature_{f}" for f in ALL_NLP_FEATURES]
    assert features["feature_word_count"] == 4
    assert features["feature_sentence_count"] == 2
    assert features["feature_digit_count"] == 5
    assert features["feature_uppercase_count"] == 3


def test_extract_nlp_features_defaults_use_table_name_prefix_and_all_features():
    notes = pl.LazyFrame({SUBJECT_ID: [1, 2], "note_text": ["Short note.", ""]})

    out = extract_nlp_features("note", "note_text")(notes, PERSONS).collect()

    assert out.columns == [f"note_feature_{f}" for f in ALL_NLP_FEATURES] + [SUBJECT_ID]
    assert out.sort(SUBJECT_ID)["note_feature_word_count"].to_list() == [2, 0]


def test_extract_nlp_features_without_text_column_keeps_output_columns_only():
    df = pl.LazyFrame({SUBJECT_ID: [1, 2, 3], "value": [1, 2, 3], "other": [4, 5, 6]})

    fn = extract_nlp_features(
        "observation", "note_text", features=["word_count"], output_data_cols=["value"]
    )
    out = fn(df, PERSONS).collect().sort(SUBJECT_ID)

    assert out.columns == ["value", SUBJECT_ID]
    assert out.rows() == [(1, 1), (2, 2)]


# --- utils.finish_codes_metadata --------------------------------------------------------------------------


def test_finish_codes_metadata_without_pre_meds_codes_writes_nothing(
    tmp_path: Path, caplog
):
    cohort, pre_meds = tmp_path / "MEDS_cohort", tmp_path / "pre_MEDS"
    pre_meds.mkdir()

    with caplog.at_level(logging.WARNING, logger="OMOP_MEDS.utils"):
        finish_codes_metadata(cohort, pre_meds)

    assert not (cohort / "metadata" / "codes.parquet").exists()
    assert any("codes.parquet not found" in r.message for r in caplog.records)
