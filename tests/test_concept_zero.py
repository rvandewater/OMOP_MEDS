"""Concept 0 is "No matching concept", and a real OMOP concept table has a row for it (vocabulary `None`, code
`No matching concept`). Every lookup of a concept ID must treat it as no concept, not code it
`None//No matching concept`; the synthetic concept tables below have that row, as the demo's has not.
"""

import polars as pl

from OMOP_MEDS.pre_meds_utils import (
    add_record_type,
    join_concept,
    provider_specialty_lookup,
)

CONCEPT = pl.LazyFrame(
    {
        "concept_id": [0, 38004456, 2000000001, 32817],
        "concept_name": [
            "No matching concept",
            "Internal Medicine",
            "Local test",
            "EHR",
        ],
        "vocabulary_id": ["None", "Medicare Specialty", "SITE", "Type Concept"],
        "concept_code": ["No matching concept", "11", "T1", "OMOP4976890"],
    },
    schema_overrides={"concept_id": pl.Int64},
)


def test_provider_specialty_concept_zero_is_no_specialty():
    provider = pl.LazyFrame(
        {
            "provider_id": [1, 2, 3, 4, 5],
            # Concept 0 with and without free text, a real specialty, and a duplicated provider whose concept-0 row
            # must not win over its real specialty as the "lowest" concept.
            "specialty_concept_id": [0, 0, 38004456, 0, 38004456],
            "specialty_source_value": [" Cardiology ", None, "IM", "  ", None],
        }
    )
    provider = pl.concat(
        [
            provider,
            pl.LazyFrame(
                {
                    "provider_id": [5],
                    "specialty_concept_id": [0],
                    "specialty_source_value": ["x"],
                }
            ),
        ]
    )

    out = provider_specialty_lookup(provider, CONCEPT).sort("provider_id").collect()

    assert out.rows() == [
        (1, "specialty_source_value//Cardiology", None),
        (2, None, None),
        (3, "Medicare Specialty//11", 38004456),
        (4, None, None),
        (5, "Medicare Specialty//11", 38004456),
    ]
    assert out.schema["visit_specialty_concept_id"] == pl.Int64


def test_event_concept_zero_is_unk_or_its_source_value():
    # The row's own concepts (`reference_cols`): concept 0 is no concept, so the row is `UNK`, or its source value
    # with source_value_fallback; a site concept is still coded.
    df = pl.LazyFrame(
        {
            "person_id": [1, 2, 3, 4],
            "observation_concept_id": [0, 0, 0, 2000000001],
            "observation_source_concept_id": [0, 0, None, 0],
            "observation_source_value": ["abc", None, "def", "ghi"],
        }
    )
    persons = pl.LazyFrame({"person_id": [1, 2, 3, 4]}, schema={"person_id": pl.Int64})
    block = {
        "reference_cols": ["observation_concept_id", "observation_source_concept_id"],
        "output_data_cols": ["observation_source_value"],
        "source_value_cols": ["observation_source_value"],
    }
    columns = [
        "preferred_vocabulary_name",
        "preferred_concept_name",
        "preferred_concept_id",
    ]

    plain = join_concept("observation", **block)(df, CONCEPT, persons)
    assert plain.collect().sort("person_id").select(columns).rows() == [
        ("OMOP_observation", None, None),
        ("OMOP_observation", None, None),
        ("OMOP_observation", None, None),
        ("SITE", "T1", 2000000001),
    ]

    fallback = join_concept("observation", **block, source_value_fallback=True)(
        df, CONCEPT, persons
    )
    assert fallback.collect().sort("person_id").select(columns).rows() == [
        ("OMOP_observation_SOURCE", "abc", None),
        ("OMOP_observation", None, None),
        ("OMOP_observation_SOURCE", "def", None),
        ("SITE", "T1", 2000000001),
    ]


def test_record_type_concept_zero_is_none():
    df = pl.LazyFrame({"i": [1, 2], "observation_type_concept_id": [32817, 0]})
    out = add_record_type(df, CONCEPT).sort("i").collect()
    assert out["record_type"].to_list() == ["Type Concept//OMOP4976890", None]
