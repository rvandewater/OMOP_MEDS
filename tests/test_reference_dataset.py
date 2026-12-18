"""`reference_dataset`: a build of a few persons of an input, against the build of the whole input, takes its
`midnight_is_unknown_time: auto` decisions and its kept source values, so their events are those of the whole
build. All data is the demo's, with synthetic procedures and date-only observations.
"""

import json
from pathlib import Path

import polars as pl
from omop_run import run_omop
from test_source_value_fallback import CODED
from test_source_value_fallback import _stage as stage_with_procedures

from OMOP_MEDS.postcheck import read_events

#: A type concept for the date-only half of the observations, which `auto` judges on its own in the whole input.
DATE_ONLY_TYPE = "32865"


def _stage(raw: Path) -> None:
    stage_with_procedures("5.4", raw)
    observations = pl.read_csv(raw / "observation.csv", infer_schema=False)
    date_only = pl.int_range(pl.len()) % 2 == 0
    observations.with_columns(
        observation_type_concept_id=pl.when(date_only)
        .then(pl.lit(DATE_ONLY_TYPE))
        .otherwise("observation_type_concept_id"),
        observation_datetime=pl.when(date_only)
        .then(pl.col("observation_date") + " 00:00:00")
        .otherwise("observation_datetime"),
    ).write_csv(raw / "observation.csv")


def _subset(raw: Path, subset: Path) -> list[int]:
    """Copy `raw` to `subset` with only the three persons (the fewest MEDS-Extract splits into train, tuning and
    held-out) with the most procedures coded by a kept source value: a row or two each."""
    procedures = pl.read_csv(raw / "procedure_occurrence.csv", infer_schema=False)
    persons = (
        procedures.filter(
            (pl.col("procedure_concept_id") == "0")
            & (pl.col("procedure_source_concept_id") == "0")
            & pl.col("procedure_source_value").is_in(["LOCAL 1", "A/B", " A//B/ "])
        )
        .group_by("person_id")
        .len()
        .sort("len", "person_id", descending=[True, False])["person_id"][:3]
    )
    subset.mkdir()
    for fp in raw.glob("*.csv"):
        df = pl.read_csv(fp, infer_schema=False)
        if "person_id" in df.columns:
            df = df.filter(pl.col("person_id").is_in(persons.implode()))
        df.write_csv(subset / fp.name)
    return persons.cast(pl.Int64).to_list()


def test_a_subset_built_against_a_reference_has_the_reference_events(tmp_path):
    _stage(tmp_path / "raw")
    persons = _subset(tmp_path / "raw", tmp_path / "subset")
    env = {"OMOP_VERSION": "5.4"}
    run_omop(
        tmp_path / "a",
        tmp_path / "raw",
        "skip_stages=[sumeds_enrich]",
        "overrides=['++stage_cfg.midnight_is_unknown_time=auto','++stage_cfg.source_value_fallback=true']",
        env=env,
    )
    reference = tmp_path / "a" / "metadata" / "dataset.json"
    # Every other option at its default: they come from the reference. Strict: the same vocabulary and configs.
    run_omop(
        tmp_path / "b",
        tmp_path / "subset",
        "skip_stages=[sumeds_enrich]",
        f"overrides=['++stage_cfg.reference_dataset={reference}','++stage_cfg.reference_strict=true']",
        env=env,
    )

    a = json.loads(reference.read_text())["omop_meds"]
    b = json.loads((tmp_path / "b/metadata/dataset.json").read_text())["omop_meds"]
    assert b["midnight_is_unknown_time"] == "auto" and b["source_value_fallback"]
    # The date-only type concept was judged on its own rows, which the subset has too few of to be.
    assert {"type_concept_id": int(DATE_ONLY_TYPE), "unknown": True}.items() <= next(
        d.items()
        for d in a["midnight_decisions"]
        if d["type_concept_id"] == int(DATE_ONLY_TYPE)
    )
    assert b["midnight_decisions"] == a["midnight_decisions"]
    assert (
        b["reference"]["dataset_version"]
        == json.loads(reference.read_text())["dataset_version"]
    )
    assert "reference_dataset" not in b

    def source_values(build: str) -> pl.DataFrame:
        return pl.read_parquet(tmp_path / build / "metadata" / a["source_values_file"])

    assert source_values("a")["source_value"].to_list() == ["A/B", "LOCAL 1"]
    assert source_values("b").equals(source_values("a"))

    columns = read_events(tmp_path / "a").columns
    events_a = read_events(tmp_path / "a").filter(pl.col("subject_id").is_in(persons))
    events_b = read_events(tmp_path / "b").select(columns)
    # Fewer than source_value_min_count rows of the subset have each value: only the reference's list codes them.
    assert set(events_b["code"]) & set(CODED)
    assert events_b.sort(columns, nulls_last=True).equals(
        events_a.sort(columns, nulls_last=True)
    )
