"""A visit's provider specialty: a `VISIT_SPECIALTY//...` event and a `visit_specialty` column at its start."""

from pathlib import Path

import polars as pl
import pytest
from omop_run import run_omop
from test_omop_versions import CDM
from test_visit_detail import _stage, _write_export

INTERNAL_MEDICINE = "Medicare Specialty//11"
#: provider_id: (specialty_concept_id, specialty_source_value). Provider 1 is listed twice, as some exports do;
#: provider 2 has only free text, provider 3 nothing.
PROVIDERS = [
    ("1", "38004456", "IM"),
    ("1", "38004456", "IM"),
    ("2", "0", " Cardiology "),
    ("3", None, None),
]
#: The provider of the first visits and of their segments, in order; later visits have none.
VISIT_PROVIDERS = ["1", "1", "2", "3"]


def _stage_with_providers(raw: Path) -> tuple[pl.DataFrame, pl.DataFrame]:
    segments = _stage("5.4", raw)
    concept = pl.read_csv(raw / "concept.csv", infer_schema=False)
    specialty = pl.DataFrame(
        {
            "concept_id": ["38004456"],
            "concept_name": ["Internal Medicine"],
            "domain_id": ["Provider"],
            "vocabulary_id": ["Medicare Specialty"],
            "concept_class_id": ["Physician Specialty"],
            "standard_concept": ["S"],
            "concept_code": ["11"],
        }
    )
    pl.concat([concept, specialty], how="diagonal").write_csv(raw / "concept.csv")
    _write_export(
        pl.DataFrame(
            dict(
                zip(
                    ["provider_id", "specialty_concept_id", "specialty_source_value"],
                    map(list, zip(*PROVIDERS)),
                )
            )
        ),
        CDM["5.4"]["provider"],
        raw / "provider.csv",
    )
    provider = pl.Series(VISIT_PROVIDERS + [None] * 10_000)
    for table in ("visit_occurrence", "visit_detail"):
        df = pl.read_csv(raw / f"{table}.csv", infer_schema=False).sort(f"{table}_id")
        df.with_columns(provider_id=provider[: df.height]).write_csv(
            raw / f"{table}.csv"
        )
    visits = pl.read_csv(raw / "visit_occurrence.csv", infer_schema=False)
    return visits, segments


@pytest.fixture(scope="module")
def runs(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("visit_specialty")
    visits, _ = _stage_with_providers(tmp / "raw")
    run_omop(tmp / "on", tmp / "raw", "skip_stages=[sumeds_enrich]")
    run_omop(
        tmp / "off",
        tmp / "raw",
        "skip_stages=[sumeds_enrich]",
        "overrides=['++stage_cfg.visit_specialty=false']",
    )
    run_omop(
        tmp / "all",
        tmp / "raw",
        "skip_stages=[sumeds_enrich]",
        "overrides=['++stage_cfg.visit_specialty_on_all_events=true']",
    )
    events = {
        run: pl.concat(
            pl.read_parquet(fp)
            for fp in sorted((tmp / run / "data").rglob("*.parquet"))
        )
        for run in ("on", "off", "all")
    }
    return visits, events, pl.read_parquet(tmp / "on/metadata/codes.parquet")


def test_visits_and_segments_get_their_providers_specialty(runs):
    visits, events, _ = runs
    on = events["on"]
    counts = dict(
        on.filter(pl.col("code").str.contains("SPECIALTY//"))
        .group_by("code")
        .len()
        .iter_rows()
    )
    # Two visits and two segments of provider 1 (listed twice, counted once), one each of provider 2's free text;
    # provider 3 and visits without a provider have none.
    assert counts == {
        f"VISIT_SPECIALTY//{INTERNAL_MEDICINE}": 2,
        f"VISIT_DETAIL_SPECIALTY//{INTERNAL_MEDICINE}": 2,
        "VISIT_SPECIALTY//specialty_source_value//Cardiology": 1,
        "VISIT_DETAIL_SPECIALTY//specialty_source_value//Cardiology": 1,
    }
    # The same visits, each once, and the specialty also on their start event; at its time.
    starts = on.filter(pl.col("visit_specialty").is_not_null())
    assert starts["code"].str.ends_with("//start").all()
    assert dict(starts.group_by("table_name").len().iter_rows()) == {
        "visit_occurrence": 3,
        "visit_detail": 3,
    }
    specialty_events = on.filter(pl.col("code").str.starts_with("VISIT_SPECIALTY//"))
    joined = specialty_events.join(
        starts.filter(pl.col("table_name") == "visit_occurrence"),
        on=["visit_occurrence_id", "time"],
    )
    assert joined.height == specialty_events.height


def test_off_adds_no_specialty_and_changes_nothing_else(runs):
    _, events, _ = runs
    on, off = events["on"], events["off"]
    assert not off["code"].str.contains("SPECIALTY//").any()
    assert off["visit_specialty"].is_null().all()
    without = on.filter(~pl.col("code").str.contains("SPECIALTY//")).drop(
        "visit_specialty"
    )
    assert without.sort(pl.all()).equals(off.drop("visit_specialty").sort(pl.all()))


def test_specialty_codes_are_described(runs):
    _, _, codes = runs
    described = dict(
        codes.filter(pl.col("code").str.contains("SPECIALTY//"))
        .select("code", "description")
        .iter_rows()
    )
    assert described[f"VISIT_SPECIALTY//{INTERNAL_MEDICINE}"] == "Internal Medicine"
    assert (
        described[f"VISIT_DETAIL_SPECIALTY//{INTERNAL_MEDICINE}"] == "Internal Medicine"
    )
    assert described["VISIT_SPECIALTY//specialty_source_value//Cardiology"] is None


def test_on_all_events_every_event_of_a_visit_gets_its_specialty(runs):
    visits, events, _ = runs
    on, every = events["on"], events["all"]
    specialty_of = {"1": INTERNAL_MEDICINE, "2": "specialty_source_value//Cardiology"}
    expected = visits.select(
        pl.col("visit_occurrence_id").cast(pl.Int64),
        pl.col("provider_id")
        .replace_strict(specialty_of, default=None, return_dtype=pl.String)
        .alias("expected"),
    )
    linked = every.join(expected, on="visit_occurrence_id")
    assert (
        linked.filter(pl.col("expected").is_not_null()).height
        > on["visit_specialty"].is_not_null().sum()
    )
    assert linked["visit_specialty"].eq_missing(linked["expected"]).all(), (
        "every event of a visit has the visit's specialty, and none where the visit has none"
    )
    assert (
        every.filter(pl.col("visit_occurrence_id").is_null())["visit_specialty"]
        .is_null()
        .all()
    )
    # Nothing else changes.
    assert (
        every.drop("visit_specialty")
        .sort(pl.all())
        .equals(on.drop("visit_specialty").sort(pl.all()))
    )
