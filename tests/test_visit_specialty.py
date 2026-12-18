"""A visit's provider specialty: a `VISIT_SPECIALTY//...` event and a `visit_specialty` column at its start."""

import json
import logging
from pathlib import Path

import polars as pl
from omegaconf import OmegaConf
from OMOP_MEDS.omop_versions import load_pre_meds_tables
from OMOP_MEDS.postcheck import read_events
from OMOP_MEDS.pre_meds import main as pre_meds_main
from OMOP_MEDS.stages import pre_meds_config
import pytest
from helpers import CDM, stage_visit_details, write_export
from omop_run import run_omop

INTERNAL_MEDICINE = "Medicare Specialty//11"
#: provider_id: (specialty_concept_id, specialty_source_value). Provider 1 is listed twice, as some exports do;
#: provider 2 has only free text, provider 3 nothing, provider 4 concept 0 and no text.
PROVIDERS = [
    ("1", "38004456", "IM"),
    ("1", "38004456", "IM"),
    ("2", "0", " Cardiology "),
    ("3", None, None),
    ("4", "0", None),
]
#: The provider of the first visits and of their segments, in order; later visits have none.
VISIT_PROVIDERS = ["1", "1", "2", "3", "4"]


def _stage_with_providers(raw: Path) -> tuple[pl.DataFrame, pl.DataFrame]:
    segments = stage_visit_details("5.4", raw)
    concept = pl.read_csv(raw / "concept.csv", infer_schema=False)
    # Concept 0 too, as real concept tables have it: it must still be no specialty.
    specialty = pl.DataFrame(
        {
            "concept_id": ["38004456", "0"],
            "concept_name": ["Internal Medicine", "No matching concept"],
            "domain_id": ["Provider", "Metadata"],
            "vocabulary_id": ["Medicare Specialty", "None"],
            "concept_class_id": ["Physician Specialty", "Undefined"],
            "standard_concept": ["S", None],
            "concept_code": ["11", "No matching concept"],
        }
    )
    pl.concat([concept, specialty], how="diagonal").write_csv(raw / "concept.csv")
    write_export(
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
        # With another column of the visit start event, and one no event has (skipped with a warning).
        "overrides=['++stage_cfg.visit_specialty_on_all_events=true',"
        "'++stage_cfg.visit_columns_on_all_events=[preceding_visit_occurrence_id,dept_specialty]']",
    )
    events = {run: read_events(tmp / run) for run in ("on", "off", "all")}
    dataset = json.loads((tmp / "all/metadata/dataset.json").read_text())
    return visits, events, pl.read_parquet(tmp / "on/metadata/codes.parquet"), dataset


def test_visits_and_segments_get_their_providers_specialty(runs):
    visits, events, *_ = runs
    on = events["on"]
    # Concept 0 is in the concept table, and still no specialty.
    assert not on["code"].str.contains("No matching concept").any()
    counts = dict(
        on.filter(pl.col("code").str.contains("SPECIALTY//"))
        .group_by("code")
        .len()
        .iter_rows()
    )
    # Two visits and two segments of provider 1 (listed twice, counted once), one each of provider 2's free text;
    # providers 3 and 4 and visits without a provider have none, so no `None//No matching concept` for concept 0.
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
    _, events, *_ = runs
    on, off = events["on"], events["off"]
    assert not off["code"].str.contains("SPECIALTY//").any()
    # The option's column is left out of the data, not written empty.
    assert "visit_specialty" not in off.columns
    without = on.filter(~pl.col("code").str.contains("SPECIALTY//")).drop(
        "visit_specialty"
    )
    assert without.sort(pl.all()).equals(off.sort(pl.all()))


def test_specialty_codes_are_described(runs):
    _, _, codes, _ = runs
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
    visits, events, _, dataset = runs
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
    # The listed column too: every event of a visit has its start event's preceding visit.
    preceding = visits.select(
        pl.col("visit_occurrence_id", "preceding_visit_occurrence_id").cast(pl.Int64)
    )
    linked = every.join(preceding, on="visit_occurrence_id", suffix="_expected")
    assert linked["preceding_visit_occurrence_id"].is_not_null().sum() > (
        on["preceding_visit_occurrence_id"].is_not_null().sum()
    )
    assert (
        linked["preceding_visit_occurrence_id"]
        .eq_missing(linked["preceding_visit_occurrence_id_expected"])
        .all()
    )
    assert dataset["omop_meds"]["visit_columns_on_all_events"] == [
        "visit_specialty",
        "preceding_visit_occurrence_id",
    ]
    # Nothing else changes.
    filled = ["visit_specialty", "preceding_visit_occurrence_id"]
    assert every.drop(filled).sort(pl.all()).equals(on.drop(filled).sort(pl.all()))


def test_site_placeholders_give_no_specialty_care_site_or_listed_value(
    tmp_path: Path, caplog
):
    """A site's placeholder texts (trimmed, case-sensitive) and dummy-row ID 0 give no specialty, no care site
    name, no row in the care_site table written for a spec join, and no value of a `placeholder_cols` column."""
    raw = tmp_path / "raw"
    visits, _ = _stage_with_providers(raw)
    providers = pl.read_csv(raw / "provider.csv", infer_schema=False)
    # A dummy provider 0 with a real-looking specialty, two placeholder texts, and one of another case (kept).
    extra = {
        "0": "Internal medicine",
        "5": " *Unspecified ",
        "6": "UNKNOWN",
        "7": "unknown",
    }
    pl.concat(
        [
            providers,
            pl.DataFrame(
                {
                    "provider_id": list(extra),
                    "specialty_concept_id": "0",
                    "specialty_source_value": list(extra.values()),
                }
            ),
        ],
        how="diagonal",
    ).write_csv(raw / "provider.csv")
    care_sites = pl.read_csv(raw / "care_site.csv", infer_schema=False)
    pl.concat(
        [
            care_sites,
            pl.DataFrame(
                {"care_site_id": ["0", "3"], "care_site_name": ["Main", "*Unspecified"]}
            ),
        ],
        how="diagonal",
    ).write_csv(raw / "care_site.csv")
    n = visits.height
    visits = visits.sort("visit_occurrence_id").with_columns(
        provider_id=pl.Series(VISIT_PROVIDERS + list(extra) + [None] * (n - 9)),
        care_site_id=pl.Series(["0", "3", "1"] + [None] * (n - 3)),
        xtn_hospital_service=pl.Series(
            ["No matching concept", "Surgery"] + [None] * (n - 2)
        ),
    )
    visits.write_csv(raw / "visit_occurrence.csv")
    block = load_pre_meds_tables("5.4").visit_occurrence
    OmegaConf.save(
        {
            "placeholder_values": ["*Unspecified", "UNKNOWN", "No matching concept"],
            "placeholder_ids": [0],
            "visit_occurrence": {
                **OmegaConf.to_container(block),
                "placeholder_cols": ["xtn_hospital_service"],
            },
        },
        tmp_path / "site.yaml",
    )

    with caplog.at_level(logging.INFO, logger="OMOP_MEDS.pre_meds"):
        pre_meds_main(
            pre_meds_config(
                raw,
                tmp_path / "pre_MEDS",
                omop_version="5.4",
                pre_meds_config=str(tmp_path / "site.yaml"),
                required_tables={"care_site": ["care_site_id", "care_site_name"]},
                join_keys={"care_site": [["care_site_id"]]},
            )
        )

    columns = ["visit_specialty", "care_site_name", "xtn_hospital_service"]
    got = (
        visits.head(9)
        .select(pl.col("visit_occurrence_id").cast(pl.Int64))
        .join(
            pl.read_parquet(tmp_path / "pre_MEDS" / "visit_occurrence.parquet"),
            on="visit_occurrence_id",
            maintain_order="left",
        )
        .select(columns)
    )
    assert got.rows() == [
        (INTERNAL_MEDICINE, None, None),
        (INTERNAL_MEDICINE, None, "Surgery"),
        ("specialty_source_value//Cardiology", "Medical ICU", None),
        *[(None, None, None)] * 5,
        ("specialty_source_value//unknown", None, None),
    ]
    care_site = pl.read_parquet(tmp_path / "pre_MEDS" / "care_site.parquet")
    assert care_site.sort("care_site_id").rows() == [
        (1, "Medical ICU"),
        (2, "Cardiology ward"),
        (3, None),
    ]
    for logged in (
        "provider: 1 rows have a placeholder provider_id",
        "provider: 2 values of specialty_source_value are placeholders",
        "care_site: 1 rows have a placeholder care_site_id",
        "visit_occurrence: 1 values of xtn_hospital_service are placeholders",
    ):
        assert logged in caplog.text
