"""An OMOP export without a `visit_occurrence` table converts without visits, unless `join_on_visit` needs them."""

import shutil
from pathlib import Path

import polars as pl
import pytest
from omop_run import run_omop
from test_omop_versions import _stage_demo_as

from OMOP_MEDS.pre_meds import main as pre_meds_main
from OMOP_MEDS.pre_meds_utils import SPECIALTY_COLUMNS
from OMOP_MEDS.stages import pre_meds_config

VERSION = "5.4"


def _stage_without_visits(raw: Path) -> Path:
    _stage_demo_as(VERSION, raw)
    (raw / "visit_occurrence.csv").unlink()
    return raw


def _events(out: Path) -> pl.DataFrame:
    return pl.concat(
        pl.read_parquet(fp) for fp in sorted((out / "data").rglob("*.parquet"))
    )


@pytest.fixture(scope="module")
def runs(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("missing_visit_occurrence")
    _stage_demo_as(VERSION, tmp / "with")
    shutil.copytree(tmp / "with", tmp / "without")
    (tmp / "without" / "visit_occurrence.csv").unlink()
    # Without the billing leak guard: with visits, it moves billed rows to their visit's end, which a run without
    # visits cannot (tests/test_record_type_leak_guard.py).
    for run in ("with", "without"):
        run_omop(
            tmp / f"out_{run}",
            tmp / run,
            "skip_stages=[sumeds_enrich]",
            "overrides=['++stage_cfg.billing_leak_guard=false']",
        )
    persons = pl.read_csv(tmp / "with" / "person.csv")
    return persons, _events(tmp / "out_with"), _events(tmp / "out_without")


def test_converts_without_visit_events(runs):
    _, with_visits, without = runs
    assert with_visits.filter(pl.col("table_name") == "visit_occurrence").height > 0
    assert "visit_occurrence" not in set(without["table_name"])
    assert not without["code"].str.starts_with("Visit//").any()


def test_every_other_event_is_unchanged(runs):
    persons, with_visits, without = runs
    births = without.filter(pl.col("code") == "MEDS_BIRTH")
    assert set(births["subject_id"]) == set(persons["person_id"])
    assert births.height == persons.height
    assert without.filter(pl.col("table_name") == "observation").height > 0
    expected = with_visits.filter(pl.col("table_name") != "visit_occurrence")
    assert without.sort(pl.all()).equals(expected.sort(pl.all()))


def test_pre_meds_writes_visit_occurrence_without_rows(tmp_path: Path, monkeypatch):
    raw = _stage_without_visits(tmp_path / "raw")
    monkeypatch.setenv("OMOP_VERSION", VERSION)
    pre = tmp_path / "pre_MEDS"
    pre_meds_main(pre_meds_config(raw, pre, required_tables=["visit_occurrence"]))

    visits = pl.read_parquet(pre / "visit_occurrence.parquet")
    assert visits.height == 0
    assert {"care_site_name", "table_name", *SPECIALTY_COLUMNS} <= set(visits.columns)
    persons = pl.read_parquet(pre / "person_birth_death.parquet")
    assert persons.height == pl.read_csv(raw / "person.csv").height


def test_join_on_visit_without_visit_occurrence_names_table_and_option(
    tmp_path: Path, monkeypatch
):
    raw = _stage_without_visits(tmp_path / "raw")
    monkeypatch.setenv("OMOP_VERSION", VERSION)
    with pytest.raises(FileNotFoundError, match="visit_occurrence.*join_on_visit"):
        pre_meds_main(pre_meds_config(raw, tmp_path / "pre_MEDS", join_on_visit=True))
