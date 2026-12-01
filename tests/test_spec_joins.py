"""A site spec joins columns of tables pre-MEDS does not convert (provider, care_site) onto its events."""

import json
import shutil
from datetime import date
from pathlib import Path

import polars as pl
import pytest
from omegaconf import OmegaConf
from omop_run import run_omop
from test_omop_versions import CDM
from test_visit_detail import _stage, _write_export

from OMOP_MEDS import EVENT_CFG

XTN = "XTN_DEPT_SPECIALTY"
#: care_site_id: (care_site_name, the site's extension column). Care site 1 is listed twice.
CARE_SITES = [
    ("1", "Ward A", "Cardiology"),
    ("1", "Ward A", "Cardiology"),
    ("2", "Ward B", None),
]
PROVIDERS = {"10": "Internal Medicine", "11": "Surgery"}
#: The (care_site_id, provider_id) of the first visits; later visits have neither.
VISITS = [("1", "10"), ("2", "11"), ("1", None)]


@pytest.fixture(scope="module")
def runs(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("spec_joins")
    raw = tmp / "raw"
    _stage("5.4", raw)
    care_site = pl.DataFrame(
        dict(zip(["care_site_id", "care_site_name", XTN], map(list, zip(*CARE_SITES))))
    )
    _write_export(care_site, [*CDM["5.4"]["care_site"], XTN], raw / "care_site.csv")
    provider = {
        "provider_id": list(PROVIDERS),
        "specialty_source_value": list(PROVIDERS.values()),
    }
    _write_export(pl.DataFrame(provider), CDM["5.4"]["provider"], raw / "provider.csv")
    visits = pl.read_csv(raw / "visit_occurrence.csv", infer_schema=False).sort(
        pl.col("visit_occurrence_id").cast(pl.Int64)
    )
    padding = [None] * (visits.height - len(VISITS))
    care_site_id, provider_id = (pl.Series(list(c) + padding) for c in zip(*VISITS))
    visits.with_columns(care_site_id=care_site_id, provider_id=provider_id).write_csv(
        raw / "visit_occurrence.csv"
    )

    spec = OmegaConf.load(str(EVENT_CFG))
    spec.etl.dataset_name = "SITE"
    spec.visit_occurrence._table = {
        "joins": {
            "provider": {"key": "provider_id", "cols": ["specialty_source_value"]},
            "care_site": {"key": "care_site_id", "cols": [XTN.lower()]},
        }
    }
    spec.visit_occurrence.visit.site_provider_specialty = "$specialty_source_value"
    spec.visit_occurrence.visit.dept_specialty = f"${XTN.lower()}"
    OmegaConf.save(spec, tmp / "site.yaml")

    args = ("skip_stages=[sumeds_enrich]", "overrides=['cleanup_intermediates=false']")
    run_omop(tmp / "default", raw, *args)
    run_omop(tmp / "site", raw, *args, spec=str(tmp / "site.yaml"))
    events = {
        run: pl.concat(
            pl.read_parquet(fp)
            for fp in sorted((tmp / run / "data").rglob("*.parquet"))
        )
        for run in ("default", "site")
    }
    logs = "".join(fp.read_text() for fp in (tmp / "site").rglob("*.log"))
    return events, logs, tmp


def test_visit_starts_carry_the_joined_extension_columns(runs):
    events, *_ = runs
    site = events["site"]
    is_start = (pl.col("table_name") == "visit_occurrence") & pl.col(
        "code"
    ).str.ends_with("//start")
    starts = site.filter(is_start).sort("visit_occurrence_id")
    assert starts["site_provider_specialty"].head(3).to_list() == [
        "Internal Medicine",
        "Surgery",
        None,
    ]
    assert starts["dept_specialty"].head(3).to_list() == [
        "Cardiology",
        None,
        "Cardiology",
    ]
    assert starts["site_provider_specialty"].null_count() == starts.height - 2
    assert starts["dept_specialty"].null_count() == starts.height - 2
    others = site.filter(~is_start)
    assert others["site_provider_specialty"].is_null().all()
    assert others["dept_specialty"].is_null().all()


def test_the_joins_change_no_events_and_warn_of_the_repeated_care_site(runs):
    events, logs, _ = runs
    default, site = events["default"], events["site"]
    assert site.height == default.height
    same = site.select(default.columns)
    assert same.sort(pl.all(), nulls_last=True).equals(
        default.sort(pl.all(), nulls_last=True)
    )
    assert (
        "The join key ['care_site_id'] of care_site is not unique (1 repeated rows)"
        in logs
    )
    assert "of provider is not unique" not in logs


def _tables(run: Path) -> dict[str, list[str]]:
    settings = json.loads((run / "metadata" / "dataset.json").read_text())["omop_meds"]
    return {k: v for k, v in settings.items() if k.startswith("tables_")}


def test_dataset_json_lists_the_tables_the_spec_reads(runs, tmp_path):
    """A spec without notes converts no `note`; a CSV site table it joins is passed through, as text to cast."""
    *_, tmp = runs
    raw = shutil.copytree(tmp / "raw", tmp_path / "raw")
    visits = pl.read_csv(raw / "visit_occurrence.csv", infer_schema=False)
    site_visit = {"admit_date": pl.lit("2150-01-02"), "n_beds": pl.lit("12")}
    visits.select("visit_occurrence_id", **site_visit).head(1).write_csv(
        raw / "site_visit.csv"
    )
    spec = OmegaConf.load(str(EVENT_CFG))
    del spec.note
    spec.etl.dataset_name = "SITE"
    spec.etl.raw_source_id_columns = ["visit_occurrence_id"]
    spec.visit_occurrence._table = {
        "joins": {
            "site_visit": {"key": "visit_occurrence_id", "cols": list(site_visit)}
        }
    }
    spec.visit_occurrence.visit.admit_date = '$admit_date::"%Y-%m-%d"'
    spec.visit_occurrence.visit.n_beds = "$n_beds::int"
    OmegaConf.save(spec, tmp_path / "no_notes.yaml")
    out = tmp_path / "out"
    run_omop(
        out, raw, "skip_stages=[sumeds_enrich]", spec=str(tmp_path / "no_notes.yaml")
    )

    converted = ["death", "note", "observation", "person", "specimen", "visit_detail"]
    default = {
        "tables_converted": [*converted, "visit_occurrence"],
        "tables_present_not_converted": ["care_site", "provider"],
    }
    assert _tables(tmp / "default") == default
    assert _tables(tmp / "site") == {
        "tables_converted": default["tables_converted"],
        "tables_passed_through": ["care_site", "provider"],
    }
    assert _tables(out) == {
        "tables_converted": [t for t in default["tables_converted"] if t != "note"],
        "tables_present_not_converted": ["care_site", "note", "provider"],
        "tables_passed_through": ["site_visit"],
    }
    events = pl.concat(
        pl.read_parquet(fp) for fp in sorted((out / "data").rglob("*.parquet"))
    )
    joined = events.drop_nulls("n_beds").select("admit_date", "n_beds")
    assert joined.schema == {"admit_date": pl.Date, "n_beds": pl.Int32}
    assert joined.rows() == [(date(2150, 1, 2), 12)]
