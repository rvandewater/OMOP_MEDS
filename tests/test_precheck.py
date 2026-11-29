"""`omop-meds-precheck` (#63): a read-only, aggregate-only profile of an OMOP input and the machine."""

import json
import shutil
from datetime import date, datetime, timedelta
from pathlib import Path

import polars as pl
import pytest

from OMOP_MEDS.precheck import main, machine, precheck, recommend

DEMO = Path(__file__).parent / "demo_resources"
#: A value in the synthetic data that must never appear in a report.
SECRET = "SECRET_SITE_VALUE"


def _snapshot(d: Path) -> dict:
    return {
        str(p.relative_to(d)): (p.stat().st_size, p.stat().st_mtime_ns)
        for p in d.rglob("*")
    }


@pytest.fixture
def synthetic(tmp_path: Path) -> Path:
    """A 5.4 Parquet export with upper-case headers, an extension column, a 5.3-style visit_detail, a `2b_`
    prefixed concept table, and a date-only and a timed type concept in condition_occurrence."""
    d = tmp_path / "omop"
    d.mkdir()
    # Its tables fit 5.3 and 5.4 equally (visit_detail against visit_occurrence): cdm_source breaks the tie.
    pl.DataFrame({"cdm_source_name": ["x"], "cdm_version": ["v5.4.2"]}).write_parquet(
        d / "cdm_source.parquet"
    )
    pl.DataFrame(
        {"PERSON_ID": [1, 2], "YEAR_OF_BIRTH": [1980, 1990], "XTN_SITE": [SECRET] * 2}
    ).write_parquet(d / "person.parquet")
    pl.DataFrame(
        {"visit_occurrence_id": [1], "person_id": [1], "admitted_from_concept_id": [0]}
    ).write_parquet(d / "visit_occurrence.parquet")
    pl.DataFrame(
        {"visit_detail_id": [1], "person_id": [1], "admitting_source_concept_id": [0]}
    ).write_parquet(d / "visit_detail.parquet")
    pl.DataFrame(
        {
            "concept_id": [32817, 32879],
            "concept_name": ["EHR", "Registry"],
            "vocabulary_id": ["Type Concept"] * 2,
        }
    ).write_parquet(d / "2b_concept.parquet")
    n = 2000
    start = datetime(2020, 1, 1)
    # date-only: every row at midnight
    times = [start + timedelta(days=i) for i in range(n // 2)]
    # timed: every hour of the day alike, midnight too
    times += [start + timedelta(days=i, hours=i % 24) for i in range(n // 2)]
    (d / "condition_occurrence").mkdir()
    for part in range(2):
        rows = slice(part * n // 2, (part + 1) * n // 2)
        pl.DataFrame(
            {
                "condition_occurrence_id": list(range(n))[rows],
                "person_id": [1] * (n // 2),
                "condition_concept_id": (
                    [0] * (n // 2) if part == 0 else [201826] * (n // 2)
                ),
                "condition_source_concept_id": [44819500] * (n // 2),
                "condition_start_date": [date(2020, 1, 1)] * (n // 2),
                "condition_start_datetime": times[rows],
                "condition_type_concept_id": [32817 if part == 0 else 32879] * (n // 2),
            }
        ).write_parquet(d / "condition_occurrence" / f"part_{part}.parquet")
    return d


def test_precheck_synthetic(synthetic: Path, tmp_path: Path):
    before = _snapshot(synthetic)
    report = precheck(synthetic, tmp_path / "out")
    assert _snapshot(synthetic) == before

    version = report["omop_version"]
    assert (version["chosen"], version["cdm_source"]) == ("5.4", "v5.4.2")
    assert version["fitting_versions"]["visit_detail"] == ["5.3"]
    assert version["fitting_versions"]["visit_occurrence"] == ["5.4", "5.5"]
    assert any("visit_detail (fits ['5.3'])" in w for w in report["warnings"])
    assert report["prefixed_file_names"] is True

    tables = report["tables"]
    assert tables["person"]["upper_case_headers"] is True
    assert tables["person"]["non_cdm_columns"] == ["XTN_SITE"]
    assert tables["person"]["rows"] == 2
    assert tables["visit_detail"]["non_cdm_columns"] == ["admitting_source_concept_id"]
    condition = tables["condition_occurrence"]
    assert condition["format"] == "parquet shards" and condition["files"] == 2
    assert condition["rows"] == 2000
    assert condition["zero_or_null_concepts"] == {
        "condition_concept_id": 0.5,
        "condition_source_concept_id": 0.0,
    }
    assert report["populated"] == {
        "care_site": False,
        "visit_detail": True,
        "note": False,
        "provider": False,
    }

    by_type = {
        d["type_concept_id"]: d
        for d in report["midnight_decisions"]
        if d["table"] == "condition_occurrence"
    }
    assert (
        by_type[32817]["unknown"] is True
        and by_type[32817]["type_concept_name"] == "EHR"
    )
    assert by_type[32879]["unknown"] is False
    # A date-only and a timed source: `auto` keeps the timed source's midnights.
    midnights = report["midnights"]
    assert midnights["value"] == "auto"
    assert any("type 32817 (EHR)" in u for u in midnights["unknown"])
    assert any("type 32879 (Registry)" in k for k in midnights["kept"])
    assert (
        "++stage_cfg.midnight_is_unknown_time=auto"
        in report["recommended"]["overrides"]
    )
    assert any("concept_relationship" in w for w in report["warnings"])
    assert "++stage_cfg.omop_version=5.4" in report["recommended"]["overrides"]


def test_precheck_given_version_and_cli(synthetic: Path, tmp_path: Path, capsys):
    json_fp = tmp_path / "report.json"
    main(
        ["--input-dir", str(synthetic), "--omop-version", "5.3", "--json", str(json_fp)]
    )
    out = capsys.readouterr().out
    report = json.loads(json_fp.read_text())
    assert report["omop_version"]["chosen"] == "5.3"
    assert any(
        "visit_occurrence (fits ['5.4', '5.5'])" in w for w in report["warnings"]
    )
    assert "output_free_bytes" not in report["machine"]
    assert "POLARS_MAX_THREADS=" in out and "'++stage_cfg.omop_version=5.3'" in out
    # Aggregates only: no value of a data table, and no path, in the JSON report.
    assert SECRET not in out and SECRET not in json_fp.read_text()
    assert str(synthetic) not in json_fp.read_text()


def test_precheck_extension_columns(synthetic: Path, tmp_path: Path, capsys):
    """Counts and shares of extension columns, of converted and other tables, with 1 to 10 shown as "<11"."""
    # care_site, a CSV with upper-case headers: 15 null, 12 empty (quoted or blank), 3 "0", 30 values.
    values = [""] * 15 + ['""'] * 6 + ["  "] * 6 + ["0"] * 3 + [SECRET] * 30
    (synthetic / "care_site.csv").write_text(
        "CARE_SITE_ID,XTN_DEPT_SPECIALTY_SOURCE_CONCEPT_NAME\n"
        + "".join(f"{i},{v}\n" for i, v in enumerate(values))
    )
    # A converted table with a numeric extension column: 20 zeros, 5 nulls, 1..25.
    pl.DataFrame(
        {
            "visit_occurrence_id": range(50),
            "person_id": [1] * 50,
            "admitted_from_concept_id": [0] * 50,
            "xtn_unit_id": [0] * 20 + [None] * 5 + list(range(1, 26)),
        }
    ).write_parquet(synthetic / "visit_occurrence.parquet")
    # A table the ETL does not convert, with 12 distinct trace ids.
    pl.DataFrame({"location_id": range(12), "trace_id": range(100, 112)}).write_parquet(
        synthetic / "location.parquet"
    )
    json_fp = tmp_path / "report.json"
    main(["--input-dir", str(synthetic), "--json", str(json_fp)])
    out = capsys.readouterr().out
    tables = json.loads(json_fp.read_text())["tables"]

    assert tables["care_site"]["rows"] == 60
    assert tables["care_site"]["extension_columns"] == {
        "XTN_DEPT_SPECIALTY_SOURCE_CONCEPT_NAME": {
            "dtype": "String",
            "nulls": 15,
            "nulls_share": 0.25,
            "empty": 12,
            "empty_share": 0.2,
            "zero_strings": "<11",
            "zero_strings_share": None,
            "distinct_approx": "<11",
        }
    }
    assert tables["visit_occurrence"]["extension_columns"]["xtn_unit_id"] == {
        "dtype": "Int64",
        "nulls": "<11",
        "nulls_share": None,
        "zeros": 20,
        "zeros_share": 0.4,
        # HyperLogLog: approximate even for few values.
        "distinct_approx": pytest.approx(26, rel=0.15),
    }
    assert tables["location"]["extension_columns"]["trace_id"] == {
        "dtype": "Int64",
        "nulls": 0,
        "nulls_share": 0.0,
        "zeros": 0,
        "zeros_share": 0.0,
        "distinct_approx": pytest.approx(12, rel=0.15),
    }
    assert tables["person"]["extension_columns"]["XTN_SITE"]["distinct_approx"] == "<11"
    # The text report: one line per column, in place of the bare names.
    assert (
        "XTN_DEPT_SPECIALTY_SOURCE_CONCEPT_NAME: String, nulls 15 (0.25), empty 12 (0.2), "
        "zero_strings <11, ~<11 distinct" in out
    )
    assert "      trace_id: Int64, nulls 0 (0.0), zeros 0 (0.0), ~" in out
    assert SECRET not in out and SECRET not in json_fp.read_text()


def test_precheck_demo(tmp_path: Path):
    shutil.copytree(DEMO, tmp_path / "demo")
    before = _snapshot(tmp_path / "demo")
    report = precheck(tmp_path / "demo")
    assert _snapshot(tmp_path / "demo") == before

    assert report["omop_version"]["chosen"] == "5.3"
    tables = report["tables"]
    assert set(tables) == {
        "concept",
        "death",
        "note",
        "observation",
        "person",
        "visit_occurrence",
    }
    assert tables["observation"]["rows"] == 31390  # counted: CSV has no footer
    assert (
        tables["concept"]["rows"] is None
        and tables["concept"]["upper_case_headers"] is True
    )
    assert tables["note"]["non_cdm_columns"] == [
        "xtn_note_last_edit_date",
        "xtn_note_last_edit_datetime",
    ]
    assert set(tables["visit_occurrence"]["zero_or_null_concepts"]) == {
        "visit_concept_id",
        "visit_source_concept_id",
    }
    assert (
        report["populated"]["note"] is True
        and report["populated"]["care_site"] is False
    )
    # The public demo has no date-only sources: every midnight is kept.
    assert report["midnight_decisions"] and not any(
        d["unknown"] for d in report["midnight_decisions"]
    )
    assert report["intermediate_bytes_estimate"] > 0


def test_machine_reads_slurm_allocation(monkeypatch, tmp_path: Path):
    monkeypatch.setenv("SLURM_CPUS_PER_TASK", "8")
    monkeypatch.delenv("SLURM_MEM_PER_NODE", raising=False)
    monkeypatch.setenv("SLURM_MEM_PER_CPU", "4096")
    hw = machine(tmp_path / "not" / "yet" / "there")
    assert (hw["cpus"], hw["ram_bytes"]) == (8, 32 * 2**30)
    assert hw["output_free_bytes"] > 0


@pytest.mark.parametrize(
    "ram_gib, cpus, threads, batch_rows",
    [(32, 8, 5, None), (64, 4, 4, None), (12, 16, 2, 5_000_000), (2, 4, 1, 1_000_000)],
)
def test_recommend_changes_performance_settings_only(
    ram_gib, cpus, threads, batch_rows
):
    report = {
        "omop_version": {"chosen": "5.4"},
        "midnights": {"value": "true"},
        "machine": {
            "cpus": cpus,
            "ram_bytes": ram_gib * 2**30,
            "output_free_bytes": 2**30,
        },
        "intermediate_bytes_estimate": 2 * 2**30,
        "warnings": [],
    }
    recommended, warnings = recommend(report)
    assert recommended["env"] == {"POLARS_MAX_THREADS": threads}
    overrides = recommended["overrides"]
    assert overrides[:2] == [
        "++stage_cfg.omop_version=5.4",
        "++stage_cfg.midnight_is_unknown_time=true",
    ]
    # Hardware changes nothing but batching.
    assert all(o.startswith("++stage_cfg.pre_meds_batch") for o in overrides[2:])
    assert (f"++stage_cfg.pre_meds_batch_input_rows={batch_rows}" in overrides) == (
        batch_rows is not None
    )
    assert any("free at the output dir" in w for w in warnings)
