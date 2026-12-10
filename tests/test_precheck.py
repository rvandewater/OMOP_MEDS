"""`omop-meds-precheck` (#63): a read-only, aggregate-only profile of an OMOP input and the machine."""

import json
import shutil
from datetime import date, datetime, timedelta
from pathlib import Path

import polars as pl
import pytest

from OMOP_MEDS import precheck as precheck_module
from OMOP_MEDS.disclosure import Disclosure
from OMOP_MEDS.omop_versions import get_schema_loader
from OMOP_MEDS.precheck import (
    format_report,
    describe_extension,
    end_before_start,
    machine,
    main,
    precheck,
    recommend,
    table_checks,
)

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


@pytest.fixture
def hybrid(tmp_path: Path) -> Path:
    """A 5.3 export (cdm_source says so) with 5.4 columns added: a 5.4 column on location, and visit_occurrence
    under both its 5.3 and 5.4 names, the 5.4 one empty; date-only visit times beside an extension column of real
    check-in times; conditions coded by standard concept, source concept only, and neither."""
    d = tmp_path / "hybrid"
    d.mkdir()
    pl.DataFrame({"cdm_source_name": ["x"], "cdm_version": ["v5.3.1"]}).write_parquet(
        d / "cdm_source.parquet"
    )
    pl.DataFrame(
        {"person_id": range(1, 41), "year_of_birth": [1980] * 40}
    ).write_parquet(d / "person.parquet")
    pl.DataFrame({"location_id": [1, 2], "latitude": [40.8, 40.7]}).write_parquet(
        d / "location.parquet"
    )
    n = 2000
    start = datetime(2020, 1, 1)
    pl.DataFrame(
        {
            "visit_occurrence_id": range(n),
            "person_id": [1 + i % 40 for i in range(n)],
            "visit_concept_id": [9201] * n,
            "visit_start_date": [(start + timedelta(days=i)).date() for i in range(n)],
            "visit_start_datetime": [start + timedelta(days=i) for i in range(n)],
            "visit_end_date": [(start + timedelta(days=i)).date() for i in range(n)],
            "visit_end_datetime": [start + timedelta(days=i) for i in range(n)],
            "visit_type_concept_id": [32817] * n,
            "admitting_source_value": ["ED"] * n,
            "admitted_from_source_value": [None] * n,
            "xtn_check_in_datetime": [
                start + timedelta(days=i, hours=8, minutes=i % 60) if i % 2 else None
                for i in range(n)
            ],
        },
        schema_overrides={"admitted_from_source_value": pl.String},
    ).write_parquet(d / "visit_occurrence.parquet")
    pl.DataFrame(
        {
            "condition_occurrence_id": range(100),
            "person_id": [1] * 100,
            "condition_concept_id": [201826] * 60 + [0] * 40,
            "condition_source_concept_id": [44819500] * 60 + [44819500] * 25 + [0] * 15,
            "condition_start_date": [date(2020, 1, 1)] * 100,
            "condition_type_concept_id": [32817] * 100,
        }
    ).write_parquet(d / "condition_occurrence.parquet")
    return d


def test_precheck_hybrid_export_and_expected_output(
    hybrid: Path, monkeypatch, tmp_path: Path
):
    monkeypatch.chdir(tmp_path)
    report = precheck(hybrid, Path(""))

    version = report["omop_version"]
    # The declared version, not the vote: location's 5.4 column and admitted_from_* are added beside 5.3's own.
    assert (version["chosen"], version["reason"]) == (
        "5.3",
        "cdm_source declares 5.3, and no table contradicts it",
    )
    assert version["added_columns"] == {
        "location": ["latitude"],
        "visit_occurrence": ["admitted_from_source_value"],
    }
    assert version["contradicting_columns"] == {}
    assert version["votes"]["5.4"] > version["votes"]["5.3"]
    assert any("--output-dir is the current folder" in w for w in report["warnings"])

    # Both names of a renamed pair: the conversion keeps the 5.4 name, empty here, and drops the filled 5.3 one.
    (pair,) = report["columns_under_both_names"]["visit_occurrence"]
    assert (pair["used"], pair["dropped"]) == (
        "admitted_from_source_value",
        "admitting_source_value",
    )
    assert pair["admitted_from_source_value"]["nulls_share"] == 1.0
    assert any(
        "both admitting_source_value and admitted_from_source_value" in w
        and "uses admitted_from_source_value" in w
        for w in report["warnings"]
    )
    assert "admitting_source_value" not in report["tables"]["visit_occurrence"].get(
        "extension_columns", {}
    )

    out = report["expected_output"]
    assert out["subjects"] == 40
    assert out["codes"]["condition_occurrence"] == {
        "standard_concept": 0.6,
        "source_concept": 0.25,
        "no_concept": 0.15,
    }
    assert (
        out["date_only_times"]["visit_occurrence.visit_start_datetime"]["date_only"]
        == 1.0
    )
    assert out["unused_precise_times"] == {
        "visit_occurrence.xtn_check_in_datetime": 0.5
    }
    assert out["empty_optional_tables"]["visit_detail"] == "no visit-detail events"

    text = format_report(report, Path("in"), None)
    assert (
        "Expected MEDS output" in text
        and "condition_occurrence: 60.0% / 25.0% / 15.0%" in text
    )
    assert "visit_occurrence.xtn_check_in_datetime: in 50.0% of rows" in text
    assert "type_concepts_with_unknown_midnights" in text


def test_a_contradicted_declaration_falls_back_to_the_vote(hybrid: Path):
    # visit_occurrence with only the 5.4 names contradicts a declared 5.3: the vote decides, and against the
    # chosen 5.4 nothing contradicts.
    fp = hybrid / "visit_occurrence.parquet"
    pl.read_parquet(fp).drop("admitting_source_value").write_parquet(fp)
    version = precheck(hybrid)["omop_version"]
    assert version["chosen"] == "5.4"
    assert (
        version["reason"]
        == "most tables fit 5.4 (cdm_source declares 5.3, contradicted by ['visit_occurrence'])"
    )
    assert version["contradicting_columns"] == {}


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
    """Counts and shares of extension columns, of converted and other tables, with 1 to 10 shown as "<11", a
    count whose complement is 1 to 10 as ">rows-11" (a share as "all but <11 rows"), and exact distinct counts
    of few categories."""
    # care_site, a CSV with upper-case headers: 15 null, 12 empty (quoted or blank), 3 "0", 30 values.
    values = [""] * 15 + ['""'] * 6 + ["  "] * 6 + ["0"] * 3 + [SECRET] * 30
    (synthetic / "care_site.csv").write_text(
        "CARE_SITE_ID,XTN_DEPT_SPECIALTY_SOURCE_CONCEPT_NAME\n"
        + "".join(f"{i},{v}\n" for i, v in enumerate(values))
    )
    # A converted table with a numeric extension column: 20 zeros, 5 nulls, 1..25; and 3 of 50 visits with a
    # concept, whose share of concept 0 (47/50) would reveal the 3.
    pl.DataFrame(
        {
            "visit_occurrence_id": range(50),
            "person_id": [1] * 50,
            "visit_concept_id": [0] * 47 + [9201] * 3,
            "visit_source_concept_id": [0] * 50,
            "admitted_from_concept_id": [0] * 50,
            "xtn_unit_id": [0] * 20 + [None] * 5 + list(range(1, 26)),
        }
    ).write_parquet(synthetic / "visit_occurrence.parquet")
    # A table the ETL does not convert: 12 distinct trace ids; a column with 3 values in 40 rows, whose nulls
    # (37) would reveal the 3; 5 categories; and 20 nulls, 17 zeros and 3 other values, which the nulls and
    # zeros together would reveal.
    pl.DataFrame(
        {
            "location_id": range(40),
            "trace_id": list(range(100, 112)) + [None] * 28,
            "xtn_rare": [SECRET] * 3 + [None] * 37,
            "xtn_category": [f"{SECRET}_{i % 5}" for i in range(40)],
            "xtn_flag": [None] * 20 + [0] * 17 + [7, 8, 9],
        }
    ).write_parquet(synthetic / "location.parquet")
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
            # "", "  ", "0" and the value: categories, not people, so shown exactly.
            "distinct": 4,
            "distinct_exact": True,
        }
    }
    visits = tables["visit_occurrence"]
    assert visits["extension_columns"]["xtn_unit_id"] == {
        "dtype": "Int64",
        "nulls": "<11",
        "nulls_share": None,
        "zeros": 20,
        "zeros_share": 0.4,
        "distinct": 26,
        "distinct_exact": True,
    }
    assert visits["zero_or_null_concepts"] == {
        "visit_concept_id": "all but <11 rows",
        "visit_source_concept_id": 1.0,
    }
    location = tables["location"]["extension_columns"]
    assert location["trace_id"] == {
        "dtype": "Int64",
        "nulls": 28,
        "nulls_share": 0.7,
        "zeros": 0,
        "zeros_share": 0.0,
        "distinct": 12,
        "distinct_exact": True,
    }
    # 37 nulls of 40 rows would reveal the 3 values; their distinct count would bound them.
    assert location["xtn_rare"] == {
        "dtype": "String",
        "nulls": ">29",
        "nulls_share": None,
        "empty": 0,
        "empty_share": 0.0,
        "zero_strings": 0,
        "zero_strings_share": 0.0,
        "distinct": "<11",
        "distinct_exact": True,
    }
    assert (
        location["xtn_category"]["distinct"],
        location["xtn_category"]["distinct_exact"],
    ) == (5, True)
    # 20 nulls and 17 zeros would reveal the 3 other values: the larger count is a bound.
    assert location["xtn_flag"] == {
        "dtype": "Int64",
        "nulls": ">12",
        "nulls_share": None,
        "zeros": 17,
        "zeros_share": 0.425,
        "distinct": "<11",
        "distinct_exact": True,
    }
    assert tables["person"]["extension_columns"]["XTN_SITE"]["distinct"] == "<11"
    # The text report: one line per column, in place of the bare names.
    assert (
        "XTN_DEPT_SPECIALTY_SOURCE_CONCEPT_NAME: String, nulls 15 (0.25), empty 12 (0.2), "
        "zero_strings <11, 4 distinct" in out
    )
    assert "      trace_id: Int64, nulls 28 (0.7), zeros 0 (0.0), 12 distinct" in out
    assert (
        "      xtn_rare: String, nulls >29, empty 0 (0.0), zero_strings 0 (0.0), <11 distinct"
        in out
    )
    assert "visit_concept_id: all but <11 rows" in out
    assert SECRET not in out and SECRET not in json_fp.read_text()


def _visits_ending_before_start(fp: Path) -> None:
    """43 visits starting at 10:00: 12 ending at 00:00 on the start date (the export's placeholder for an
    unknown time), 11 at 08:00 that day, 5 on the day before (no end time), and 15 the next day at 09:30."""
    day, start = date(2020, 1, 2), datetime(2020, 1, 2, 10)
    ends = (
        [(day, datetime(2020, 1, 2))] * 12
        + [(day, datetime(2020, 1, 2, 8))] * 11
        + [(date(2020, 1, 1), None)] * 5
        + [(date(2020, 1, 3), datetime(2020, 1, 3, 9, 30))] * 15
    )
    pl.DataFrame(
        {
            "visit_occurrence_id": range(len(ends)),
            "person_id": [1] * len(ends),
            "admitted_from_concept_id": [0] * len(ends),
            "visit_start_date": [day] * len(ends),
            "visit_start_datetime": [start] * len(ends),
            "visit_end_date": [e[0] for e in ends],
            "visit_end_datetime": [e[1] for e in ends],
        }
    ).write_parquet(fp)


def test_end_before_start_counts(tmp_path: Path):
    """Visits ending before their start, counted as a run corrects them: with midnights kept, and with the
    unknown midnights nulled first (a nulled midnight end falls back to the end of its date: no end before the
    start). An absent table (visit_detail) is left out."""
    _visits_ending_before_start(tmp_path / "visit_occurrence.parquet")
    schema = get_schema_loader("5.4")
    rows = {"visit_occurrence": 43, "visit_detail": 43}
    exact = end_before_start(tmp_path, schema, rows, "true", {}, Disclosure(exact=True))
    assert set(exact) == {"visit_occurrence"}
    by_mode = exact["visit_occurrence"]["by_midnight_is_unknown_time"]
    assert by_mode["false"] == {
        "end_time_before_start": 23,
        "end_time_before_start_share": round(23 / 43, 4),
        "end_date_before_start": 5,
        "end_date_before_start_share": round(5 / 43, 4),
    }
    assert (
        by_mode["true"]["end_time_before_start"],
        by_mode["true"]["end_date_before_start"],
    ) == (11, 5)
    # Shareable: the 5 visits ending on an earlier date are a small count, without a share.
    shared = end_before_start(tmp_path, schema, rows, "false", {}, Disclosure())
    assert shared["visit_occurrence"]["by_midnight_is_unknown_time"] == {
        "false": {
            "end_time_before_start": 23,
            "end_time_before_start_share": round(23 / 43, 4),
            "end_date_before_start": "<11",
            "end_date_before_start_share": None,
        }
    }
    assert end_before_start(tmp_path, schema, {}, "false", {}) == {}


def test_precheck_end_before_start(synthetic: Path, tmp_path: Path):
    """In the report, with the recommended `auto`: its rules judge the visits' midnight ends unknown."""
    _visits_ending_before_start(synthetic / "visit_occurrence.parquet")
    report = precheck(synthetic, exact=True)
    assert report["midnights"]["value"] == "auto"
    section = report["end_before_start"]
    assert "23:59:59" in section["correction"]
    by_mode = section["tables"]["visit_occurrence"]["by_midnight_is_unknown_time"]
    assert {m: c["end_time_before_start"] for m, c in by_mode.items()} == {
        "false": 23,
        "auto": 11,
    }
    # visit_detail has no start and end columns.
    assert "visit_detail" not in section["tables"]


def test_distinct_estimate_above_exact_max(tmp_path: Path, monkeypatch):
    """Above `EXACT_DISTINCT_MAX` distinct values (ID-like columns), the count stays the HyperLogLog estimate."""
    monkeypatch.setattr(precheck_module, "EXACT_DISTINCT_MAX", 10)
    fp = tmp_path / "location.parquet"
    pl.DataFrame({"location_id": range(40), "trace_id": range(40)}).write_parquet(fp)
    checks = table_checks(fp, get_schema_loader("5.4"), [], ["trace_id"])
    stats = checks["extension_columns"]["trace_id"]
    assert stats["distinct_exact"] is False
    assert stats["distinct"] == pytest.approx(40, rel=0.15)
    assert describe_extension(stats).endswith(f"~{stats['distinct']} distinct")


def test_exact_distinct_streams_shards(tmp_path: Path):
    """Exact distinct counts of extension columns read across shards, ignore nulls, and keep their dtypes: a
    regression test for the `n_unique()` pass that held every row of a billion-row `measurement` in memory."""
    shards = tmp_path / "measurement"
    shards.mkdir()
    for i in range(3):
        pl.DataFrame(
            {
                "measurement_id": range(i * 40, (i + 1) * 40),
                "xtn_unit": [None, *(["mg", "ml", f"u{i}"] * 13)],
                "xtn_flag": [None, *([0, 1] * 19), 2 + i],
            }
        ).write_parquet(shards / f"{i:05d}.parquet")
    checks = table_checks(
        shards,
        get_schema_loader("5.4"),
        [],
        ["xtn_unit", "xtn_flag"],
        Disclosure(exact=True),
    )
    stats = checks["extension_columns"]
    assert checks["rows"] == 120
    assert (stats["xtn_unit"]["distinct"], stats["xtn_unit"]["distinct_exact"]) == (
        5,
        True,
    )
    assert (stats["xtn_flag"]["distinct"], stats["xtn_flag"]["distinct_exact"]) == (
        5,
        True,
    )
    assert (stats["xtn_unit"]["nulls"], stats["xtn_flag"]["nulls"]) == (3, 3)


def test_distinct_counts_are_estimated_in_tables_above_the_row_limit(tmp_path: Path):
    """Above `exact_max_rows` rows, even few distinct values keep the estimate: an exact count takes a pass per
    column over every row, minutes for each billion-row table."""
    fp = tmp_path / "location.parquet"
    pl.DataFrame({"location_id": range(40), "xtn_kind": ["a", "b"] * 20}).write_parquet(
        fp
    )
    schema = get_schema_loader("5.4")

    estimated = table_checks(fp, schema, [], ["xtn_kind"], exact_max_rows=39)
    exact = table_checks(fp, schema, [], ["xtn_kind"], exact_max_rows=40)

    assert estimated["extension_columns"]["xtn_kind"]["distinct_exact"] is False
    assert exact["extension_columns"]["xtn_kind"]["distinct_exact"] is True
    assert exact["extension_columns"]["xtn_kind"]["distinct"] == 2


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


@pytest.fixture
def no_scheduler(monkeypatch, tmp_path: Path):
    """No SLURM or LSF variables and no cgroup, whatever machine the tests run on."""
    for name in (
        "SLURM_JOB_ID",
        "SLURM_CPUS_PER_TASK",
        "SLURM_MEM_PER_NODE",
        "SLURM_MEM_PER_CPU",
        "LSB_JOBID",
        "LSB_DJOB_NUMPROC",
    ):
        monkeypatch.delenv(name, raising=False)
    monkeypatch.setattr(precheck_module, "PROC_CGROUP", tmp_path / "no_proc_cgroup")


def _cgroups(root: Path, monkeypatch, proc: str, files: dict[str, str]) -> None:
    monkeypatch.setattr(precheck_module, "CGROUP_ROOT", root)
    monkeypatch.setattr(precheck_module, "PROC_CGROUP", root / "proc_self_cgroup")
    (root / "proc_self_cgroup").parent.mkdir(parents=True, exist_ok=True)
    (root / "proc_self_cgroup").write_text(proc)
    for name, value in files.items():
        (root / name).parent.mkdir(parents=True, exist_ok=True)
        (root / name).write_text(value)


def test_machine_reads_a_cgroup_v2_job_limit_set_on_a_parent(
    no_scheduler, monkeypatch, tmp_path: Path
):
    # LSF and SLURM enforce a job's memory and CPUs through cgroups; the node's physical memory overstates them.
    _cgroups(
        tmp_path / "cg",
        monkeypatch,
        "0::/lsf/job.123/task\n",
        {
            "memory.max": "max",
            "lsf/job.123/memory.max": str(2 * 2**30),
            "lsf/job.123/cpu.max": "300000 100000",
            "lsf/job.123/task/memory.max": "max",
            "lsf/job.123/task/cpu.max": "max 100000",
        },
    )
    monkeypatch.setenv("LSB_JOBID", "123")
    hw = machine(None)
    assert (hw["ram_bytes"], hw["ram_source"]) == (2 * 2**30, "cgroup memory limit")
    assert hw["in_job"] and hw["cpu_source"] in (
        "cgroup CPU quota",
        "CPU affinity",
        "os.cpu_count",
    )
    assert hw["cpus"] <= 3


def test_machine_reads_cgroup_v1_limits(no_scheduler, monkeypatch, tmp_path: Path):
    _cgroups(
        tmp_path / "cg",
        monkeypatch,
        "5:cpuset:/job\n4:memory:/job\n3:cpu,cpuacct:/job\n",
        {
            "memory/memory.limit_in_bytes": "9223372036854771712",  # v1's "no limit"
            "memory/job/memory.limit_in_bytes": str(2**30),
            "cpu,cpuacct/job/cpu.cfs_quota_us": "150000",
            "cpuset/job/cpu.cfs_quota_us": "100",  # not the cpu controller
        },
    )
    assert precheck_module.cgroup_memory_limit() == 2**30
    assert precheck_module.cgroup_cpu_limit() == 2


def test_machine_takes_lsf_cpus_and_given_allocation(no_scheduler, monkeypatch):
    monkeypatch.setenv("LSB_JOBID", "1")
    monkeypatch.setenv("LSB_DJOB_NUMPROC", "8")
    hw = machine(None)
    assert (hw["cpus"], hw["cpu_source"]) == (8, "LSB_DJOB_NUMPROC")
    # LSF without cgroup enforcement shows no memory limit: the job's own is given.
    assert hw["ram_source"] == "physical memory"
    given = machine(None, cpus=32, memory_gb=200)
    assert (given["cpus"], given["ram_bytes"]) == (32, 200 * 2**30)
    assert (given["cpu_source"], given["ram_source"]) == ("--cpus", "--memory-gb")


def test_machine_reads_slurm_allocation(no_scheduler, monkeypatch, tmp_path: Path):
    monkeypatch.setenv("SLURM_CPUS_PER_TASK", "8")
    monkeypatch.delenv("SLURM_MEM_PER_NODE", raising=False)
    monkeypatch.setenv("SLURM_MEM_PER_CPU", "4096")
    hw = machine(tmp_path / "not" / "yet" / "there")
    assert (hw["cpus"], hw["ram_bytes"]) == (8, 32 * 2**30)
    assert hw["output_free_bytes"] > 0


@pytest.mark.parametrize(
    "ram_gib, cpus, threads, batch_rows",
    [
        (24, 8, 4, None),
        (32, 8, 5, 13_000_000),
        (64, 4, 4, 26_000_000),
        (200, 8, 8, 80_000_000),  # at most 8 times the defaults
        (12, 16, 2, 5_000_000),
        (2, 4, 1, 1_000_000),
    ],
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
    assert not any("--memory-gb" in w for w in warnings)


def test_recommend_warns_when_a_job_shows_only_physical_memory():
    report = {
        "omop_version": {"chosen": "5.4"},
        "midnights": {"value": "false"},
        "machine": {
            "cpus": 8,
            "ram_bytes": 2**40,
            "ram_source": "physical memory",
            "in_job": True,
        },
        "warnings": [],
    }
    assert any("--memory-gb" in w for w in recommend(report)[1])


def test_precheck_scans_each_table_once_and_logs_its_progress(
    tmp_path: Path, monkeypatch, caplog
):
    # Every profile reads the same tables: one scan each per run spares re-reading every shard's footer, which
    # on a shared filesystem takes long for tens of thousands of shards.
    shutil.copytree(DEMO, tmp_path / "demo")
    scans: list[str] = []
    load = precheck_module.load_raw_file
    monkeypatch.setattr(
        precheck_module,
        "load_raw_file",
        lambda fp, schema: scans.append(fp.name) or load(fp, schema),
    )

    with caplog.at_level("INFO", logger="OMOP_MEDS.precheck"):
        precheck(tmp_path / "demo")

    assert sorted(scans) == sorted(set(scans))
    assert precheck_module._SCANS is None
    log = caplog.text
    for i, step in enumerate(
        [
            "inventory",
            "table_checks",
            "midnight_decisions",
            "end_before_start",
            "source_value_fallback",
            "source_value_lookup",
            "visit_end_moves",
        ],
        1,
    ):
        assert f"[{i}/7] {step} done in" in log
    assert "table_checks: observation" in log and "Pre-check done in" in log
    # Steps, tables, counts and times only: no value of the demo's notes.
    assert "note_text" not in log
