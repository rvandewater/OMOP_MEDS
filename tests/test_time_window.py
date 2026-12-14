"""The opt-in filter of implausible event times: the per-frame rules, and `omop-meds-filter-times` on a build."""

import json
from datetime import datetime as dt
from pathlib import Path

import polars as pl
import pytest
from OMOP_MEDS.time_window import (
    TimeWindow,
    filter_event_times,
    main,
    record_in_dataset,
    resolve_window,
)


def _events(subject: int, birth: dt) -> pl.DataFrame:
    """One subject's MEDS events (synthetic): static, birth, a prenatal record, a placeholder date, a normal event,
    a scheduled future visit, and a death after the export date."""
    rows = [
        (None, "GENDER//F", "person/gender"),
        (birth, "MEDS_BIRTH", "person/birth"),
        (dt(1800, 1, 1), "LOINC//placeholder", "observation/observation"),
        (
            birth.replace(year=birth.year - 1, month=6),
            "LOINC//prenatal",
            "measurement/measurement",
        ),
        (birth.replace(year=birth.year - 2), "LOINC//early", "measurement/measurement"),
        (dt(2020, 5, 1, 12), "LOINC//normal", "measurement/measurement"),
        (dt(2026, 12, 11, 23, 0), "Visit//OP", "visit_occurrence/visit"),
        (dt(2027, 1, 3, 9), "Visit//OP", "visit_occurrence/visit"),
        (dt(2027, 2, 1), "MEDS_DEATH", "death/death"),
    ]
    return pl.DataFrame(
        {
            "subject_id": [subject] * len(rows),
            "time": [r[0] for r in rows],
            "code": [r[1] for r in rows],
            "numeric_value": [None] * len(rows),
            "source_block": [r[2] for r in rows],
        },
        schema_overrides={"time": pl.Datetime("us"), "numeric_value": pl.Float32},
    )


def test_filter_event_times_rules_and_counts():
    df = pl.concat([_events(1, dt(1990, 3, 1)), _events(2, dt(1900, 1, 1))])
    window = TimeWindow(
        time_min=dt(1900, 1, 1),
        time_max=dt(2026, 12, 11, 23, 59, 59, 999999),
        drop_before_birth=True,
        birth_margin_days=300,
    )
    kept, counts = filter_event_times(df, window)
    # Static, birth and death events stay whatever their time; the order of the kept events is kept.
    # Subject 1's prenatal record is within the margin; subject 2's (1899) is before event_time_min, the first
    # reason that applies.
    common = ["LOINC//normal", "Visit//OP", "MEDS_DEATH"]
    assert kept["code"].to_list() == [
        *["GENDER//F", "MEDS_BIRTH", "LOINC//prenatal", *common],
        *["GENDER//F", "MEDS_BIRTH", *common],
    ]
    assert counts == {
        "dropped": {
            "measurement": {"before_birth": 1, "before_min": 2},
            "observation": {"before_min": 2},
            "visit_occurrence": {"after_max": 2},
        },
        "placeholder_birth_persons": 1,
    }
    # Without a margin the prenatal records go too; with nothing set, nothing is dropped.
    no_margin = filter_event_times(df, TimeWindow(drop_before_birth=True))[1]
    assert no_margin["dropped"]["measurement"] == {"before_birth": 4}
    assert filter_event_times(df, TimeWindow())[0].equals(df)


def test_filter_times_cli_dry_run_then_apply(tmp_path: Path, capsys):
    meds = tmp_path / "meds"
    shards = {
        "train/0.parquet": pl.concat(
            [_events(1, dt(1990, 3, 1)), _events(2, dt(1900, 1, 1))]
        ),
        "held_out/0.parquet": _events(3, dt(1985, 7, 1)),
    }
    for name, df in shards.items():
        (meds / "data" / name).parent.mkdir(parents=True, exist_ok=True)
        df.write_parquet(meds / "data" / name)
    (meds / "metadata").mkdir()
    dataset_fp = meds / "metadata" / "dataset.json"
    dataset_fp.write_text(
        json.dumps(
            {
                "dataset_name": "synthetic",
                "dataset_version": "2026-12-11",
                "omop_meds": {},
            }
        )
    )
    args = [
        "--meds-dir", str(meds), "--event-time-min", "1900-01-01", "--event-time-max", "dataset_version",
        "--drop-events-before-birth", "--workers", "1",
    ]  # fmt: skip

    main([*args, "--dry-run"])
    dry = json.loads(capsys.readouterr().out)
    assert {n: pl.read_parquet(meds / "data" / n).height for n in shards} == {
        n: 18 if "train" in n else 9 for n in shards
    }
    assert json.loads(dataset_fp.read_text())["omop_meds"] == {}

    main(args)
    applied = json.loads(capsys.readouterr().out)
    after = {n: pl.read_parquet(meds / "data" / n) for n in shards}
    assert (
        dry["events_dropped"]
        == applied["events_dropped"]
        == 27 - sum(df.height for df in after.values())
    )
    assert dry["events_dropped_by_table"] == applied["events_dropped_by_table"]
    assert applied["events_dropped_by_reason"] == {
        "before_min": 5,
        "after_max": 3,
        "before_birth": 4,
    }
    assert applied["event_time_max"] == "2026-12-11T23:59:59.999999"
    assert applied["placeholder_birth_year_persons"] == 1
    assert all(df.columns == shards[n].columns for n, df in after.items())
    record = json.loads(dataset_fp.read_text())["omop_meds"]["event_time_window"]
    assert record == applied and record["applied_by"] == "omop-meds-filter-times"
    assert not (meds / "metadata" / ".filter_times").exists()

    # A second pass drops nothing more and keeps the first pass's counts.
    main(args)
    capsys.readouterr()
    assert {n: pl.read_parquet(meds / "data" / n).height for n in shards} == {
        n: df.height for n, df in after.items()
    }
    assert (
        json.loads(dataset_fp.read_text())["omop_meds"]["event_time_window"][
            "events_dropped"
        ]
        == 12
    )

    # A pass with other settings adds its drops and keeps the earlier settings.
    main([*args[:3], "1901-01-01", *args[4:]])
    capsys.readouterr()
    record = json.loads(dataset_fp.read_text())["omop_meds"]["event_time_window"]
    assert record["event_time_min"].startswith("1901-01-01")
    assert [s["event_time_min"][:10] for s in record["earlier_settings"]] == [
        "1900-01-01"
    ]


@pytest.mark.parametrize(
    "options, dataset, message",
    [
        ({"event_time_min": "1900-13-01"}, {}, "not an ISO date"),
        ({"event_time_max": "2026-12-11T00:00+01:00"}, {}, "has a time zone"),
        ({"event_time_max": "dataset_version"}, {}, "it is None"),
        ({"birth_margin_days": -1}, {}, "is negative"),
    ],
)
def test_resolve_window_rejects_bad_settings(options, dataset, message):
    with pytest.raises(ValueError, match=message):
        resolve_window(options, dataset)


def test_resolve_window_accepts_dates_and_one_birth_year():
    from datetime import date

    window = resolve_window(
        {"event_time_max": date(2026, 12, 11), "report_placeholder_birth_years": 1901},
        {},
    )
    assert window.time_max == dt(2026, 12, 11, 23, 59, 59, 999999)
    assert window.placeholder_birth_years == (1901,)


def test_filter_times_cli_refuses_unusable_input(tmp_path: Path):
    with pytest.raises(SystemExit):  # no data/ folder
        main(["--meds-dir", str(tmp_path), "--event-time-min", "1900-01-01"])
    (tmp_path / "data").mkdir()
    with pytest.raises(SystemExit):  # nothing to filter
        main(["--meds-dir", str(tmp_path)])
    with pytest.raises(SystemExit):  # dataset_version without a dataset.json
        main(["--meds-dir", str(tmp_path), "--event-time-max", "dataset_version"])
    assert not record_in_dataset(tmp_path, {"events_dropped": 0})


def test_stage_option_filters_the_build(tmp_path: Path):
    """The options reach `omop_codes_metadata`, which drops the events after `dataset_version` and records it."""
    from helpers import stage_local_demo_omop
    from omop_run import run_omop

    from OMOP_MEDS.postcheck import read_events

    # The public demo's visits run from 2110 to 2202: a mid-range "export date" drops the later ones.
    run_omop(
        tmp_path / "out",
        stage_local_demo_omop(tmp_path / "raw"),
        "skip_stages=[sumeds_enrich]",
        "dataset_version=2148-12-31",
        "overrides=['++stage_cfg.event_time_max=dataset_version','++stage_cfg.drop_events_before_birth=true']",
    )
    events = read_events(tmp_path / "out")
    timed = events.filter(
        pl.col("time").is_not_null()
        & ~pl.col("code").is_in(["MEDS_BIRTH", "MEDS_DEATH"])
    )
    assert timed["time"].max() <= dt(2148, 12, 31, 23, 59, 59, 999999)
    dataset = json.loads((tmp_path / "out" / "metadata" / "dataset.json").read_text())
    record = dataset["omop_meds"]["event_time_window"]
    assert record["applied_by"] == "omop_codes_metadata"
    assert record["event_time_max_from"] == "dataset_version"
    assert record["events_dropped_by_reason"]["after_max"] > 0
