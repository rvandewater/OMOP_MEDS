"""The one rewrite of the data shards in `omop_codes_metadata`: parallel output equals serial, it resumes, and it
drops implausible event times with MEDS-data-quality, counting them per shard."""

import json
import shutil
from datetime import datetime, timedelta
from pathlib import Path

import meds
import polars as pl
import pytest
from helpers import stage_local_demo_omop
from MEDS_data_quality.event_times import resolve_window
from OMOP_MEDS import data_shards
from OMOP_MEDS.data_shards import MANIFEST_FILE, finish_data_shards
from omop_run import run_omop
from polars.testing import assert_frame_equal

FILL = ["visit_specialty", "dept_specialty", "absent"]
OFF = ["provider_specialty", "record_type", "episode_object"]
#: Per shard of `_write_shards(anchors=True)`: hours 0-5 before the minimum, 240-399 after the maximum, 50-59 before
#: their subject's birth (at hour 60).
WINDOW = resolve_window(
    {
        "event_time_min": "2020-01-01T06:00",
        "event_time_max": "2020-01-10",
        "drop_events_before_birth": True,
    }
)
DROPPED = {"before_min": 6, "after_max": 160, "before_birth": 10}
ANCHORS = ["GENDER//F", "MEDS_BIRTH", "MEDS_DEATH", "MEDS_BIRTH"]


def _write_shards(
    cohort: Path, n: int = 6, rows: int = 400, anchors: bool = False
) -> None:
    """Synthetic MEDS shards: visit start events with a specialty, events of their visits without one, events
    without a visit, one an hour from 2020-01-01; `provider_specialty` all null, `record_type` set in one shard only;
    the last shard has no `visit_occurrence_id` (nothing to fill there). With `anchors`, each shard's first subject
    also has a static event, a placeholder birth (1850) and a death (2030), and its second subject a birth at hour
    60, after their first events."""
    for s in range(n):
        fp = cohort / "data" / ("train" if s < n - 2 else "held_out") / f"{s}.parquet"
        fp.parent.mkdir(parents=True, exist_ok=True)
        i = pl.int_range(rows, eager=True)
        start = i % 10 == 0
        df = pl.select(
            subject_id=(i // 50 + 100 * s).cast(pl.Int64),
            time=pl.Series(
                [datetime(2020, 1, 1) + timedelta(hours=h) for h in range(rows)]
            ),
            code=pl.when(start).then(pl.lit("Visit//IP")).otherwise(pl.lit("LOINC//1")),
            visit_occurrence_id=pl.when((i % 7 != 3) | start)
            .then(i // 10 + 1000 * s)
            .cast(pl.Int64),
            visit_specialty=pl.when(start & (i % 20 == 0)).then(
                pl.format("NUCC//{}", i % 3)
            ),
            dept_specialty=pl.when(start).then(pl.lit("Cardiology")),
            provider_specialty=pl.lit(None, pl.String),
            record_type=pl.when(pl.lit(s == 1) & (i == 5)).then(pl.lit("EHR")),
            source_block=pl.when(start)
            .then(pl.lit("visit_occurrence/visit"))
            .otherwise(pl.lit("measurement/measurement")),
        )
        if anchors:
            extra = pl.DataFrame(
                {
                    "subject_id": [100 * s] * 3 + [100 * s + 1],
                    "time": [None, datetime(1850, 1, 1), datetime(2030, 1, 1)]
                    + [datetime(2020, 1, 3, 12)],
                    "code": ANCHORS,
                    "source_block": ["person/gender", "person/birth", "death/death"]
                    + ["person/birth"],
                },
                schema_overrides={"time": df.schema["time"]},
            )
            df = pl.concat([df, extra], how="diagonal").sort(
                "subject_id", "time", maintain_order=True
            )
        if s == n - 1:
            df = df.drop("visit_occurrence_id")
        df.write_parquet(fp, row_group_size=150)


def _shards(cohort: Path) -> dict[str, pl.DataFrame]:
    data = cohort / "data"
    return {
        fp.relative_to(data).as_posix(): pl.read_parquet(fp)
        for fp in sorted(data.rglob("*.parquet"))
    }


def _assert_same_shards(a: Path, b: Path) -> None:
    left, right = _shards(a), _shards(b)
    assert left.keys() == right.keys()
    for name in left:
        assert_frame_equal(left[name], right[name], check_exact=True)


def test_parallel_rewrite_equals_serial(tmp_path):
    _write_shards(tmp_path / "src")
    results = {}
    for workers in (1, 2):
        cohort = tmp_path / f"w{workers}"
        shutil.copytree(tmp_path / "src", cohort)
        results[workers] = finish_data_shards(
            cohort, FILL, OFF, cohort / "work", max_workers=workers
        )
    assert results[1] == results[2]
    filled, left_out, event_times = results[1]
    assert (
        list(filled) == ["visit_specialty", "dept_specialty"]
        and filled["dept_specialty"] > 0
    )
    assert left_out == ["provider_specialty"] and event_times is None
    _assert_same_shards(tmp_path / "w1", tmp_path / "w2")
    before, after = _shards(tmp_path / "src"), _shards(tmp_path / "w1")
    for name, df in after.items():
        # Same rows in the same order, the same columns less the empty one, filled from the visit start event.
        assert df.columns == [
            c for c in before[name].columns if c != "provider_specialty"
        ]
        assert_frame_equal(
            df.select("subject_id", "time", "code"),
            before[name].select("subject_id", "time", "code"),
        )
    has_visit = after["train/0.parquet"].filter(
        pl.col("visit_occurrence_id").is_not_null()
    )
    assert has_visit["dept_specialty"].null_count() == 0
    assert after["held_out/5.parquet"]["dept_specialty"].null_count() > 0


def test_rerun_resumes_from_the_manifest(tmp_path, monkeypatch):
    _write_shards(tmp_path / "src")
    clean = tmp_path / "clean"
    shutil.copytree(tmp_path / "src", clean)
    expected = finish_data_shards(clean, FILL, OFF, clean / "work", max_workers=1)

    cohort = tmp_path / "run"
    shutil.copytree(tmp_path / "src", cohort)
    rewrite = data_shards.rewrite_shard
    calls = []

    def interrupted(fp, *args):
        if len(calls) == 3:
            raise KeyboardInterrupt  # the job is killed after three shards
        calls.append(fp)
        return rewrite(fp, *args)

    monkeypatch.setattr(data_shards, "rewrite_shard", interrupted)
    with pytest.raises(KeyboardInterrupt):
        finish_data_shards(cohort, FILL, OFF, cohort / "work", max_workers=1)
    assert len((cohort / "work" / MANIFEST_FILE).read_text().splitlines()) == 1 + 3

    def counted(fp, *args):
        calls.append(fp)
        return rewrite(fp, *args)

    monkeypatch.setattr(data_shards, "rewrite_shard", counted)
    calls.clear()
    assert (
        finish_data_shards(cohort, FILL, OFF, cohort / "work", max_workers=1)
        == expected
    )
    assert len(calls) == 6 - 3
    _assert_same_shards(clean, cohort)

    calls.clear()
    assert (
        finish_data_shards(cohort, FILL, OFF, cohort / "work", max_workers=1)
        == expected
    )
    assert calls == []

    # Other settings start over: every shard is read again (record_type, set in one shard, is still kept).
    calls.clear()
    finish_data_shards(cohort, FILL, ["record_type"], cohort / "work", max_workers=1)
    assert (
        len(calls) == 6 - 1
    )  # the shard without visit_occurrence_id has nothing to fill or leave out


def test_event_times_dropped_in_the_rewrite(tmp_path):
    """The window drops the same events in workers as in this process, keeps the anchors, fills the visit columns
    from a dropped start event and returns the summed counts as MEDS-data-quality records them."""
    _write_shards(tmp_path / "src", anchors=True)
    records = {}
    for workers in (1, 2):
        cohort = tmp_path / f"w{workers}"
        shutil.copytree(tmp_path / "src", cohort)
        *_, records[workers] = finish_data_shards(
            cohort, FILL, OFF, cohort / "work", max_workers=workers, window=WINDOW
        )
    _assert_same_shards(tmp_path / "w1", tmp_path / "w2")
    record = records[1]
    assert record["counts"] == records[2]["counts"]
    assert {k: record[k] for k in ("check", "stage", "action", "shards")} == {
        "check": "event_times",
        "stage": "omop_codes_metadata",
        "action": "drop",
        "shards": 6,
    }
    counts = record["counts"]
    assert counts["by_reason"] == {r: 6 * n for r, n in DROPPED.items()}
    assert counts["events"] == 6 * (400 + len(ANCHORS))
    assert counts["events_dropped"] == 6 * sum(DROPPED.values())
    assert counts["placeholder_birth_year_subjects"] == 6

    for df in _shards(tmp_path / "w1").values():
        assert df.height == 400 + len(ANCHORS) - sum(DROPPED.values())
        assert sorted(df.filter(pl.col("code").is_in(ANCHORS))["code"]) == sorted(
            ANCHORS
        )
        times = df.filter(~pl.col("code").is_in(ANCHORS))["time"]
        assert (times.min(), times.max()) == (
            datetime(2020, 1, 1, 6),
            datetime(2020, 1, 10, 23),
        )
    # The first visit's start event (hour 0) is dropped; its events still get its values.
    visit = _shards(tmp_path / "w1")["train/0.parquet"].filter(
        pl.col("visit_occurrence_id") == 0
    )
    assert visit["time"].min() == datetime(2020, 1, 1, 6)
    assert visit["dept_specialty"].to_list() == ["Cardiology"] * visit.height


def test_event_time_counts_survive_a_resume(tmp_path, monkeypatch):
    """The counts of the shards an interrupted run finished are kept in the work dir: the resumed run records the
    same totals. Other settings start over, without the earlier counts."""
    _write_shards(tmp_path / "src", anchors=True)
    clean = tmp_path / "clean"
    shutil.copytree(tmp_path / "src", clean)
    *_, expected = finish_data_shards(
        clean, FILL, OFF, clean / "work", max_workers=1, window=WINDOW
    )

    cohort = tmp_path / "run"
    shutil.copytree(tmp_path / "src", cohort)
    rewrite = data_shards.rewrite_shard
    calls = []

    def interrupted(fp, *args):
        if len(calls) == 3:
            raise KeyboardInterrupt  # the job is killed after three shards
        calls.append(fp)
        return rewrite(fp, *args)

    monkeypatch.setattr(data_shards, "rewrite_shard", interrupted)
    with pytest.raises(KeyboardInterrupt):
        finish_data_shards(
            cohort, FILL, OFF, cohort / "work", max_workers=1, window=WINDOW
        )
    monkeypatch.setattr(data_shards, "rewrite_shard", rewrite)
    *_, resumed = finish_data_shards(
        cohort, FILL, OFF, cohort / "work", max_workers=1, window=WINDOW
    )
    assert (resumed["shards"], resumed["counts"]) == (6, expected["counts"])
    _assert_same_shards(clean, cohort)

    # Hours 120-239 are what an earlier maximum drops from the filtered shards.
    *_, other = finish_data_shards(
        cohort,
        FILL,
        OFF,
        cohort / "work",
        max_workers=1,
        window=resolve_window({"event_time_max": "2020-01-05"}),
    )
    assert (other["shards"], other["counts"]["by_reason"]) == (6, {"after_max": 720})


def test_demo_build_drops_implausible_times(tmp_path):
    """The options on a demo build (its dates are shifted to 2023-2202): the events outside the window are gone
    before the code metadata and the note text are written, and `dataset.json` has MEDS-data-quality's record."""
    out = tmp_path / "out"
    run_omop(
        out,
        stage_local_demo_omop(tmp_path / "raw"),
        "skip_stages=[sumeds_enrich]",
        "dataset_version=2180-01-01",
        "overrides=['++stage_cfg.event_time_min=2100-01-01','++stage_cfg.event_time_max=dataset_version',"
        "'++stage_cfg.drop_events_before_birth=true','++stage_cfg.note_text_output=true']",
    )
    dataset = json.loads((out / meds.dataset_metadata_filepath).read_text())
    [record] = dataset["meds_data_quality"]
    assert (record["stage"], record["settings"]["event_time_max"]) == (
        "omop_codes_metadata",
        "2180-01-01T23:59:59.999999",
    )
    # The options as given, with the other options of the build.
    assert dataset["omop_meds"]["event_time_max"] == "dataset_version"

    events = pl.read_parquet(out / "data" / "**" / "*.parquet")
    counts = record["counts"]
    assert counts["events_dropped"] > 0
    assert events.height == counts["events"] - counts["events_dropped"]
    anchor = pl.col("code").is_in(["MEDS_BIRTH", "MEDS_DEATH"])
    timed = events.filter(pl.col("time").is_not_null() & ~anchor)["time"]
    assert timed.min() >= datetime(2100, 1, 1) and timed.max() < datetime(2180, 1, 2)
    # Births and deaths stay outside the window, and every subject keeps one birth and its static events.
    outside = (pl.col("time") < datetime(2100, 1, 1)) | (
        pl.col("time") > datetime(2180, 1, 2)
    )
    assert events.filter(anchor & outside).height > 0
    assert (
        events.filter(pl.col("code") == "MEDS_BIRTH").height
        == events["subject_id"].n_unique()
    )
    assert events["time"].null_count() > 0
    # Read after the rewrite: the code metadata lists only the codes left, the note text only the notes left.
    codes = pl.read_parquet(out / meds.code_metadata_filepath)["code"]
    assert set(codes) == set(events["code"])
    notes = pl.read_parquet(out / "notes" / "**" / "*.parquet")
    assert (
        notes.height
        == events.filter(pl.col("source_block").str.starts_with("note/")).height
    )
