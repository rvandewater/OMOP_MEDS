"""The one rewrite of the data shards in `omop_codes_metadata`: parallel output equals serial, and it resumes."""

import shutil
from datetime import datetime, timedelta
from pathlib import Path

import polars as pl
import pytest
from OMOP_MEDS import data_shards
from OMOP_MEDS.data_shards import MANIFEST_FILE, finish_data_shards
from polars.testing import assert_frame_equal

FILL = ["visit_specialty", "dept_specialty", "absent"]
OFF = ["provider_specialty", "record_type", "episode_object"]


def _write_shards(cohort: Path, n: int = 6, rows: int = 400) -> None:
    """Synthetic MEDS shards: visit start events with a specialty, events of their visits without one, events
    without a visit; `provider_specialty` all null, `record_type` set in one shard only; the last shard has no
    `visit_occurrence_id` (nothing to fill there)."""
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
    filled, left_out, _ = results[1]
    assert (
        list(filled) == ["visit_specialty", "dept_specialty"]
        and filled["dept_specialty"] > 0
    )
    assert left_out == ["provider_specialty"]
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

    def interrupted(fp, fill, drop):
        if len(calls) == 3:
            raise KeyboardInterrupt  # the job is killed after three shards
        calls.append(fp)
        return rewrite(fp, fill, drop)

    monkeypatch.setattr(data_shards, "rewrite_shard", interrupted)
    with pytest.raises(KeyboardInterrupt):
        finish_data_shards(cohort, FILL, OFF, cohort / "work", max_workers=1)
    assert len((cohort / "work" / MANIFEST_FILE).read_text().splitlines()) == 1 + 3

    def counted(fp, fill, drop):
        calls.append(fp)
        return rewrite(fp, fill, drop)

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
