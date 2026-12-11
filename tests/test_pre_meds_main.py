"""Branches of the pre-MEDS step (`OMOP_MEDS.pre_meds.main`) beyond the happy path of the demo smoke test.

Every test runs on a private copy of `tests/demo_resources` (OMOP 5.3) under `tmp_path`.
"""

import logging
from pathlib import Path

import polars as pl
import pytest
from omegaconf import OmegaConf
from omop_schema.utils import get_schema_loader

from helpers import stage_local_demo_omop
from omop_run import run_omop

from OMOP_MEDS import premeds_cfg
from OMOP_MEDS.omop_versions import load_pre_meds_tables
from OMOP_MEDS.pre_meds import main as pre_meds_main
from OMOP_MEDS.pre_meds_data_loader import load_raw_file
from OMOP_MEDS.stages import PRE_MEDS_STAGE, pre_meds_config
from OMOP_MEDS.postcheck import read_events

SCHEMA_5_3 = get_schema_loader(5.3)
N_DEMO_PERSONS = 100


def _shard_as_parquet(raw: Path, table: str, n_shards: int) -> pl.DataFrame:
    """Replace `<table>.csv` by `n_shards` OMOP-typed parquet shards in `<table>/`; return the typed rows."""
    rows = load_raw_file(raw / f"{table}.csv", SCHEMA_5_3).collect()
    (raw / f"{table}.csv").unlink()
    (raw / table).mkdir()
    for i in range(n_shards):
        rows.gather_every(n_shards, offset=i).write_parquet(
            raw / table / f"part_{i}.parquet"
        )
    return rows


def _cfg(raw: Path, root: Path, **options):
    """The `omop_pre_meds` stage's pre-MEDS configuration, writing into `root/pre_MEDS`."""
    return pre_meds_config(raw, root / "pre_MEDS", **{"do_overwrite": True, **options})


BATCH_EVERY_SHARD = {
    "pre_meds_batching_row_threshold": 0,
    "pre_meds_batch_mode": "per_shard",
    "pre_meds_batch_input_rows": 0,
}


def _sorted(df: pl.DataFrame) -> pl.DataFrame:
    return df.sort(df.columns, nulls_last=True)


@pytest.fixture
def raw(tmp_path: Path) -> Path:
    return stage_local_demo_omop(tmp_path / "raw")


# --- shared package config ---------------------------------------------------------------------------------


def test_repeated_runs_keep_note_preferred_time_and_package_config(
    raw: Path, tmp_path: Path
):
    # main() used to pop `datetime_resolver` from the shared package config, so a second run in the same
    # process built notes without `preferred_time` (the leakage-safe last-edit timestamp).
    before = OmegaConf.to_container(premeds_cfg)
    notes = []
    for run in ("first", "second"):
        pre_meds_main(_cfg(raw, tmp_path / run))
        notes.append(pl.read_parquet(tmp_path / run / "pre_MEDS" / "note.parquet"))

    assert OmegaConf.to_container(premeds_cfg) == before
    assert all("preferred_time" in n.columns for n in notes)
    assert _sorted(notes[0]).equals(_sorted(notes[1]))  # row order is not deterministic


# --- extension columns -------------------------------------------------------------------------------------


def test_extension_columns_reach_the_pre_meds_output_only_when_a_table_block_lists_them(
    raw: Path, tmp_path: Path, caplog
):
    # `metadata_cols_to_drop` was meant to drop xtn_/etl_ columns on loading, but dropped none (#87): the table
    # blocks' `output_data_cols` decide which columns are kept. A site config that still sets it warns.
    observation = pl.read_csv(raw / "observation.csv", infer_schema=False)
    observation.with_columns(
        XTN_WARD=pl.lit("W1"), XTN_UNUSED=pl.lit("u"), ETL_BATCH=pl.lit("b")
    ).write_csv(raw / "observation.csv")
    block = load_pre_meds_tables("5.3").observation
    block.output_data_cols.append("xtn_ward")
    site = tmp_path / "site.yaml"
    drop = {"columns": [], "patterns": ["(?i)xtn_", "(?i)etl_"]}
    OmegaConf.save({"observation": block, "metadata_cols_to_drop": drop}, site)

    with caplog.at_level(logging.WARNING):
        pre_meds_main(
            _cfg(raw, tmp_path, pre_meds_config=str(site), billing_leak_guard=False)
        )

    out = tmp_path / "pre_MEDS"
    observations = pl.read_parquet(out / "observation.parquet")
    assert set(observations["xtn_ward"]) == {"W1"}
    assert not {"xtn_unused", "etl_batch"} & set(observations.columns)
    assert "`metadata_cols_to_drop` is deprecated and ignored" in caplog.text
    # The notes' last-edit time, an xtn_ column, still sets their time.
    notes = pl.read_parquet(out / "note.parquet")
    edited = notes.filter(pl.col("xtn_note_last_edit_datetime").is_not_null())
    assert edited.height > 0
    assert (
        edited["preferred_time"]
        .cast(pl.Datetime("us"))
        .equals(
            edited["xtn_note_last_edit_datetime"].str.to_datetime(time_unit="us"),
            check_names=False,
        )
    )


# --- batched loading of large tables -----------------------------------------------------------------------


@pytest.mark.parametrize("overrides", [{}, BATCH_EVERY_SHARD], ids=["whole", "batched"])
def test_sharded_parquet_notes_keep_their_leakage_safe_last_edit_time(
    raw: Path, tmp_path: Path, overrides: dict
):
    # The last-edit time is an extension column outside the OMOP schema. Parquet shards used to lose it,
    # so notes silently fell back to their creation time.
    # Without the billing leak guard, which moves the demo's discharge summaries to their visit's end.
    pre_meds_main(_cfg(raw, tmp_path / "csv", billing_leak_guard=False))
    csv_notes = pl.read_parquet(tmp_path / "csv" / "pre_MEDS" / "note.parquet")
    _shard_as_parquet(raw, "note", 2)

    pre_meds_main(
        _cfg(raw, tmp_path / "sharded", billing_leak_guard=False, **overrides)
    )

    sharded = tmp_path / "sharded" / "pre_MEDS"
    sharded_notes = pl.read_parquet(
        sharded / "note" / "*.parquet" if overrides else sharded / "note.parquet"
    )
    assert (csv_notes["preferred_time"] > csv_notes["note_datetime"]).all()
    assert _sorted(sharded_notes.select(csv_notes.columns)).equals(_sorted(csv_notes))


def test_batched_table_is_written_as_a_subsharded_directory(raw: Path, tmp_path: Path):
    unbatched_raw = stage_local_demo_omop(tmp_path / "raw_unbatched")
    pre_meds_main(_cfg(unbatched_raw, tmp_path / "unbatched"))
    _shard_as_parquet(raw, "observation", n_shards=3)

    pre_meds_main(
        _cfg(
            raw,
            tmp_path / "batched",
            pre_meds_chunked_tables=["observation"],
            **BATCH_EVERY_SHARD,
        )
    )

    pre = tmp_path / "batched" / "pre_MEDS"
    parts = sorted(p.name for p in (pre / "observation").iterdir())
    assert parts == ["part_00001.parquet", "part_00002.parquet", "part_00003.parquet"]
    # Neither the pre-0.7 `observation.parquet/` layout nor the temporary parts directory is left behind.
    assert not (pre / "observation.parquet").exists()
    assert not (pre / ".observation_parts").exists()
    batched = pl.read_parquet(pre / "observation" / "*.parquet")
    unbatched = pl.read_parquet(tmp_path / "unbatched/pre_MEDS/observation.parquet")
    assert _sorted(batched).equals(_sorted(unbatched.select(batched.columns)))


def test_batched_table_with_a_single_part_is_a_plain_file(raw: Path, tmp_path: Path):
    _shard_as_parquet(raw, "observation", n_shards=1)

    pre_meds_main(
        _cfg(
            raw, tmp_path, pre_meds_chunked_tables=["observation"], **BATCH_EVERY_SHARD
        )
    )

    out = tmp_path / "pre_MEDS" / "observation.parquet"
    assert out.is_file()
    assert not (tmp_path / "pre_MEDS" / "observation").exists()
    assert pl.read_parquet(out).height > 0


def test_batched_table_without_known_subjects_is_skipped(
    raw: Path, tmp_path: Path, caplog
):
    rows = _shard_as_parquet(raw, "observation", n_shards=2)
    for part in (raw / "observation").iterdir():
        pl.read_parquet(part).with_columns(
            person_id=pl.lit(-1, pl.Int64)
        ).write_parquet(part)
    assert rows.height > 0

    with caplog.at_level(logging.WARNING, logger="OMOP_MEDS.pre_meds"):
        pre_meds_main(
            _cfg(
                raw,
                tmp_path,
                pre_meds_chunked_tables=["observation"],
                **BATCH_EVERY_SHARD,
            )
        )

    pre = tmp_path / "pre_MEDS"
    assert not (pre / "observation").exists()
    assert not (pre / "observation.parquet").exists()
    assert not (pre / ".observation_parts").exists()
    assert "all processed batches were empty" in caplog.text


@pytest.mark.parametrize("with_care_site", [False, True])
def test_batched_visits_get_care_site_names(
    raw: Path, tmp_path: Path, with_care_site: bool
):
    # Two batches: the care_site lookup (or its absence) is resolved once and reused for the second batch.
    visits = pl.read_csv(raw / "visit_occurrence.csv", infer_schema=False)
    visits.with_columns(
        care_site_id=(pl.int_range(pl.len()) % 2 + 1).cast(pl.String)
    ).write_csv(raw / "visit_occurrence.csv")
    if with_care_site:
        pl.DataFrame(
            {"care_site_id": [1, 2], "care_site_name": ["ICU", "Ward"]}
        ).write_csv(raw / "care_site.csv")
    _shard_as_parquet(raw, "visit_occurrence", n_shards=2)

    pre_meds_main(
        _cfg(
            raw,
            tmp_path,
            pre_meds_chunked_tables=["visit_occurrence"],
            **BATCH_EVERY_SHARD,
        )
    )

    out = pl.read_parquet(tmp_path / "pre_MEDS" / "visit_occurrence" / "*.parquet")
    expected = {"ICU": 426, "Ward": 426} if with_care_site else {"1": 426, "2": 426}
    counts = out.group_by(pl.col("care_site_name").cast(pl.String)).len()
    assert dict(counts.iter_rows()) == expected


def test_unreadable_care_site_falls_back_to_care_site_id(
    raw: Path, tmp_path: Path, caplog
):
    visits = pl.read_csv(raw / "visit_occurrence.csv", infer_schema=False)
    visits.with_columns(care_site_id=pl.lit("7")).write_csv(
        raw / "visit_occurrence.csv"
    )
    (raw / "care_site").mkdir()
    (raw / "care_site" / "README.txt").write_text("no data files")

    with caplog.at_level(logging.WARNING, logger="OMOP_MEDS.pre_meds"):
        pre_meds_main(_cfg(raw, tmp_path))

    out = pl.read_parquet(tmp_path / "pre_MEDS" / "visit_occurrence.parquet")
    assert out["care_site_name"].cast(pl.String).unique().to_list() == ["7"]
    assert "Could not read care_site table" in caplog.text


def test_stale_parts_from_an_interrupted_batched_run_are_discarded(
    raw: Path, tmp_path: Path
):
    _shard_as_parquet(raw, "observation", n_shards=2)
    stale = tmp_path / "pre_MEDS" / ".observation_parts"
    stale.mkdir(parents=True)
    pl.DataFrame({"person_id": [-1]}).write_parquet(stale / "part_00009.parquet")

    pre_meds_main(
        _cfg(
            raw,
            tmp_path,
            do_overwrite=False,
            pre_meds_chunked_tables=["observation"],
            **BATCH_EVERY_SHARD,
        )
    )

    pre = tmp_path / "pre_MEDS"
    assert sorted(p.name for p in (pre / "observation").iterdir()) == [
        "part_00001.parquet",
        "part_00002.parquet",
    ]
    assert not stale.exists()


# --- resuming and skipping ---------------------------------------------------------------------------------


def test_completed_run_is_not_redone_without_overwrite(raw: Path, tmp_path: Path):
    pre_meds_main(_cfg(raw, tmp_path))
    pre = tmp_path / "pre_MEDS"
    sentinel = pre / "person.parquet"
    sentinel.write_bytes(b"left alone")

    pre_meds_main(_cfg(raw, tmp_path, do_overwrite=False))

    assert sentinel.read_bytes() == b"left alone"


def test_partial_run_resumes_only_missing_tables(raw: Path, tmp_path: Path):
    pre_meds_main(_cfg(raw, tmp_path))
    pre = tmp_path / "pre_MEDS"
    (pre / ".done").unlink()
    kept = pre / "observation.parquet"
    kept.write_bytes(b"kept")  # a finished table must not be redone
    (pre / "note.parquet").unlink()

    pre_meds_main(_cfg(raw, tmp_path, do_overwrite=False))

    assert kept.read_bytes() == b"kept"
    assert "preferred_time" in pl.read_parquet(pre / "note.parquet").columns
    assert (pre / ".done").is_file()


def test_interrupted_single_table_write_is_rebuilt_on_resume(
    raw: Path, tmp_path: Path, monkeypatch
):
    original_sink = pl.LazyFrame.sink_parquet
    cfg = _cfg(raw, tmp_path, do_overwrite=False)
    pre = Path(cfg.pre_MEDS_dir)
    observation = pre / "observation.parquet"

    def interrupted_sink(frame, path, *args, **kwargs):
        if "observation.parquet" in str(path):
            Path(path).write_bytes(b"partial parquet")
            raise OSError("interrupted write")
        return original_sink(frame, path, *args, **kwargs)

    with monkeypatch.context() as patch:
        patch.setattr(pl.LazyFrame, "sink_parquet", interrupted_sink)
        with pytest.raises(OSError, match="interrupted write"):
            pre_meds_main(cfg)

    assert not observation.exists()
    assert not (pre / ".done").exists()
    pre_meds_main(cfg)
    assert pl.read_parquet(observation).height > 0
    assert (pre / ".done").is_file()


def test_legacy_batched_output_is_renamed_before_resuming(raw: Path, tmp_path: Path):
    pre_meds_main(_cfg(raw, tmp_path))
    pre = tmp_path / "pre_MEDS"
    # Simulate an older version's batched output: `observation.parquet/` holding parts.
    legacy = pre / "observation.parquet"
    part = pre / "part_00001.parquet"
    legacy.replace(part)
    legacy.mkdir()
    part.replace(legacy / "part_00001.parquet")

    pre_meds_main(_cfg(raw, tmp_path, do_overwrite=False))

    assert not legacy.exists()
    assert (pre / "observation" / "part_00001.parquet").is_file()


# --- per-table edge cases ----------------------------------------------------------------------------------


def test_prefer_source_is_flagged(raw: Path, tmp_path: Path, caplog):
    with caplog.at_level(logging.WARNING, logger="OMOP_MEDS.pre_meds"):
        pre_meds_main(_cfg(raw, tmp_path, prefer_source=True))

    assert "Preferring source values over mapped values" in caplog.text


def test_limit_subjects_restricts_every_table(raw: Path, tmp_path: Path):
    pre_meds_main(_cfg(raw, tmp_path, limit_subjects=5))

    pre = tmp_path / "pre_MEDS"
    persons = set(pl.read_parquet(pre / "person.parquet")["person_id"])
    assert len(persons) == 5
    for table in ("observation", "visit_occurrence", "note"):
        out = pre / f"{table}.parquet"
        if out.exists():
            assert set(pl.read_parquet(out)["person_id"]) <= persons, table


def _pre_meds_persons(root: Path) -> set[int]:
    return set(pl.read_parquet(root / "pre_MEDS" / "person.parquet")["person_id"])


def _shuffle_persons(raw: Path) -> list[int]:
    """Rewrite `raw/person.csv` with its rows shuffled; return the person_ids in the new file order."""
    persons = pl.read_csv(raw / "person.csv", infer_schema=False)
    persons.sample(fraction=1, shuffle=True, seed=11).write_csv(raw / "person.csv")
    return [int(i) for i in pl.read_csv(raw / "person.csv")["person_id"]]


def test_limit_subjects_sample_is_seeded_and_independent_of_row_order(
    raw: Path, tmp_path: Path, caplog
):
    with caplog.at_level(logging.INFO, logger="OMOP_MEDS.pre_meds"):
        pre_meds_main(_cfg(raw, tmp_path / "first", limit_subjects=10))
    pre_meds_main(_cfg(raw, tmp_path / "again", limit_subjects=10))
    pre_meds_main(
        _cfg(raw, tmp_path / "seed_1", limit_subjects=10, limit_subjects_seed=1)
    )
    pre_meds_main(_cfg(raw, tmp_path / "larger", limit_subjects=40))
    _shuffle_persons(raw)
    pre_meds_main(_cfg(raw, tmp_path / "shuffled", limit_subjects=10))

    first = _pre_meds_persons(tmp_path / "first")
    assert len(first) == 10
    assert _pre_meds_persons(tmp_path / "again") == first
    assert _pre_meds_persons(tmp_path / "shuffled") == first
    assert _pre_meds_persons(tmp_path / "seed_1") != first
    assert first < _pre_meds_persons(tmp_path / "larger")
    assert "random sample of 10 persons, seeded by limit_subjects_seed=0" in caplog.text


def test_limit_subjects_seed_null_keeps_the_first_persons_in_file_order(
    raw: Path, tmp_path: Path, caplog
):
    order = _shuffle_persons(raw)

    with caplog.at_level(logging.INFO, logger="OMOP_MEDS.pre_meds"):
        pre_meds_main(_cfg(raw, tmp_path, limit_subjects=5, limit_subjects_seed=None))

    assert _pre_meds_persons(tmp_path) == set(order[:5])
    assert "first 5 persons of the person table (limit_subjects_seed=null)" in (
        caplog.text
    )


def test_limit_subjects_zero_keeps_every_person_whatever_the_seed(
    raw: Path, tmp_path: Path
):
    pre_meds_main(_cfg(raw, tmp_path, limit_subjects=0, limit_subjects_seed=3))

    assert len(_pre_meds_persons(tmp_path)) == N_DEMO_PERSONS


@pytest.mark.parametrize("overrides", [{}, BATCH_EVERY_SHARD], ids=["whole", "batched"])
def test_limit_subjects_sample_keeps_all_events_of_its_persons_only(
    raw: Path, tmp_path: Path, overrides: dict
):
    everyone_raw = stage_local_demo_omop(tmp_path / "raw_everyone")
    pre_meds_main(_cfg(everyone_raw, tmp_path / "everyone"))
    _shard_as_parquet(raw, "observation", n_shards=3)

    pre_meds_main(
        _cfg(
            raw,
            tmp_path / "sample",
            limit_subjects=20,
            limit_subjects_seed=4,
            pre_meds_chunked_tables=["observation", "note"],
            **overrides,
        )
    )

    sample = _pre_meds_persons(tmp_path / "sample")
    assert len(sample) == 20
    # The observations are batched per shard, the notes go through the note time resolver.
    for table in ("observation", "note", "visit_occurrence", "death"):
        everyone_fp = tmp_path / "everyone" / "pre_MEDS" / f"{table}.parquet"
        sample_out = tmp_path / "sample" / "pre_MEDS"
        sample_fp = (
            sample_out / table / "*.parquet"
            if (sample_out / table).is_dir()
            else sample_out / f"{table}.parquet"
        )
        everyone = pl.read_parquet(everyone_fp)
        sampled = pl.read_parquet(sample_fp)
        assert set(sampled["person_id"]) <= sample, table
        assert sampled.height > 0 or table == "death", table
        expected = everyone.filter(pl.col("person_id").is_in(list(sample)))
        assert _sorted(sampled.select(expected.columns)).equals(_sorted(expected)), (
            table
        )
    assert (tmp_path / "sample" / "pre_MEDS" / "observation").is_dir() == bool(
        overrides
    )


def test_unhandled_table_stays_visible_in_logs(raw: Path, tmp_path: Path, caplog):
    pl.DataFrame({"domain_id": ["Visit"], "domain_name": ["Visit"]}).write_csv(
        raw / "domain.csv"
    )

    with caplog.at_level(logging.WARNING, logger="OMOP_MEDS.pre_meds"):
        pre_meds_main(_cfg(raw, tmp_path))

    assert "No function needed for domain" in caplog.text
    assert not (tmp_path / "pre_MEDS" / "domain.parquet").exists()


def test_unsupported_omop_version_fails_before_writing_anything(
    raw: Path, tmp_path: Path, monkeypatch
):
    monkeypatch.setenv("OMOP_VERSION", "6.0")

    with pytest.raises(ValueError, match="Unsupported OMOP CDM version '6.0'"):
        pre_meds_main(_cfg(raw, tmp_path))
    assert not (tmp_path / "pre_MEDS").exists()


def test_table_directory_without_data_files_is_skipped(
    raw: Path, tmp_path: Path, caplog
):
    (raw / "procedure_occurrence").mkdir()
    (raw / "procedure_occurrence" / "README.txt").write_text("not a table")

    with caplog.at_level(logging.WARNING, logger="OMOP_MEDS.pre_meds"):
        pre_meds_main(_cfg(raw, tmp_path))

    assert "Skipping procedure_occurrence because no readable files" in caplog.text
    assert not (tmp_path / "pre_MEDS" / "procedure_occurrence.parquet").exists()


def _site_config(tmp_path: Path, table: str, edit) -> Path:
    """A site pre-MEDS config that replaces the OMOP 5.3 block of `table` by its copy changed by `edit`."""
    block = load_pre_meds_tables("5.3")[table]
    edit(block)
    fp = tmp_path / "site_pre_meds.yaml"
    OmegaConf.save({table: block}, fp)
    return fp


@pytest.mark.parametrize("sharded", [False, True], ids=["csv", "parquet_shards"])
def test_configured_columns_the_input_lacks_are_named(
    raw: Path, tmp_path: Path, caplog, sharded: bool
):
    # A misspelled configured column, and a CDM column the export lacks, used to be left out without a word.
    # Parquet shards are read with every CDM column, so the input's own columns must be checked.
    site = _site_config(
        tmp_path, "observation", lambda b: b.output_data_cols.append("value_as_numbr")
    )
    obs = pl.read_csv(raw / "observation.csv", infer_schema=False)
    obs.drop("unit_source_value", "qualifier_concept_id").write_csv(
        raw / "observation.csv"
    )
    if sharded:
        _shard_as_parquet(raw, "observation", 2)

    with caplog.at_level(logging.WARNING, logger="OMOP_MEDS.pre_meds"):
        pre_meds_main(_cfg(raw, tmp_path, pre_meds_config=str(site)))

    (warning,) = [m for m in caplog.messages if "configures" in m]
    assert warning.startswith("The input observation table lacks")
    assert "site_pre_meds.yaml configures for OMOP 5.3" in warning
    assert (
        "CDM 5.3 column(s) ['qualifier_concept_id', 'unit_source_value'] are added to its pre-MEDS table as "
        "nulls: the export may be"
    ) in warning
    assert (
        "['value_as_numbr'] are not CDM 5.3 fields of observation and are left out"
        in warning
    )
    assert "misspelled" in warning
    # The missing CDM column is a null of its CDM type; the misspelled one stays out.
    out = pl.read_parquet(tmp_path / "pre_MEDS" / "observation.parquet")
    assert out.height > 0
    assert out.schema["qualifier_concept_id"] == pl.Int64
    assert out["qualifier_concept_id"].null_count() == out.height
    assert "value_as_numbr" not in out.columns


def test_omop_5_3_columns_cdm_5_4_renamed_come_out_under_their_5_4_names(
    raw: Path, tmp_path: Path
):
    # A tiny CDM 5.3 visit_detail with the 5.3 names of the fields 5.4 renamed, and without
    # visit_detail_end_datetime.
    renamed = load_pre_meds_tables("5.3").visit_detail.column_renames
    persons = pl.read_csv(raw / "person.csv").get_column("person_id").head(2)
    known = {
        "visit_detail_id": ["1", "2"],
        "person_id": persons.cast(pl.Utf8).to_list(),
        "visit_detail_concept_id": ["9201", "9201"],
        "visit_detail_start_date": ["2020-01-01", "2020-01-02"],
        "visit_detail_end_date": ["2020-01-03", "2020-01-04"],
        "admitting_source_value": ["ER", None],
        "admitting_source_concept_id": ["8870", None],
        "discharge_to_source_value": [None, "home"],
        "discharge_to_concept_id": [None, "581476"],
        "visit_detail_parent_id": [None, "1"],
    }
    cdm = SCHEMA_5_3.get_polars_schema("visit_detail")
    pl.DataFrame(
        {
            c: known.get(c, [None, None])
            for c in cdm
            if c != "visit_detail_end_datetime"
        },
        schema={c: pl.Utf8 for c in cdm if c != "visit_detail_end_datetime"},
    ).write_csv(raw / "visit_detail.csv")

    pre_meds_main(_cfg(raw, tmp_path))

    out = pl.read_parquet(tmp_path / "pre_MEDS" / "visit_detail.parquet").sort(
        "visit_detail_id"
    )
    assert not set(renamed) & set(out.columns)
    assert out["admitted_from_source_value"].to_list() == ["ER", None]
    assert out["admitted_from_concept_id"].to_list() == [8870, None]
    assert out["discharged_to_source_value"].to_list() == [None, "home"]
    assert out["discharged_to_concept_id"].to_list() == [None, 581476]
    assert out["parent_visit_detail_id"].to_list() == [None, 1]
    # A configured CDM column the input lacks is a null of its CDM type.
    assert out.schema["visit_detail_end_datetime"] == cdm["visit_detail_end_datetime"]
    assert out["visit_detail_end_datetime"].null_count() == 2


def test_a_table_whose_time_no_input_column_gives_fails_before_writing(
    raw: Path, tmp_path: Path
):
    # Every note would get a null time.
    resolver = {"primary_datetime_col": "note_datetme", "primary_date_col": "note_dat"}
    site = _site_config(
        tmp_path, "note", lambda b: setattr(b, "datetime_resolver", resolver)
    )

    with pytest.raises(ValueError, match=r"no note event would get its time"):
        pre_meds_main(_cfg(raw, tmp_path, pre_meds_config=str(site)))
    assert not list((tmp_path / "pre_MEDS").glob("*.parquet"))


def test_table_without_known_subjects_is_skipped(raw: Path, tmp_path: Path, caplog):
    obs = pl.read_csv(raw / "observation.csv", infer_schema=False)
    obs.with_columns(person_id=pl.lit("-1")).write_csv(raw / "observation.csv")

    with caplog.at_level(logging.WARNING, logger="OMOP_MEDS.pre_meds"):
        pre_meds_main(_cfg(raw, tmp_path))

    assert "Skipping observation as it is empty after preprocessing" in caplog.text
    assert not (tmp_path / "pre_MEDS" / "observation.parquet").exists()


# --- through MEDS-Extract ----------------------------------------------------------------------------------


def _meds_events(root: Path) -> pl.DataFrame:
    return read_events(root)


def test_batched_pre_meds_output_converts_like_unbatched(tmp_path: Path):
    # MEDS-Extract >= 0.7 only reads `<table>/*.parquet` or `<table>.parquet`; the pre-0.7 batched layout
    # (`<table>.parquet/`) made the whole run fail with "No source files found for prefix 'observation'".
    unbatched_raw = stage_local_demo_omop(tmp_path / "raw_unbatched")
    batched_raw = stage_local_demo_omop(tmp_path / "raw_batched")
    _shard_as_parquet(batched_raw, "observation", n_shards=3)

    skip = "skip_stages=[sumeds_enrich]"
    run_omop(tmp_path / "unbatched", unbatched_raw, skip)
    # Keep the pre-MEDS tables, which the spec deletes after a successful run by default.
    batching = [
        "cleanup_intermediates=false",
        "++stage_cfg.pre_meds_chunked_tables=[observation]",
    ] + [f"++stage_cfg.{key}={value}" for key, value in BATCH_EVERY_SHARD.items()]
    overrides = "overrides=[" + ",".join(f"'{o}'" for o in batching) + "]"
    run_omop(tmp_path / "batched", batched_raw, skip, overrides)

    assert (tmp_path / "batched" / PRE_MEDS_STAGE / "observation").is_dir()
    unbatched = _meds_events(tmp_path / "unbatched")
    batched = _meds_events(tmp_path / "batched")
    assert batched.height == unbatched.height > 0
    assert _sorted(batched).equals(_sorted(unbatched.select(batched.columns)))
