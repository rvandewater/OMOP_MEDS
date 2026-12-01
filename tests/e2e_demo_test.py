import json
import shutil
import subprocess
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from meds import CodeMetadataSchema
from omop_run import run_omop

from OMOP_MEDS import __version__
from OMOP_MEDS.postcheck import failures, postcheck
from OMOP_MEDS.stages import CODES_METADATA_DEFAULTS, PRE_MEDS_DEFAULTS

DEMO_RESOURCES_DIR = Path(__file__).resolve().parent / "demo_resources"

# test_e2e downloads from PhysioNet; above the 25-minute download budget, inside the 35-minute CI job timeout.
E2E_TIMEOUT_S = 28 * 60


def _stage_local_demo_omop(raw_input_dir: Path) -> Path:
    """Copy the demo resources into a temp OMOP input dir and add missing tables."""
    raw_input_dir.mkdir(parents=True, exist_ok=True)

    for fp in DEMO_RESOURCES_DIR.glob("*.csv"):
        shutil.copy2(fp, raw_input_dir / fp.name)

    if not (raw_input_dir / "concept_relationship.csv").exists():
        concept_df = pl.read_csv(DEMO_RESOURCES_DIR / "concept.csv")
        concept_relationship_df = concept_df.select(
            pl.col("concept_id").cast(pl.Int64).alias("concept_id_1"),
            pl.col("concept_id").cast(pl.Int64).alias("concept_id_2"),
        ).with_columns(
            relationship_id=pl.lit("Maps to"),
            valid_start_date=pl.lit("1970-01-01"),
            valid_end_date=pl.lit("2099-12-31"),
            invalid_reason=pl.lit(None, dtype=pl.Utf8),
        )
        concept_relationship_df.write_csv(raw_input_dir / "concept_relationship.csv")

    return raw_input_dir


# Expected output over tests/demo_resources, identical under MEDS-Extract 0.6.2 and 0.8.0.
# 33,160 plus 275 ADMITTED_FROM// and 233 DISCHARGED_TO// events (the demo's causes of death are all concept 0).
DEMO_N_EVENTS = 33_668
DEMO_N_SUBJECTS = 100
# Observations whose concepts are missing from the demo's concept table keep their ids in a fallback code
# (`OMOP_observation//observation_concept_id:<id>,<id>`); most have source concept 0, and were coded
# `OMOP_observation//UNK` before #69. No demo observation lacks a concept, so none is `UNK`.
DEMO_N_UNK_OBSERVATIONS = 0
DEMO_N_FALLBACK_OBSERVATIONS = 2_164
DEMO_N_FALLBACK_OBSERVATIONS_SOURCE_0 = 1_282
FALLBACK_OBSERVATION = "OMOP_observation//observation_concept_id:"
# The demo's standard gender_concept_id: 57 x 8507 (MALE) and 43 x 8532 (FEMALE); its gender_source_concept_id is
# 0 for every person and must not become the code (GENDER//0).
DEMO_GENDER_COUNTS = {"GENDER//Male": 57, "GENDER//Female": 43}
DEMO_EVENT_COLUMNS = {
    "subject_id",
    "time",
    "code",
    "numeric_value",
    "text_value",
    "unit",
    "visit_occurrence_id",
    "link_id",
    "table_name",
    "source_block",
    # The visit's provider specialty, on visit start events (null in the demo, which has no providers).
    "visit_specialty",
    # A measurement's operator and reference range, a drug's route, refills and days supply.
    "value_operator",
    "range_low",
    "range_high",
    "route",
    "refills",
    "days_supply",
    # Each event's provenance (its `*_type_concept_id`), and a condition's status.
    "record_type",
    "condition_status",
    # What an episode is about; null without episode=true (the demo has no episode table).
    "episode_object",
    # The event's own provider's specialty and its visit_detail_id (both null in the demo) and, on visit
    # starts, the previous visit.
    "provider_specialty",
    "visit_detail_id",
    "preceding_visit_occurrence_id",
}


@pytest.fixture(scope="module")
def local_demo_cohort(tmp_path_factory) -> Path:
    """Run the ETL once over the checked-in demo resources and return the MEDS cohort directory.

    The plain ETL output: tests/test_run_with_enrichment.py runs the suMEDS stage, offline.
    """
    raw_input_dir = _stage_local_demo_omop(
        tmp_path_factory.mktemp("local_demo_input") / "raw_input"
    )
    cohort = tmp_path_factory.mktemp("local_demo_output") / "MEDS_cohort"
    run_omop(cohort, raw_input_dir, "skip_stages=[sumeds_enrich]")
    return cohort


@pytest.fixture(scope="module")
def local_demo_events(local_demo_cohort: Path) -> pl.DataFrame:
    data_files = sorted((local_demo_cohort / "data").rglob("*.parquet"))
    assert data_files, f"No MEDS data shards under {local_demo_cohort / 'data'}"
    return pl.concat([pl.read_parquet(fp) for fp in data_files])


def test_local_e2e_demo_resources(local_demo_cohort: Path):
    """Run a local end-to-end smoke test against the checked-in demo resources."""
    data_path = local_demo_cohort / "data"
    data_files = list(data_path.glob("**/*.parquet"))
    all_files = [x for x in data_path.glob("**/*") if x.is_file()]

    assert len(data_files) > 0, f"No data files found in {data_path}; found {all_files}"

    metadata_path = local_demo_cohort / "metadata"
    all_files = [x for x in metadata_path.glob("**/*") if x.is_file()]

    dataset_metadata = metadata_path / "dataset.json"
    assert dataset_metadata.exists(), (
        f"Dataset metadata not found in {metadata_path}; found {all_files}"
    )
    dataset = json.loads(dataset_metadata.read_text())
    assert (dataset["etl_name"], dataset["etl_version"]) == ("OMOP_MEDS", __version__)
    # The unit modifies the code (MEDS `code_modifier_columns`), so it is no longer an "other" extension column.
    assert dataset["code_modifier_columns"] == ["unit"]
    assert "unit" not in dataset["other_extension_columns"]
    settings = dataset["omop_meds"]
    assert settings["omop_meds_version"] == __version__
    assert settings["omop_version"] == "5.3"
    assert settings["prefer_source"] is False
    assert settings["join_on_visit"] is False
    assert settings["athena_fallback"] is False
    assert settings["meds_transforms_version"]
    assert not any(k.startswith("pre_meds_") for k in settings)
    # Every option is recorded, so a build can be traced to its settings; only batching and paths are not
    # (`pre_meds_*`, `athena_csv_dir`, recorded as `athena_fallback`), and `tables_to_ignore` only as its
    # difference from the default. A new option that is not recorded fails here.
    options = {
        k
        for k in PRE_MEDS_DEFAULTS.keys() | CODES_METADATA_DEFAULTS.keys()
        if not k.startswith("pre_meds_")
        and k not in ("tables_to_ignore", "athena_csv_dir")
    }
    assert not options - settings.keys(), (
        f"options not in dataset.json: {options - settings.keys()}"
    )
    # The demo input: no cdm_source or vocabulary table (so no release to name the build), the packaged spec
    # and default split settings; the fixture adds a concept_relationship table.
    assert dataset["dataset_version"] == f"unknown:{__version__}"
    assert settings["tables_converted"] == [
        "death",
        "note",
        "observation",
        "person",
        "visit_occurrence",
    ]
    assert settings["splits"] == {
        "split_fracs": {"train": 0.8, "tuning": 0.1, "held_out": 0.1},
        "seed": 1,
        "n_subjects_per_shard": 10_000,
        "external_splits": False,
    }
    for absent in (
        "tables_present_not_converted",
        "missing_vocabulary_tables",
        "tables_to_ignore_added",
        "tables_to_ignore_removed",
        "custom_config",
        "cdm_release_date",
        "source_release_date",
        "vocabulary_version",
        "cdm_metadata",
    ):
        assert absent not in settings, absent
    # The configs used are hashed on every run; an editable or source install is named, as it is unverifiable.
    assert len(settings["config_sha256"]) == 64
    assert settings.get("install") in (None, "editable", "source")

    codes_metadata = metadata_path / "codes.parquet"
    assert codes_metadata.exists(), (
        f"Codes metadata not found in {metadata_path}; found {all_files}"
    )

    subject_splits = metadata_path / "subject_splits.parquet"
    assert subject_splits.exists(), (
        f"Subject splits not found in {metadata_path}; found {all_files}"
    )

    # The spec deletes every stage's working output (pre-MEDS tables included) after a successful run.
    kept = {p.name for p in local_demo_cohort.iterdir() if not p.name.startswith(".")}
    assert kept == {"data", "metadata"}, (
        f"Intermediate outputs left in {local_demo_cohort}: {sorted(kept)}"
    )


def test_local_e2e_demo_events(local_demo_events: pl.DataFrame):
    events = local_demo_events

    # MEDS-Extract's internal `code_components` linkage column must not leak into the final shards.
    assert set(events.columns) == DEMO_EVENT_COLUMNS
    assert events.height == DEMO_N_EVENTS
    assert events["subject_id"].n_unique() == DEMO_N_SUBJECTS
    assert events["code"].null_count() == 0
    assert (
        events.filter(pl.col("code") == "MEDS_BIRTH")["subject_id"].n_unique()
        == DEMO_N_SUBJECTS
    )
    assert (
        events.filter(pl.col("code") == "OMOP_observation//UNK").height
        == DEMO_N_UNK_OBSERVATIONS
    )
    fallback = events.filter(pl.col("code").str.starts_with(FALLBACK_OBSERVATION))
    source_0 = fallback.filter(pl.col("code").str.ends_with(",0")).height
    assert (fallback.height, source_0) == (
        DEMO_N_FALLBACK_OBSERVATIONS,
        DEMO_N_FALLBACK_OBSERVATIONS_SOURCE_0,
    )
    gender_events = events.filter(pl.col("code").str.starts_with("GENDER//"))
    assert dict(gender_events["code"].value_counts().iter_rows()) == DEMO_GENDER_COUNTS
    assert gender_events["subject_id"].n_unique() == DEMO_N_SUBJECTS


def test_local_e2e_demo_codes_metadata_covers_every_code(
    local_demo_cohort: Path, local_demo_events: pl.DataFrame
):
    codes = pl.read_parquet(local_demo_cohort / "metadata" / "codes.parquet")

    assert set(codes["code"]) == set(local_demo_events["code"])
    assert codes.height == codes["code"].n_unique()
    # A fallback code still links to the concept it names (#69).
    fallback = codes.filter(pl.col("code").str.starts_with(FALLBACK_OBSERVATION))
    assert fallback.height > 0
    assert fallback["concept_id"].null_count() == 0
    named = fallback["code"].str.extract(r":(\d+),").cast(pl.Int64)
    assert (named == fallback["concept_id"]).all()


def test_local_e2e_demo_codes_metadata_is_valid_and_described(local_demo_cohort: Path):
    codes_table = pq.read_table(local_demo_cohort / "metadata" / "codes.parquet")
    CodeMetadataSchema.validate(codes_table)
    codes = pl.from_arrow(codes_table)
    # Observation codes are vocabulary_id//concept_code (mapped and source concept); the demo concept
    # table holds the MIMIC-IV local concepts, which must be described.
    observation = codes.filter(pl.col("tables").list.contains("observation"))
    assert observation["description"].is_not_null().sum() > 0
    # So do the concept's domain and class, as strings.
    assert observation["domain_id"].is_not_null().sum() > 0
    assert observation["concept_class_id"].is_not_null().sum() > 0
    assert codes_table.schema.field("domain_id").type == pa.string()


def test_local_e2e_demo_passes_the_postcheck(local_demo_cohort: Path):
    """The timing rules the conversion promises hold on its output (`omop-meds-postcheck`, run after the fact on
    real builds), with billing_leak_guard on by default."""
    report = postcheck(local_demo_cohort, min_cell=0)
    assert failures(report) == []
    status = {c["id"]: c["status"] for c in report["checks"]}
    assert status["billing_guard"] == "pass"
    assert status["context_at_anchor"] == "pass"
    assert report["profile"]["events"] == DEMO_N_EVENTS


# Downloads from PhysioNet, which is slow and flaky from CI runners: runs on pushes to main, on a schedule
# and on demand, while pull requests rely on tests/e2e_synthea_test.py.
@pytest.mark.physionet
def test_e2e(tmp_path: Path):
    """`meds-extract-run spec=OMOP dataset_key=demo` downloads the demo and converts it, enrichment included."""
    cohort = tmp_path / "MEDS_cohort"
    # Bounded below the CI job timeout, so a stalled PhysioNet download fails this test with the ETL's
    # logs attached instead of the job being cancelled with no output.
    try:
        run_omop(cohort, None, "dataset_key=demo", timeout=E2E_TIMEOUT_S)
    except subprocess.TimeoutExpired as e:
        pytest.fail(
            f"Command timed out after {E2E_TIMEOUT_S}s.\n"
            f"Command stdout:\n{e.stdout or ''}\n"
            f"Command stderr:\n{e.stderr or ''}"
        )

    data_files = list((cohort / "data").rglob("*.parquet"))
    assert data_files, f"No data files found in {cohort / 'data'}"
    metadata = cohort / "metadata"
    for name in ("dataset.json", "codes.parquet", "subject_splits.parquet"):
        assert (metadata / name).exists(), f"{name} not found in {metadata}"
    # The demo's PhysioNet download, as in the MEDS-Extract download log.
    dataset = json.loads((metadata / "dataset.json").read_text())
    assert dataset["dataset_version"].startswith("0.9:")
    # Enriched, or soft-failed (e.g. GitHub unreachable): either way the run succeeds and says so.
    assert dataset["sumeds_enrichment"]["rules"] == "OMOP"
    events = pl.concat([pl.read_parquet(fp) for fp in data_files])
    assert events["subject_id"].n_unique() == 100
