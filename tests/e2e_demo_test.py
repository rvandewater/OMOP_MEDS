import json
import subprocess
from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
import pytest
from meds import CodeMetadataSchema
from sumeds.cli import enrich_main
from sumeds.testing import write_ontology_source
from helpers import DEMO_RESOURCES_DIR, stage_demo_with_hierarchy
from omop_run import run_omop

from OMOP_MEDS import __version__
from OMOP_MEDS.postcheck import failures, postcheck, read_events
from OMOP_MEDS.stages import CODES_METADATA_DEFAULTS, PRE_MEDS_DEFAULTS

# test_e2e downloads from PhysioNet; above the 25-minute download budget, inside the 35-minute CI job timeout.
E2E_TIMEOUT_S = 28 * 60

DEMO_N_SUBJECTS = 100
# Observations whose concepts are missing from the demo's concept table keep their ids in a fallback code
# (`OMOP_observation//observation_concept_id:<id>,<id>`); most have source concept 0, and were coded
# `OMOP_observation//UNK` before #69. No demo observation lacks a concept, so none is `UNK`.
FALLBACK_OBSERVATION = "OMOP_observation//observation_concept_id:"
# The standard gender concepts. The demo's gender_source_concept_id is 0 for every person and must not become
# the code (GENDER//0): the standard concept wins.
GENDER_CODES = {"8507": "GENDER//Male", "8532": "GENDER//Female"}
# The output's columns are part of the public interface: a change must be deliberate, and updated here. This also
# keeps MEDS-Extract's internal columns (e.g. `code_components`) out of the final shards.
DEMO_EVENT_COLUMNS = {
    "subject_id",
    "time",
    "code",
    "numeric_value",
    "text_value",
    "unit",
    "visit_occurrence_id",
    "link_id",
    # `<table>/<event>`: its first part is the OMOP table (there is no `table_name` column from 0.7.0).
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
    # A condition's status.
    "condition_status",
    # An observation's qualifier and a procedure's modifier.
    "qualifier",
    "modifier",
    # The event's visit_detail_id (null in the demo) and, on visit starts, the previous visit. The columns of
    # options that are off by default (`record_type`, `provider_specialty`, `episode_object`) are left out.
    "visit_detail_id",
    "preceding_visit_occurrence_id",
}


def assert_demo_cohort(
    cohort: Path, *, source_version: str, enriched: bool
) -> tuple[dict, pl.DataFrame]:
    """The checks every conversion of the demo passes: the PhysioNet download (`test_e2e`, on main only) and the
    checked-in demo resources (on every pull request), so a bug in them shows on pull requests too. The demo
    resources hold the download's 100 subjects.

    Args:
        cohort: The MEDS cohort directory the run wrote.
        source_version: The raw data's version in `dataset_version` (`0.9` for the download, `unknown` without).
        enriched: Whether the run included the `sumeds_enrich` stage.

    Returns:
        The cohort's `metadata/dataset.json` and its events, for the caller's own checks.
    """
    data_files = list((cohort / "data").rglob("*.parquet"))
    assert data_files, f"No data files found in {cohort / 'data'}"
    metadata = cohort / "metadata"
    for name in ("dataset.json", "codes.parquet", "subject_splits.parquet"):
        assert (metadata / name).exists(), f"{name} not found in {metadata}"
    # The spec deletes every stage's working output (pre-MEDS tables included) after a successful run.
    kept = {p.name for p in cohort.iterdir() if not p.name.startswith(".")}
    assert kept == {"data", "metadata"}, (
        f"Intermediate outputs left in {cohort}: {sorted(kept)}"
    )

    dataset = json.loads((metadata / "dataset.json").read_text())
    assert (dataset["etl_name"], dataset["etl_version"]) == ("OMOP_MEDS", __version__)
    assert dataset["dataset_version"] == f"{source_version}:{__version__}"
    if enriched:
        # Enriched, partially (packs unreachable, e.g. GitHub) or not at all (soft-failed): either way the run
        # succeeds and says so.
        assert dataset["sumeds_enrichment"]["rules"] == "OMOP"
    else:
        assert "sumeds_enrichment" not in dataset

    events = read_events(cohort)
    # The shards' own columns: `read_events` adds each event's table as `table_name`, which the data does not store.
    stored = set().union(*(pq.read_schema(fp).names for fp in data_files))
    # MEDS-Extract's internal `code_components` linkage column must not leak into the final shards.
    assert "code_components" not in stored
    assert stored == DEMO_EVENT_COLUMNS
    assert events["subject_id"].n_unique() == DEMO_N_SUBJECTS
    assert events["code"].null_count() == 0
    assert (
        events.filter(pl.col("code") == "MEDS_BIRTH")["subject_id"].n_unique()
        == DEMO_N_SUBJECTS
    )
    return dataset, events


@pytest.fixture(scope="module")
def local_demo_cohort(local_demo_run) -> Path:
    """The MEDS cohort of the ETL over the checked-in demo resources (`conftest.local_demo_run`, shared).

    The plain ETL output: tests/test_run_with_enrichment.py runs the suMEDS stage, offline.
    """
    return local_demo_run.out


@pytest.fixture(scope="module")
def local_demo_events(local_demo_cohort: Path) -> pl.DataFrame:
    return read_events(local_demo_cohort)


def test_local_e2e_demo_resources(local_demo_cohort: Path):
    """Run a local end-to-end smoke test against the checked-in demo resources."""
    # The demo input has no cdm_source or vocabulary table, so no release names the build.
    dataset, _ = assert_demo_cohort(
        local_demo_cohort, source_version="unknown", enriched=False
    )
    # The unit modifies the code (MEDS `code_modifier_columns`), so it is no longer an "other" extension column.
    assert dataset["code_modifier_columns"] == ["unit"]
    assert "unit" not in dataset["other_extension_columns"]
    settings = dataset["omop_meds"]
    assert settings["omop_meds_version"] == __version__
    assert settings["omop_version"] == "5.3"
    assert settings["prefer_source"] is False
    assert settings["join_on_visit"] is False
    assert (settings["limit_subjects"], settings["limit_subjects_seed"]) == (0, 0)
    assert settings["athena_fallback"] is False
    assert settings["meds_transforms_version"]
    assert not any(k.startswith("pre_meds_") for k in settings)
    # Every option is recorded, so a build can be traced to its settings; only batching and paths are not
    # (`pre_meds_*`, `athena_csv_dir`, recorded as `athena_fallback`, `reference_dataset`, as `reference` only with
    # one), and `tables_to_ignore` only as its
    # difference from the default. A new option that is not recorded fails here.
    options = {
        k
        for k in PRE_MEDS_DEFAULTS.keys() | CODES_METADATA_DEFAULTS.keys()
        if not k.startswith("pre_meds_")
        and k not in ("tables_to_ignore", "athena_csv_dir", "reference_dataset")
    }
    assert not options - settings.keys(), (
        f"options not in dataset.json: {options - settings.keys()}"
    )
    # The packaged spec's default split settings reach dataset.json in a real run (tests/test_stages.py sets
    # them by hand). Which tables were converted is checked by tests/test_spec_joins.py.
    assert settings["splits"] == {
        "split_fracs": {"train": 0.8, "tuning": 0.1, "held_out": 0.1},
        "seed": 1,
        "n_subjects_per_shard": 10_000,
        "external_splits": False,
    }
    # The demo has no concept_ancestor: its codes get no ancestors.
    assert settings["missing_vocabulary_tables"] == ["concept_ancestor"]
    for absent in (
        "tables_present_not_converted",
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


def _expected_fallback_observations() -> tuple[int, int]:
    """The fallback observation events the demo input gives, and how many of them have source concept 0.

    One per observation that names a concept but none in the concept table, counted once per distinct event:
    MEDS-Extract merges identical events (same subject, time, code, value, unit, visit, type and qualifier).
    """
    ids = ["observation_concept_id", "observation_source_concept_id"]
    concept_ids = pl.read_csv(DEMO_RESOURCES_DIR / "concept.csv")["concept_id"]
    observations = pl.read_csv(
        DEMO_RESOURCES_DIR / "observation.csv", infer_schema=False
    ).with_columns(pl.col(ids).cast(pl.Int64).fill_null(0))
    fallback = observations.filter(
        pl.all_horizontal(~pl.col(ids).is_in(concept_ids.implode())),
        pl.any_horizontal(pl.col(ids) != 0),
    ).unique(
        [
            "person_id",
            "observation_date",
            "observation_datetime",
            *ids,
            "value_as_number",
            "value_as_string",
            "value_as_concept_id",
            "unit_concept_id",
            "unit_source_value",
            "visit_occurrence_id",
            "visit_detail_id",
            "observation_type_concept_id",
            "qualifier_concept_id",
        ]
    )
    source_0 = fallback.filter(pl.col("observation_source_concept_id") == 0)
    return fallback.height, source_0.height


def test_local_e2e_demo_events(local_demo_events: pl.DataFrame):
    events = local_demo_events

    # No demo observation lacks a concept, so none is `UNK`.
    assert events.filter(pl.col("code") == "OMOP_observation//UNK").is_empty()
    fallback = events.filter(pl.col("code").str.starts_with(FALLBACK_OBSERVATION))
    source_0 = fallback.filter(pl.col("code").str.ends_with(",0")).height
    assert (fallback.height, source_0) == _expected_fallback_observations()
    assert source_0 > 0

    persons = pl.read_csv(DEMO_RESOURCES_DIR / "person.csv", infer_schema=False)
    expected_genders = {
        GENDER_CODES[concept]: n
        for concept, n in persons["gender_concept_id"].value_counts().iter_rows()
    }
    gender_events = events.filter(pl.col("code").str.starts_with("GENDER//"))
    assert dict(gender_events["code"].value_counts().iter_rows()) == expected_genders
    assert "GENDER//0" not in gender_events["code"]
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


#: The parent codes of the codes of `helpers.stage_demo_with_hierarchy`'s concepts, from their "Maps to" targets
#: (`omop_codes_metadata`) and their ancestors in the source's `concept_ancestor` (suMEDS, from the pre-MEDS
#: vocabulary): proper ancestors only, valid ones only (not the retired S4); a prefixed code (DRUG_ERA//) keeps
#: its concept's code and gets its ancestors. Two differ from giving each code only its own concept's ancestors:
#: the non-standard ICD10CM code, in no hierarchy itself, also gets the ancestors of the concept it maps to (S2),
#: and the pair that is each other's ancestor (X20, X21) is dropped as no hierarchy.
HIERARCHY_PARENTS = {
    "SNOMED//S2": ["SNOMED//S1", "SNOMED//S3"],
    "ICD10CM//I50.1": ["SNOMED//S1", "SNOMED//S2", "SNOMED//S3"],
    "SNOMED//X21": None,
    "RxNorm//R10": ["ATC//A11", "ATC//A12"],
    "DRUG_ERA//RxNorm//R10": ["ATC//A11", "ATC//A12", "RxNorm//R10"],
}


def test_local_e2e_demo_codes_get_their_ancestors_from_the_source_vocabulary(
    tmp_path: Path, local_demo_cohort: Path
):
    """The demo with a synthetic vocabulary hierarchy, converted by the spec with its suMEDS enrichment while the
    ontology packs cannot be read (`offline`, empty cache): each code, at its start and end, gets the parents of
    `HIERARCHY_PARENTS` from the source's own vocabulary; the demo's own codes keep theirs. dataset.json records a
    partial enrichment without the build's paths, which `suMEDS-enrich MEDS_ROOT` completes without that
    vocabulary (deleted with the intermediates)."""
    raw = stage_demo_with_hierarchy(tmp_path / "raw")
    out = tmp_path / "out"
    run_omop(
        out,
        raw,
        "overrides=['++stage_cfg.offline=true','++stage_cfg.drug_era=true']",
        env={"XDG_CACHE_HOME": str(tmp_path / "empty_cache")},
    )

    codes = pl.read_parquet(out / "metadata" / "codes.parquet")
    parents = dict(codes.select("code", pl.col("parent_codes").list.sort()).rows())
    for base, expected in HIERARCHY_PARENTS.items():
        for suffix in ("//start", "//end"):
            assert parents[base + suffix] == expected, base + suffix
    plain = dict(
        pl.read_parquet(local_demo_cohort / "metadata" / "codes.parquet")
        .select("code", pl.col("parent_codes").list.sort())
        .rows()
    )
    assert {c: parents[c] for c in plain} == plain
    dataset = json.loads((out / "metadata" / "dataset.json").read_text())
    record = dataset["sumeds_enrichment"]
    assert record["enriched"] and record["athena"] and record["status"] == "partial"
    sources = {name: s["status"] for name, s in record["sources"].items()}
    assert sources == {"athena": "applied", "rules": "applied", "packs": "failed"}
    assert record["retry"] == "suMEDS-enrich <MEDS_ROOT>"
    # suMEDS's packs error names the cache folder it looked in, but no path of the build.
    assert str(raw) not in json.dumps(dataset) and str(out) not in json.dumps(dataset)

    # Completed once the packs can be read: the pre-MEDS vocabulary is gone, and not needed.
    packs = {"ICD10CM": {"I50": None, "I50.1": "I50"}}
    source = write_ontology_source(tmp_path / "packs", packs)
    assert enrich_main([str(out), "--ontology-source", str(source)]) == 0
    dataset = json.loads((out / "metadata" / "dataset.json").read_text())
    assert dataset["sumeds_enrichment"]["status"] == "complete"
    codes = pl.read_parquet(out / "metadata" / "codes.parquet")
    parents = dict(codes.select("code", pl.col("parent_codes").list.sort()).rows())
    expected = ["ICD10CM//I50", *HIERARCHY_PARENTS["ICD10CM//I50.1"]]
    assert parents["ICD10CM//I50.1//start"] == expected


def test_local_e2e_demo_passes_the_postcheck(
    local_demo_cohort: Path, local_demo_events: pl.DataFrame
):
    """The timing rules the conversion promises hold on its output (`omop-meds-postcheck`, run after the fact on
    real builds). `billing_guard` needs the `record_type` column, off by default (see
    `test_record_type_leak_guard::test_the_postcheck_verifies_the_guard`)."""
    report = postcheck(local_demo_cohort, exact=True)
    assert failures(report) == []
    status = {c["id"]: c["status"] for c in report["checks"]}
    assert status["billing_guard"] == "skipped"
    assert status["context_at_anchor"] == "pass"
    assert report["profile"]["events"] == local_demo_events.height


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

    # The demo's PhysioNet download, as in the MEDS-Extract download log.
    assert_demo_cohort(cohort, source_version="0.9", enriched=True)
