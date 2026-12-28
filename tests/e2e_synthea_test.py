"""End-to-end run over OHDSI's Synthea27Nj sample, the OMOP 5.4 counterpart to the PhysioNet demo test.

The data is Synthea-generated (synthetic, no real patients): 28 subjects converted to OMOP CDM 5.4 by OHDSI and
published under Apache-2.0 in https://github.com/OHDSI/EunomiaDatasets. It is downloaded at test time (not
vendored), pinned to a commit and verified by SHA-256, so the expected counts below cannot drift with upstream.

Pull requests rely on this test rather than the PhysioNet one: GitHub serves the 3.4 MB archive in about a
second, whereas PhysioNet is slow and unreliable from CI runners. It also covers what the MIMIC-IV demo cannot:
the OMOP 5.4 schema, and DATE columns exported as midnight timestamps ("2005-05-07 00:00:00").
"""

import hashlib
import json
import os
import subprocess
import zipfile
from pathlib import Path

import polars as pl
import pyarrow.parquet as pq
import pytest
import requests
from meds import CodeMetadataSchema
from omop_run import run_omop

from OMOP_MEDS.postcheck import (
    STATIC_PREFIXES,
    failures,
    postcheck,
    read_events,
    untimed_events,
)

pytestmark = pytest.mark.synthea

SYNTHEA_ZIP_URL = (
    "https://raw.githubusercontent.com/OHDSI/EunomiaDatasets/"
    "ae167760e01dbfa1d5e3481c1f7f2aa054aff931/datasets/Synthea27Nj/Synthea27Nj_5.4.zip"
)
SYNTHEA_ZIP_SHA256 = "cdd3971be325e17b0e872bf4560711ab4c346917ecb079e2faf32badb55cb693"
CACHE_DIR_ENV_VAR = "SYNTHEA_OMOP_CACHE_DIR"
E2E_TIMEOUT_S = 10 * 60

N_SUBJECTS = 28
# The one deliberate whole-pipeline tripwire: the exact number of events of the pinned archive, so that any change
# to what the conversion emits, anywhere, shows here (other tests pin rules, and derive counts from their input).
# When a change is meant to alter the output, rerun `pytest -m synthea tests/e2e_synthea_test.py`, check that
# the difference is what the change intends, set the new count and add a line to its history below.
#
# Identical under MEDS-Extract 0.6.2 and 0.8.0 before visit_detail events (27_056), and 30_638 before the
# provider specialty of every visit and segment (2 x 1_791), and 34_220 before text lab results (two pairs of
# measurements of one code and time differ only in their verbatim result, so are no longer one row), and 34_222
# before drug refills and days supply (ten drug starts differ from another of one code and time only in those),
# and 35_883 before billing_leak_guard knew the retired type concepts: Synthea types its procedures, measurements
# and devices as Procedure Type "Outpatient detail - 1st position" (a claim line), so they move to their visit's
# end, where 65 of them become identical to another event of their code and are one row (procedure //end
# events move with their procedure).
# Including 3 DEATH_CAUSE// events (Synthea leaves admission source and discharge destination empty) and 1_648
# procedure //end events (every Synthea procedure has an end) before that merge.
N_EVENTS = 35_818
# Static demographics carry no timestamp; every other event must have one.
STATIC_CODE_PREFIXES = set(STATIC_PREFIXES)
EXPECTED_CODE_PREFIXES = {
    "LOINC",
    "SNOMED",
    "RxNorm",
    "Visit",
    "OMOP_observation_period",
    "CONDITION_ERA",
    "MEDS_BIRTH",
    "MEDS_DEATH",
    *STATIC_CODE_PREFIXES,
}


def _sha256(fp: Path) -> str:
    h = hashlib.sha256()
    with open(fp, "rb") as f:
        for block in iter(lambda: f.read(1 << 20), b""):
            h.update(block)
    return h.hexdigest()


def _synthea_zip() -> Path:
    """The pinned archive, from the cache dir if present and intact, otherwise downloaded into it."""
    cache_dir = Path(
        os.environ.get(
            CACHE_DIR_ENV_VAR, Path.home() / ".cache" / "OMOP_MEDS" / "test-data"
        )
    ).expanduser()
    cache_dir.mkdir(parents=True, exist_ok=True)
    zip_fp = cache_dir / f"Synthea27Nj_5.4-{SYNTHEA_ZIP_SHA256[:12]}.zip"
    if zip_fp.is_file() and _sha256(zip_fp) == SYNTHEA_ZIP_SHA256:
        return zip_fp

    part_fp = zip_fp.with_name(zip_fp.name + ".part")
    response = requests.get(SYNTHEA_ZIP_URL, timeout=(30, 60))
    response.raise_for_status()
    part_fp.write_bytes(response.content)
    if (actual := _sha256(part_fp)) != SYNTHEA_ZIP_SHA256:
        part_fp.unlink()
        raise AssertionError(
            f"{SYNTHEA_ZIP_URL} has SHA-256 {actual}, expected {SYNTHEA_ZIP_SHA256}"
        )
    part_fp.replace(zip_fp)
    return zip_fp


def _visits_by_code(raw_input_dir: Path) -> dict[str, int]:
    """The number of visits per `vocabulary_id//concept_code` of their `visit_concept_id` (Visit//IP, ...).

    Synthea's `visit_source_concept_id` is 0, so a source-only concept lookup would code every visit as
    `OMOP_visit_occurrence//UNK` instead.
    """
    visits = pl.read_csv(raw_input_dir / "visit_occurrence.csv", infer_schema=False)
    concept = pl.read_csv(raw_input_dir / "concept.csv", infer_schema=False)
    return dict(
        visits.join(concept, left_on="visit_concept_id", right_on="concept_id")
        .group_by(pl.concat_str("vocabulary_id", "concept_code", separator="//"))
        .len()
        .iter_rows()
    )


def _extract_tables(zip_fp: Path, raw_input_dir: Path) -> list[str]:
    """Extract the archive's CSVs flat, with the lowercase table names OMOP_MEDS looks up.

    The archive names its files in uppercase (`PERSON.csv`) and also ships macOS `__MACOSX/._*` resource
    forks, which are not tables. Writing by lowercased basename also keeps every file inside `raw_input_dir`.
    """
    raw_input_dir.mkdir(parents=True)
    tables = []
    with zipfile.ZipFile(zip_fp) as zf:
        for member in zf.infolist():
            name = Path(member.filename)
            if (
                member.is_dir()
                or "__MACOSX" in name.parts
                or name.name.startswith("._")
            ):
                continue
            (raw_input_dir / name.name.lower()).write_bytes(zf.read(member))
            tables.append(name.stem.lower())
    return sorted(tables)


# CDM 5.5 only adds optional fields to CDM 5.4, so a 5.4 export read as 5.5 must give the same events.
@pytest.mark.parametrize("omop_version", ["5.4", "5.5"])
def test_e2e_synthea(tmp_path: Path, omop_version: str):
    raw_input_dir = tmp_path / "raw_input"
    tables = _extract_tables(_synthea_zip(), raw_input_dir)
    assert {
        "person",
        "visit_occurrence",
        "condition_era",
        "measurement",
        "death",
        "concept",
    } <= set(tables)

    cohort = tmp_path / "MEDS_cohort"
    try:
        run_omop(
            cohort,
            raw_input_dir,
            "dataset_version=5.4",
            "overrides=['etl_metadata.dataset_name=SYNTHEA27NJ','++stage_cfg.condition_era=true']",
            env={"OMOP_VERSION": omop_version},
            timeout=E2E_TIMEOUT_S,
        )
    except subprocess.TimeoutExpired as e:
        pytest.fail(
            f"Command timed out after {E2E_TIMEOUT_S}s.\n"
            f"stdout:\n{e.stdout or ''}\nstderr:\n{e.stderr or ''}"
        )

    metadata = cohort / "metadata"
    for fname in ("dataset.json", "codes.parquet", "subject_splits.parquet"):
        assert (metadata / fname).is_file(), f"{fname} missing from {metadata}"
    dataset = json.loads((metadata / "dataset.json").read_text())
    assert dataset["dataset_name"] == "SYNTHEA27NJ"
    assert dataset["dataset_version"] == "5.4"
    # Enriched, or soft-failed (e.g. GitHub unreachable): either way the run succeeds and says so.
    assert dataset["sumeds_enrichment"]["rules"] == "OMOP"
    # Recorded by omop_codes_metadata and kept by sumeds_enrich, which runs after it.
    assert dataset["etl_name"] == "OMOP_MEDS"
    assert dataset["omop_meds"]["omop_version"] == omop_version

    events = read_events(cohort).with_columns(
        pl.col("code").str.split("//").list.first().alias("code_prefix")
    )

    assert events.height == N_EVENTS
    assert events["subject_id"].n_unique() == N_SUBJECTS
    visit_codes = dict(
        events.filter(pl.col("code").str.starts_with("Visit//"))
        .group_by("code")
        .len()
        .iter_rows()
    )
    visits_by_code = _visits_by_code(raw_input_dir)
    assert set(visits_by_code) == {"Visit//IP", "Visit//OP", "Visit//ER"}
    assert visit_codes == {
        f"{code}//{boundary}": n
        for code, n in visits_by_code.items()
        for boundary in ("start", "end")
    }
    # Drug and condition codes end in the concept_code (e.g. RxNorm's), never in the OMOP concept_id.
    concept = pl.read_csv(raw_input_dir / "concept.csv", infer_schema_length=0)
    vocabulary_codes = set(
        concept.select(pl.concat_str("vocabulary_id", "concept_code", separator="//"))
        .to_series()
        .to_list()
    )
    concept_codes = set(
        events.filter(
            pl.col("table_name").is_in(["drug_exposure", "drug_era", "condition_era"])
        )["code"]
        .str.replace(r"//(start|end)$", "")
        .str.replace(r"^(CONDITION|DRUG)_ERA//", "")
        .to_list()
    )
    assert concept_codes and concept_codes <= vocabulary_codes, sorted(
        concept_codes - vocabulary_codes
    )[:10]
    # Condition era codes carry the CONDITION_ERA prefix, so none equals a diagnosis code (#88). (Synthea27Nj's
    # drug_era and dose_era tables are empty.)
    codes_by_table = dict(
        events.group_by("table_name").agg(pl.col("code").unique()).iter_rows()
    )
    era_codes = set(codes_by_table["condition_era"])
    assert era_codes and all(c.startswith("CONDITION_ERA//") for c in era_codes)
    assert not era_codes & set(codes_by_table["condition_occurrence"])
    # Synthea writes one visit_detail segment per visit, coded like it but kept apart by the prefix.
    detail_codes = dict(
        events.filter(pl.col("code").str.starts_with("VISIT_DETAIL//"))
        .group_by("code")
        .len()
        .iter_rows()
    )
    assert detail_codes == {f"VISIT_DETAIL//{c}": n for c, n in visit_codes.items()}
    # Every Synthea visit and segment has a provider, all of one specialty (General Practice, as free text: its
    # specialty concept is not in Synthea's concept table).
    specialty = events.filter(pl.col("code").str.contains("SPECIALTY//"))
    n_visits = sum(visits_by_code.values())
    assert sorted(
        specialty.group_by(pl.col("code").str.extract(r"^(\w+?)//").alias("prefix"))
        .agg(pl.col("code").n_unique(), pl.len())
        .rows()
    ) == [("VISIT_DETAIL_SPECIALTY", 1, n_visits), ("VISIT_SPECIALTY", 1, n_visits)]
    prefixes = set(events["code_prefix"].unique().to_list())
    assert EXPECTED_CODE_PREFIXES <= prefixes, (
        f"missing: {EXPECTED_CODE_PREFIXES - prefixes}"
    )
    deaths = pl.read_csv(raw_input_dir / "death.csv", infer_schema=False)
    assert deaths.height > 0
    assert (
        events.filter(pl.col("code_prefix") == "MEDS_DEATH").height
        == deaths["person_id"].n_unique()
    )
    assert (
        events.filter(pl.col("code_prefix") == "MEDS_BIRTH")["subject_id"].n_unique()
        == N_SUBJECTS
    )
    # Only the static demographics are untimed (STATIC_CODE_PREFIXES), as the post-check checks real builds.
    assert untimed_events(events.lazy()).is_empty(), untimed_events(
        events.lazy()
    ).rows()

    # Synthea ships the concepts its tables use, so every code built from a concept is described. Only
    # literal codes, concepts missing from its concept table and the free-text specialty stay undescribed.
    codes_table = pq.read_table(metadata / "codes.parquet")
    CodeMetadataSchema.validate(codes_table)
    codes = pl.from_arrow(codes_table)
    assert set(codes["code"]) == set(events["code"])
    # Every code described by its concept also has the concept's domain and class.
    described = codes.filter(pl.col("description").is_not_null())
    assert described.select("domain_id", "concept_class_id").null_count().row(0) == (
        0,
        0,
    )
    undescribed = codes.filter(
        pl.col("description").is_null()
        & ~pl.col("code").str.contains("SPECIALTY//specialty_source_value//")
    ).explode("tables")
    assert set(undescribed["tables"]) <= {
        "person",
        "death",
        "observation_period",
    }, undescribed.group_by("tables").len().rows()

    # The timing rules the conversion promises hold on its output, as `omop-meds-postcheck` checks real builds.
    report = postcheck(cohort, exact=True)
    assert failures(report) == [], [
        c for c in report["checks"] if c["status"] == "fail"
    ]
    assert report["profile"]["events"] == N_EVENTS
