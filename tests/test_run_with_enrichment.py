"""`meds-extract-run spec=OMOP` ends with suMEDS enrichment of codes.parquet (the `sumeds_enrich` stage), offline.

suMEDS's `EnrichmentContract` (`sumeds.testing.contracts`) holds the tests every ETL that enriches with suMEDS
shares: the ETL runs over the synthetic demo resources without the stage (`skip_stages=[sumeds_enrich]`) and with
it; the enriched code metadata adds to the plain one without changing it, and `metadata/dataset.json` records it;
a failed enrichment keeps the plain output and can be retried with `suMEDS-enrich`; `strict` fails the run; and
`offline` reads only the cache. The tests below add what is particular to OMOP.

The ontology source is a tiny pack repository in suMEDS's `sumeds-ontologies/0.1` layout, built by the contract
from `packs`, so the test reads nothing over the network and does not depend on the published packs. The demo
resources hold no ICD or LOINC codes, so the packs cover two of their local MIMIC-IV vocabularies instead, with
made-up titles and parents. suMEDS reads `vocabulary_id//concept_code` codes the same way for every vocabulary.

The contract is about pack enrichment, without an Athena source, so its runs leave out the spec's `athena_csv` (the
source's own vocabulary); `e2e_demo_test.py` tests the ancestors from it.
"""

from pathlib import Path

import polars as pl
import pyarrow.parquet as pq
import pytest
from helpers import stage_local_demo_omop, writable_copy
from sumeds.cli import enrich_main
from sumeds.testing.contracts import EnrichmentContract


class TestEnrichment(EnrichmentContract):
    rules_name = "OMOP"
    # vocabulary -> code -> parent (None for a root). The chart codes are described by the demo's concept table;
    # RACE//2000001401 already has the parent mimiciv_per_ethnicity//UNKNOWN.
    packs = {
        "mimiciv_meas_chart": {
            "PAIN": None,
            "223781": "PAIN",
            "223791": "PAIN",
            "223794": "PAIN",
        },
        "mimiciv_per_ethnicity": {"ANY": None, "UNKNOWN": "ANY", "OTHER": "ANY"},
    }
    expected_parents = {
        "mimiciv_meas_chart//223791": ["mimiciv_meas_chart//PAIN"],
        # Matched through its existing parent reference, whose ancestors are appended after it.
        "RACE//2000001401": [
            "mimiciv_per_ethnicity//UNKNOWN",
            "mimiciv_per_ethnicity//ANY",
        ],
    }
    # A code of a vocabulary without a pack.
    unenriched_codes = ["mimiciv_meas_chart//225059"]

    @classmethod
    def run_etl(cls, output_dir: Path, raw_dir: Path, *args: str, **kwargs) -> Path:
        """The contract's run, without the spec's Athena source: in the contract's own `overrides=[...]`, or in
        one of its own (`meds-extract-run` takes one `overrides` argument)."""
        no_athena = "'++stage_cfg.athena_csv=null'"
        overrides = [a for a in args if a.startswith("overrides=[")]
        if overrides:
            args = tuple(
                a.replace("overrides=[", f"overrides=[{no_athena},", 1)
                if a == overrides[0]
                else a
                for a in args
            )
        else:
            args = (*args, f"overrides=[{no_athena}]")
        return super().run_etl(output_dir, raw_dir, *args, **kwargs)

    @pytest.fixture(scope="class")
    @classmethod
    def raw_dir(cls, tmp_path_factory) -> Path:
        return stage_local_demo_omop(tmp_path_factory.mktemp("raw") / "raw_input")

    @pytest.fixture(scope="class")
    @classmethod
    def plain_output(cls, local_demo_run) -> Path:
        """The contract's plain ETL (`skip_stages=[sumeds_enrich]` over `raw_dir`'s demo resources): shared."""
        return local_demo_run.out

    def test_enrichment_extends_exactly_the_pack_codes_and_keeps_the_omop_columns(
        self, plain_output: Path, enriched_output: Path
    ):
        """Keyed by code: one row per code, whichever OMOP tables it comes from."""

        def rows(output: Path) -> dict[str, dict]:
            table = pq.read_table(output / "metadata" / "codes.parquet")
            return {r["code"]: r for r in table.to_pylist()}

        plain, enriched = rows(plain_output), rows(enriched_output)
        assert enriched.keys() == plain.keys()
        extended = set()
        for key, before in plain.items():
            after = enriched[key]
            if len(after["parent_codes"] or []) > len(before["parent_codes"] or []):
                extended.add(key)
            for column in ("tables", "occurrence_count", "concept_id", "vocabulary_id"):
                assert after[column] == before[column], (key, column)
        # Exactly the codes of the packs: the chart codes, and the RACE codes whose parent is in a pack.
        assert extended == {
            "mimiciv_meas_chart//223781",
            "mimiciv_meas_chart//223791",
            "mimiciv_meas_chart//223794",
            "RACE//2000001401",
            "RACE//2000001402",
        }

    def test_skipped_enrichment_is_enriched_later_with_the_rules(
        self,
        tmp_path: Path,
        plain_output: Path,
        enriched_output: Path,
        ontology_source: Path,
    ):
        """Without a record in dataset.json, `suMEDS-enrich OUTPUT_DIR` needs the rules."""
        root = writable_copy(plain_output, tmp_path / "plain")
        retry = [
            str(root),
            "--rules",
            "OMOP",
            "--ontology-source",
            str(ontology_source),
        ]
        assert enrich_main(retry) == 0

        enriched = pl.read_parquet(root / "metadata" / "codes.parquet").sort("code")
        assert enriched.equals(
            pl.read_parquet(enriched_output / "metadata" / "codes.parquet").sort("code")
        )
