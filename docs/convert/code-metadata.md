# Athena fallback and suMEDS enrichment

`metadata/codes.parquet` describes every code from the source's own vocabulary tables (see
[How codes are built](../reference/codes.md#code-metadata)), including, when the input has a `concept_ancestor`
table, every code's ancestors in that hierarchy as parent codes (option `code_ancestors`, on by default). Two
optional steps fill what those tables lack:

| Step                                    | Fills                                                                                                  | Needs                           | On by default |
| --------------------------------------- | ------------------------------------------------------------------------------------------------------ | ------------------------------- | ------------- |
| [Athena fallback](#athena-fallback)     | descriptions, "Maps to" parents and domain, class and standard flag of concepts missing from `concept` | a local Athena download         | no            |
| [suMEDS enrichment](#sumeds-enrichment) | official titles and vocabulary ancestors (ICD, LOINC)                                                  | internet once, or a cached pack | yes           |

## Athena fallback

Concepts missing from the source's `concept` table (many OMOP extracts, including the MIMIC-IV demo, ship only a
subset) keep their `concept_id` but get no description. To fill those gaps, point the ETL at a local
[OHDSI Athena](https://athena.ohdsi.org) vocabulary download (the directory with `CONCEPT.csv` and
`CONCEPT_RELATIONSHIP.csv`):

```bash
meds-extract-run spec=OMOP output_dir=$MEDS_DIR do_download=false input_dir=$OMOP_DIR \
	"overrides=['++stage_cfg.athena_csv_dir=/path/to/athena']"
```

(`athena_csv_dir` is an option of the `omop_codes_metadata` stage, which writes `codes.parquet`.)

This only fills what is missing; values from the source tables are never changed, and the events are not touched.
Each code is looked up by its `concept_id`: descriptions come from Athena through
[suMEDS](https://github.com/rvandewater/SumMEDS) (valid concepts only), parent codes from the "Maps to"
relationships of the source, else of Athena. On the MIMIC-IV demo, this describes 7,987 of its 8,480 codes, which
the source tables leave undescribed. You bring your own Athena download: the ETL never ships vocabulary content, and
CPT4 names are only in an Athena export completed with a UMLS license (Athena's CPT4 utility and your UMLS API key).
Whether the fallback was used (never its path) is recorded in `dataset.json` as `athena_fallback`.

## suMEDS enrichment

Vocabulary ancestors come from [suMEDS](https://github.com/rvandewater/SumMEDS) rather than from this ETL. The last
stage of the `OMOP` spec, suMEDS's `sumeds_enrich`, enriches `metadata/codes.parquet` in place with the rules this
package ships, [`src/OMOP_MEDS/sumeds_rules.yaml`](https://github.com/rvandewater/OMOP_MEDS/blob/main/src/OMOP_MEDS/sumeds_rules.yaml).
They are registered in suMEDS's `sumeds.rules` entry-point group as `OMOP`, so `--rules OMOP` works for any suMEDS
command. The file holds no rules: OMOP codes already are `vocabulary_id//concept_code`, which suMEDS reads without
one. suMEDS replaces `codes.parquet` only once the enriched table is complete, and it stays valid MEDS code
metadata.

The vocabulary data comes from suMEDS's ontology packs (versioned, pinned release: ICD-10-CM, ICD-10-PCS, ICD-9-CM,
ICD-9 procedures, LOINC), fetched from GitHub on first use and cached; no Athena download is needed.

suMEDS validates every code that ends in a `concept_code` of a pack vocabulary. It adds the official title where
the code has none, and the code's vocabulary ancestors to `parent_codes`, after the "Maps to" parents from the ETL.
It also looks up those parents and appends their ancestors. Every added parent is named in `parent_names`, a map
from code to name. Nothing the ETL wrote is changed. A code of a concept missing from the `concept` table starts
with `OMOP_<table>//` and is never matched.

For OMOP data this mostly means the ancestors of the ICD-10-PCS and ICD-9 procedure codes of
`procedure_occurrence`; conditions, drugs and measurements are mostly SNOMED, RxNorm and LOINC, which the source
`concept` table already describes. On a credentialed OMOP CDM 5.4 extract, 4,396 of its 56,992 codes (3,682
ICD-10-PCS and 714 ICD-9 procedure codes) gained 23,491 parents. Synthea27Nj and the MIMIC-IV demo have no such
codes, so the packs add nothing to them, except LOINC Parts to 139 Synthea27Nj codes with `loinc_hierarchy`.

To also add the LOINC Parts of the LOINC multiaxial hierarchy as
parents of LOINC codes:

```bash
meds-extract-run spec=OMOP ... "overrides=['++stage_cfg.loinc_hierarchy=true']"
```

??? info "suMEDS's own Athena option, and codes before 0.7.0"

    suMEDS's own Athena option (`athena_csv`) would add Athena's `CONCEPT_ANCESTOR` ancestors for every vocabulary,
    but the spec does not set it. suMEDS matches code strings, which finds the right concept since 0.7.0, as every
    code built from a concept ends in its `concept_code`. Up to 0.6, drug exposures, eras, specimens, device
    exposure starts and observation periods ended in the `concept_id`, which matched a different concept: in
    Synthea27Nj, `RxNorm//1154062//start` (concept 1154062, a fentanyl patch) matched RxNorm code 1154062 (an
    aspirin / butalbital product). `athena_csv_dir` ([above](#athena-fallback)) looks codes up by `concept_id`.

### Was a build enriched?

Enrichment never fails the run: if it fails, for example on a hospital server without internet access,
`metadata/codes.parquet` stays as the ETL wrote it and the failure is recorded. Whether a build was enriched is
recorded in `metadata/dataset.json`:

```bash
python -c "import json, sys; print(json.load(open(sys.argv[1]))['sumeds_enrichment']['enriched'])" \
	$MEDS_DIR/metadata/dataset.json
```

(`true`, or `false` with the `error` and the `retry` command.) The warning is written to
`$MEDS_DIR/.logs/pipeline.log`, not to the console. Running `meds-extract-run` again does not retry a failed
enrichment (the stage is done); to enrich a build afterwards, with the rules and options of the run, and update
`dataset.json` to match:

```bash
suMEDS-enrich $MEDS_DIR
```

### Turn it off, or make it strict

- **Without enrichment:** add `'skip_stages=[sumeds_enrich]'`. `suMEDS-enrich $MEDS_DIR --rules OMOP` enriches such
    a build later.
- **Fail instead:** `"overrides=['++stage_cfg.strict=true']"` makes a failed enrichment fail the run.

The options of the `sumeds_enrich` stage (`strict`, `offline`, `ontology_source`, `loinc_hierarchy`, ...) are those
of `suMEDS-enrich`, spelled with underscores; set them for one run with
`"overrides=['++stage_cfg.<option>=<value>']"`. See the
[suMEDS documentation](https://github.com/rvandewater/SumMEDS/blob/main/docs/usage.md#enrich-inside-a-meds-extract-etl).

### Sites and compute nodes without internet

suMEDS enrichment does not need an Athena download: its vocabulary data (ontology packs) comes from GitHub and is
cached. On compute nodes without internet (e.g. HPC), fill the pack cache on a machine with internet, such as a login
node, with the same cache directory, then run offline, so that nothing waits on the network:

```bash
export XDG_CACHE_HOME=/shared/project/cache # the same on the login and the compute nodes
suMEDS-enrich --prefetch --rules OMOP # on the login node: downloads the pinned pack release (~30 MB)
meds-extract-run spec=OMOP output_dir=$MEDS_DIR do_download=false input_dir=$OMOP_DIR \
	"overrides=['++stage_cfg.offline=true']" # on a compute node
```

A server that never has internet can use a copy of the
[sumeds-ontologies](https://github.com/rvandewater/sumeds-ontologies) packs directory instead:
`SUMEDS_ONTOLOGY_SOURCE=/path/to/sumeds-ontologies/ontologies`, or
`suMEDS-enrich $MEDS_DIR --ontology-source /path/to/sumeds-ontologies/ontologies --offline` afterwards. See also the
suMEDS guide for [clusters without internet access on compute nodes](https://github.com/rvandewater/SumMEDS/blob/main/docs/usage.md#clusters-without-internet-access-on-compute-nodes).
