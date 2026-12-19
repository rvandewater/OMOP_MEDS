# Athena fallback and suMEDS enrichment

`metadata/codes.parquet` describes every code from the source's own vocabulary tables (see
[How codes are built](../reference/codes.md#code-metadata)). Two optional steps fill what those tables lack:

| Step                                    | Fills                                                                                                                             | Needs                                                            | On by default |
| --------------------------------------- | --------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------- | ------------- |
| [Athena fallback](#athena-fallback)     | descriptions, "Maps to" parents and domain, class and standard flag of concepts missing from `concept`                            | a local Athena download                                          | no            |
| [suMEDS enrichment](#sumeds-enrichment) | every code's ancestors from the source's own `concept_ancestor`; official titles and vocabulary ancestors (ICD, LOINC) from packs | the source's `concept_ancestor`; internet once, or a cached pack | yes           |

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

Ancestors come from [suMEDS](https://github.com/rvandewater/SumMEDS) rather than from this ETL. The last
stage of the `OMOP` spec, suMEDS's `sumeds_enrich`, enriches `metadata/codes.parquet` in place with the rules this
package ships, [`src/OMOP_MEDS/sumeds_rules.yaml`](https://github.com/rvandewater/OMOP_MEDS/blob/main/src/OMOP_MEDS/sumeds_rules.yaml).
They are registered in suMEDS's `sumeds.rules` entry-point group as `OMOP`, so `--rules OMOP` works for any suMEDS
command. The file holds no rules: OMOP codes already are `vocabulary_id//concept_code`, which suMEDS reads without
one. suMEDS replaces `codes.parquet` only once the enriched table is complete, and it stays valid MEDS code
metadata.

### Ancestors from the source's own vocabulary

The spec gives suMEDS the source's own vocabulary as its Athena source (`athena_csv: ${output_dir}/omop_pre_meds`):
the `concept` and `concept_ancestor` tables `omop_pre_meds` copies from the input, of the vocabulary version the data
was mapped with. Every code whose concept is in the hierarchy gets the `vocabulary_id//concept_code` of all its
ancestors in [`concept_ancestor`](https://ohdsi.github.io/CommonDataModel/cdm54.html#concept_ancestor) (valid
concepts, `min_levels_of_separation` > 0) in `parent_codes`, after its "Maps to" parents: SNOMED conditions,
RxNorm drugs (with their ATC classes), LOINC measurements, ... A code built from a concept with a prefix or a
`//start`/`//end` suffix (e.g. `DRUG_ERA//RxNorm//1125315//start`) gets its concept's ancestors through its
"Maps to" parent. A non-standard code (e.g. ICD10CM), in no hierarchy itself, gets the ancestors of the concept it
maps to. Two concepts that are each other's ancestor are left out of the hierarchy.

The hierarchy can have tens of millions of rows: `omop_pre_meds` streams it to the pre-MEDS folder (three columns),
and suMEDS reads only the rows of the concepts of the data's codes. `parent_codes` holds every ancestor, so
`codes.parquet` is larger than without them. An instance without `concept_ancestor` gets no ancestors (it is
listed in `dataset.json` as `missing_vocabulary_tables`). To leave them out:
`"overrides=['++stage_cfg.athena_csv=null']"`.

These ancestors need no network: when the [ontology packs](#ontology-packs) cannot be read, suMEDS still adds
them, and records the enrichment as partial, to be completed later (see
[Was a build enriched?](#was-a-build-enriched)).

### Concepts missing from the instance

suMEDS only fills and appends, so a build can be enriched later from a full
[OHDSI Athena](https://athena.ohdsi.org) download (`CONCEPT.csv`, `CONCEPT_ANCESTOR.csv`), e.g. for concepts or a
hierarchy the instance does not ship:

```bash
suMEDS-enrich $MEDS_DIR --athena-csv /path/to/athena
```

Use the Athena release the data was mapped with (`vocabulary_version` in `dataset.json`).

### Ontology packs

suMEDS's ontology packs (versioned, pinned release: ICD-10-CM, ICD-10-PCS, ICD-9-CM, ICD-9 procedures, LOINC) are
fetched from GitHub on first use and cached.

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

??? info "Codes before 0.7.0"

    suMEDS matches code strings, which finds the right concept since 0.7.0, as every
    code built from a concept ends in its `concept_code`. Up to 0.6, drug exposures, eras, specimens, device
    exposure starts and observation periods ended in the `concept_id`, which matched a different concept: in
    Synthea27Nj, `RxNorm//1154062//start` (concept 1154062, a fentanyl patch) matched RxNorm code 1154062 (an
    aspirin / butalbital product). `athena_csv_dir` ([above](#athena-fallback)) looks codes up by `concept_id`.

### Was a build enriched?

Enrichment never fails the run (unless [`strict`](#turn-it-off-or-make-it-strict)). What it did is recorded in
`metadata/dataset.json`, as the `status` of its `sumeds_enrichment` block:

| `status`   | When                                                                                        | `codes.parquet`                                                                      | To finish it                                                             |
| ---------- | ------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------ | ------------------------------------------------------------------------ |
| `complete` | every source was read                                                                       | ancestors from the source's own vocabulary and from the packs, and the packs' titles | nothing                                                                  |
| `partial`  | the packs could not be read (no internet, or `offline` with an empty cache)                 | ancestors from the source's own vocabulary, without the packs' titles and ancestors  | [`suMEDS-enrich $MEDS_DIR`](#complete-a-partial-enrichment)              |
| `failed`   | enrichment failed otherwise, or the packs could not be read in a run with `athena_csv=null` | as the ETL wrote it, without the ancestors                                           | [`suMEDS-enrich $MEDS_DIR --athena-csv DIR`](#retry-a-failed-enrichment) |

```bash
python -c "import json, sys; print(json.load(open(sys.argv[1]))['sumeds_enrichment']['status'])" \
	$MEDS_DIR/metadata/dataset.json
```

`enriched` is `true` for a complete or partial enrichment, `false` for a failed one. A complete or partial record
lists each source in `sources`: `athena` (here the source's own vocabulary), `rules` and `packs`, each `applied` or
`failed` with a one-line `error`. A partial or failed record gives the command that finishes it, `retry`; a failed
one also has the `error`. The warning is written to `$MEDS_DIR/.logs/pipeline.log`, not to the console. Running
`meds-extract-run` again does not retry the enrichment (the stage is done); `suMEDS-enrich` does, with the rules
and options of the run, and updates `dataset.json` to match.

#### Complete a partial enrichment

Where the packs can be read (with internet, or with `--ontology-source`, see
[below](#sites-and-compute-nodes-without-internet)):

```bash
suMEDS-enrich $MEDS_DIR
```

It needs no Athena source: the ancestors from the source's own vocabulary are already in `codes.parquet`, and suMEDS
only adds to it, so the pre-MEDS folder, deleted after the run, is not needed. The packs add their titles and
ancestors, the record becomes `complete` and keeps the partial one in `history`. If the packs still cannot be
read, it exits with an error and leaves both files as they were. See the
[suMEDS guide](https://github.com/rvandewater/SumMEDS/blob/main/docs/usage.md#offline-builds-and-completing-enrichment-later).

#### Retry a failed enrichment

The run's Athena source, the source's own vocabulary, was in the pre-MEDS folder, which is deleted after the run
(its path is not recorded), so `suMEDS-enrich $MEDS_DIR` asks for it: pass `--athena-csv` with a folder holding
the source's `concept` and `concept_ancestor`. That can be the OMOP input itself (Parquet, CSV, gzipped CSV or
folders of shards; suMEDS finds the tables by name), the `omop_pre_meds` folder of a run with
`"overrides=['cleanup_intermediates=false']"`, or an Athena download. A run with `athena_csv=null` needs none.

### Turn it off, or make it strict

- **Without enrichment:** add `'skip_stages=[sumeds_enrich]'`. `suMEDS-enrich $MEDS_DIR --rules OMOP` enriches such
    a build later, with `--athena-csv` ([above](#retry-a-failed-enrichment)) for the ancestors from the source's
    own vocabulary.
- **Fail instead:** `"overrides=['++stage_cfg.strict=true']"` makes a failed enrichment fail the run, and packs
    that cannot be read as well, instead of giving a partial enrichment.
- **Only the source's own vocabulary, without packs:** `"overrides=['++stage_cfg.packs=false']"` needs no
    internet, and the enrichment is complete without them.

The options of the `sumeds_enrich` stage (`strict`, `offline`, `ontology_source`, `loinc_hierarchy`, ...) are those
of `suMEDS-enrich`, spelled with underscores; set them for one run with
`"overrides=['++stage_cfg.<option>=<value>']"`. See the
[suMEDS documentation](https://github.com/rvandewater/SumMEDS/blob/main/docs/usage.md#enrich-inside-a-meds-extract-etl).

### Sites and compute nodes without internet

suMEDS enrichment does not need an Athena download: its vocabulary data (ontology packs) comes from GitHub and is
cached. Without internet and without a cached pack, a build still gets the ancestors from the source's own
vocabulary, as a [partial enrichment](#complete-a-partial-enrichment) that `suMEDS-enrich $MEDS_DIR` completes
later on a machine with internet. To get the packs in the run itself on compute nodes without internet (e.g. HPC),
fill the pack cache on a machine with internet, such as a login node, with the same cache directory, then run
offline, so that nothing waits on the network:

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
