# How a run works

The ETL is one [MEDS-Extract](https://github.com/mmcdermott/MEDS_extract) spec, registered as `OMOP` (in the
`MEDS_extract.pipelines` entry-point group), so it runs with MEDS-Extract's own command,
`meds-extract-run spec=OMOP`. The run has three OMOP-specific steps around MEDS-Extract's canonical stages
([`src/OMOP_MEDS/stages.py`](../api/OMOP_MEDS/stages.md)), declared in the spec's `etl:` block
([`src/OMOP_MEDS/configs/event_configs.yaml`](event-config.md)):

```text
OMOP CDM tables ──> omop_pre_meds ──> MEDS-Extract canonical stages ──> omop_codes_metadata ──> sumeds_enrich ──> MEDS dataset
```

| #   | Stage                                                                                                                                                                                                     | From         | Writes                                                                                                                                                                                                  |
| --- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| 1   | `omop_pre_meds` (pre-stage)                                                                                                                                                                               | OMOP_MEDS    | the pre-MEDS tables in `$MEDS_DIR/omop_pre_meds`: every table joined to its concepts, times resolved, persons linked to their birth and death, plus the vocabulary tables the code metadata stage reads |
| 2   | `convert_to_parquet`, `split_and_shard_subjects`, `convert_to_subject_sharded`, `convert_to_MEDS_events`, `extract_code_metadata`, `merge_to_MEDS_cohort`, `finalize_MEDS_metadata`, `finalize_MEDS_data` | MEDS-Extract | `data/`, `metadata/dataset.json`, `metadata/subject_splits.parquet`                                                                                                                                     |
| 3   | `omop_codes_metadata` (post-stage)                                                                                                                                                                        | OMOP_MEDS    | `metadata/codes.parquet` from the source's own vocabulary tables ([details](codes.md#code-metadata)); the `omop_meds` block of `dataset.json` ([details](../convert/provenance.md))                     |
| 4   | `sumeds_enrich` (post-stage)                                                                                                                                                                              | suMEDS       | official vocabulary titles and ancestors in `codes.parquet`; `sumeds_enrichment` in `dataset.json` ([details](../convert/code-metadata.md#sumeds-enrichment))                                           |

Your OMOP data is never modified. MEDS-Extract reads the pre-MEDS tables instead of the raw tables, so every event
block of the spec reads a pre-MEDS table.

## One spec for every OMOP dataset

Every table the spec converts is written by `omop_pre_meds`, without rows when the input has none, so the one spec
fits every OMOP dataset. A dataset without notes therefore still has an (empty) `link_id` column, like one with
notes.

## Where things are written

| Path                           | Holds                                                             | Kept after success                       |
| ------------------------------ | ----------------------------------------------------------------- | ---------------------------------------- |
| `$MEDS_DIR/data/`, `metadata/` | the MEDS dataset                                                  | yes                                      |
| `$MEDS_DIR/.logs/`             | `pipeline.log` and one `.done` marker per finished stage          | yes                                      |
| `$MEDS_DIR/.meds_extract_run/` | the synthesized `pipeline.yaml`, Hydra logs, downloads by default | yes                                      |
| `$MEDS_DIR/<stage>/`           | each stage's working output, e.g. `omop_pre_meds/`                | no, unless `cleanup_intermediates=false` |

See [Intermediate outputs and resuming](../convert/index.md#intermediate-outputs-and-resuming).

## Processes and imports

MEDS-Transforms starts every stage as a `MEDS_transform-stage` process from `PATH`, so run `meds-extract-run` from
the activated environment this package is installed in. Every stage process imports `OMOP_MEDS.stages`, so its
top-level imports stay light; the pre-MEDS and code metadata code is imported when a stage runs. The two OMOP stages
run on worker 0 only; MEDS-Extract's stages can run on [several workers](../convert/large-datasets.md#parallel-workers).
