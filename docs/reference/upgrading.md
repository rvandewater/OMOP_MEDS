# Upgrading

## Codes changed in 0.7.0

Some codes are different from 0.6, so task definitions and predicates written for a 0.6 build need updating:

- Drug exposure and era codes end in the `concept_code`, not the `concept_id` (e.g. `RxNorm//6809//start`), like
    every other code built from a concept; see [How codes are built](codes.md#vocabulary_idconcept_code).
- Era codes carry a prefix: `CONDITION_ERA//<vocabulary_id>//<concept_code>//start`, `DRUG_ERA//...`,
    `DOSE_ERA//...` ([#88](https://github.com/rvandewater/OMOP_MEDS/issues/88)). A predicate for a diagnosis or a
    drug exposure (`SNOMED//44054006//start`) no longer also matches condition and drug era starts and ends, so it
    can match fewer events; the event counts of the ETL are unchanged. See
    [Era prefixes](codes.md#era-prefixes-condition_era-drug_era-dose_era).
- A concept missing from the `concept` table keeps its id in a fallback code
    (`OMOP_<table>//<column>:<id>,<id>`) instead of becoming `OMOP_<table>//UNK`; see
    [Fallbacks](codes.md#fallbacks-omop_table-and-unk).
- Gender comes from the standard concept first, so `GENDER//0` no longer appears for exports that leave the source
    concept 0; see [Person codes](codes.md#person-codes).
- Condition and drug era starts no longer carry the era's count (`condition_occurrence_count`,
    `drug_exposure_count`) as `numeric_value`: it is known only when the era ends, so it is on the `//end` event
    only. A task or model that read the count from an era start must read it from the end.
- A device exposure's `quantity` is the `numeric_value` of one event, not both
    ([#92](https://github.com/rvandewater/OMOP_MEDS/issues/92)): of the `//end` when the exposure ends after it
    starts (the number of devices used is known only then), else of the `//start`. Sums or counts over device
    quantities no longer count each exposure twice; a task or model that read the quantity from a device start must
    read it from the end. See [Device exposures](../convert/values.md#device-exposures).

## `metadata_cols_to_drop` removed

`configs/pre_MEDS/common.yaml` no longer has `metadata_cols_to_drop` (the patterns `(?i)xtn_`, `(?i)etl_`,
`(?i)air_`). It was meant to drop those columns when the input tables are read, but dropped none
([#87](https://github.com/rvandewater/OMOP_MEDS/issues/87)), so no output changes. The `output_data_cols` of each
table block decide which columns reach the pre-MEDS tables, as before; extension columns a config uses, such as the
notes' last-edit times, are kept, and those no config lists are left out.

- A site config ([`pre_meds_config`](options.md#omop_pre_meds)) that sets `metadata_cols_to_drop` still runs; the key
    is ignored with a warning. Remove it.
- A top-level `output_data_cols` in a site config now fails the run: it would have kept only the columns it was meant
    to drop. List each column in the `output_data_cols` of its table's block instead (see
    [Keep an extension column](../tutorials/custom-config.md#worked-example-keep-an-extension-column-on-measurement)).
- `OMOP_MEDS.pre_meds_utils.col_selector`, used only by this rule, is removed.

## New event columns in 0.7.0

The events have more extension columns than in 0.6 (see [MEDS output](../getting-started/output.md)): among them
`qualifier`, an observation's qualifier, and `modifier`, a procedure's modifier (on its start and `//end` events),
both as `vocabulary_id//concept_code`; see
[Qualifiers and modifiers](../convert/values.md#observation-qualifiers-and-procedure-modifiers). Codes, times and the
other columns are unchanged by them. A tool that expects the exact column set of a 0.6 build, or a site that does not
want a column, drops it, or removes it from its own copy of the spec (see
[Change an event](../tutorials/custom-config.md#change-an-event)).

## Source values instead of `UNK` (opt-in)

0.7.0 can code a row with no concept at all by its source value, `OMOP_<table>_SOURCE//<text>`, instead of
`OMOP_<table>//UNK` ([#90](https://github.com/rvandewater/OMOP_MEDS/issues/90)). It is off by default, so the
output does not change. Turned on (`source_value_fallback=true`), it changes the codes of those rows, and so the
count of the `OMOP_<table>//UNK` codes: a task or model that counted them must count both. See
[Source values](codes.md#source-values-omop_table_source). A site pre-MEDS config whose table blocks replace the
packaged ones needs the blocks' new `source_value_cols` for the option to apply to them.

Likewise opt-in, `source_value_vocabularies` looks the source values of such rows up as codes of vocabularies the
site declares per table (with their standard "Maps to" target), whether or not `source_value_fallback` is on; see
[Source values in a site vocabulary](codes.md#source-values-in-a-site-vocabulary-source_value_vocabularies). It
changes nothing unless set.

## From the `OMOP_MEDS` runner

The `OMOP_MEDS` and `MEDS_extract-OMOP` commands are deprecated and will be removed in 0.7.0. They now run
`meds-extract-run spec=OMOP` (and print the command), translating the arguments below. Their output stays in
`$ROOT_OUTPUT_DIR/MEDS_cohort`; the pre-MEDS tables move from `$ROOT_OUTPUT_DIR/pre_MEDS` to
`$ROOT_OUTPUT_DIR/MEDS_cohort/omop_pre_meds`, and are deleted after a successful run unless
`do_cleanup_intermediates=False`.

| `OMOP_MEDS` runner                                                                | `meds-extract-run spec=OMOP`                                                                          |
| --------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------- |
| `raw_input_dir=RAW root_output_dir=ROOT`                                          | `output_dir=ROOT/MEDS_cohort do_download=false input_dir=RAW`                                         |
| `do_download=True do_demo=True`                                                   | `dataset_key=demo` (data in `download_dest_dir=`)                                                     |
| `DATASET_NAME=...` (environment)                                                  | `"overrides=['etl_metadata.dataset_name=...']"`                                                       |
| `RAW_DATASET_VERSION=...` (environment)                                           | `dataset_version=...`                                                                                 |
| `++prefer_source=True`, `++limit_subjects=50`, `athena_csv_dir=...`, `pre_meds_*` | `"overrides=['++stage_cfg.prefer_source=true']"`, ...                                                 |
| `do_enrich=False`                                                                 | `'skip_stages=[sumeds_enrich]'`                                                                       |
| `'sumeds_args=[--strict]'`, `'sumeds_args=[--offline]'`                           | `"overrides=['++stage_cfg.strict=true']"`, `...offline=true`                                          |
| `N_WORKERS=8` (environment)                                                       | `stage_runner_fp=runner.yaml` (see [Parallel workers](../convert/large-datasets.md#parallel-workers)) |
| `N_SUBJECTS_PER_SHARD=100000` (environment)                                       | `"overrides=['++stage_cfg.n_subjects_per_shard=100000']"`                                             |
| `do_overwrite=True`                                                               | a new `output_dir`                                                                                    |
| `do_cleanup_intermediates=False` (now the default is to clean up)                 | `"overrides=['cleanup_intermediates=false']"`                                                         |

`OMOP_VERSION` is read as before. The recorded `dataset_version` no longer ends in `:OMOP_<version>`. The
translation is `OMOP_MEDS.__main__.translate` (see the [API reference](../api/OMOP_MEDS/cli.md)).

## From a single pre-MEDS config

`configs/pre_MEDS_minimal.yaml`, with its `5.3:` / `5.4:` blocks, and the unused `configs/pre_MEDS.yaml` were
replaced by one file per version. If you changed `pre_MEDS_minimal.yaml`, copy each table block into
`omop_<version>.yaml` without the version level, and the top-level settings into `common.yaml`. In Python,
`OMOP_MEDS.PRE_MEDS_CFG` became `OMOP_MEDS.omop_versions.pre_meds_config_path(version)`, and `OMOP_MEDS.premeds_cfg`
now holds only the shared settings.

The table lists in `configs/OMOP.yaml` (`OMOP_MEDS.OMOP_CFG`, `OMOP_MEDS.omop_cfg`) were replaced by the schemas'
`get_table_names()`, and `OMOP_MEDS.omop_versions.OMOPSchemaV55` by `omop_schema.schema.v5_5.OMOPSchemaV55`.

The OMOP 5.4 `visit_occurrence` and `visit_detail` blocks asked for `admitted_source_value` and
`admitted_source_concept_id` instead of the CDM 5.4 `admitted_from_source_value` and `admitted_from_concept_id`, so
pre-MEDS output from OMOP 5.4 data lacked them. They are now kept; no event reads them, so the MEDS events are
unchanged.

## OMOP 5.3 visit columns under their CDM 5.4 names

The pre-MEDS `visit_occurrence` and `visit_detail` tables of an OMOP 5.3 export now name the fields CDM 5.4 renamed
by their 5.4 names, like those of 5.4 and 5.5 exports, so the event config reads the same columns from every version
(see [OMOP CDM versions](../convert/omop-versions.md#the-same-columns-from-every-version)):

| Table                                 | CDM 5.3 name (input)          | Pre-MEDS column (CDM 5.4 name) |
| ------------------------------------- | ----------------------------- | ------------------------------ |
| `visit_occurrence` and `visit_detail` | `admitting_source_concept_id` | `admitted_from_concept_id`     |
| `visit_occurrence` and `visit_detail` | `admitting_source_value`      | `admitted_from_source_value`   |
| `visit_occurrence` and `visit_detail` | `discharge_to_concept_id`     | `discharged_to_concept_id`     |
| `visit_occurrence` and `visit_detail` | `discharge_to_source_value`   | `discharged_to_source_value`   |
| `visit_detail`                        | `visit_detail_parent_id`      | `parent_visit_detail_id`       |

The input files keep their CDM 5.3 names: `column_renames` in `omop_5.3.yaml` renames them when they are read. A
[site pre-MEDS config](../tutorials/custom-config.md#change-the-pre-meds-table-configs) or a copy of the spec that
names one of the old 5.3 columns of these tables (in `output_data_cols`, `concept_lookup_cols`, or an event's
`$column`) must switch to the 5.4 name; the old name is no longer a pre-MEDS column. The 5.3 `visit_occurrence`
block now also keeps `visit_concept_id` and `visit_source_concept_id`, as the 5.4 and 5.5 blocks do. No packaged
event read the renamed columns, so the MEDS events are unchanged.

## From MEDS-Extract 0.6

MEDS-Extract 0.7 changed the pipeline and event (MESSY) config formats. The configs shipped here are already ported,
and the output events are unchanged on the demo and Synthea test datasets. If you maintain a modified
`event_configs.yaml` or `ETL.yaml`, port it the same way:

- `subject_id_col: person_id` becomes `_defaults: {subject_id: $person_id}`.
- In `ETL.yaml`, `event_conversion_config_fp` becomes `MESSY_config_fp`, `shard_events` becomes
    `convert_to_parquet`, and `extract_code_metadata` must come before `merge_to_MEDS_cohort`.
- Pre-MEDS tables written in several batches (large `measurement` / `observation` / `note` tables) are now a
    `pre_MEDS/<table>/` directory of parts instead of `pre_MEDS/<table>.parquet/`, the layout MEDS-Extract 0.7+ reads.
    Older pre-MEDS output in the old layout is renamed automatically when the ETL resumes.
- A null component in an f-string code now drops the event instead of rendering as `UNK`. Coalesce every component
    to keep the old behaviour, e.g. `code: f"{$preferred_vocabulary_name ?? 'UNK'}//{$preferred_concept_name ?? 'UNK'}"`.
    Dropped rows are counted only in the stage logs under `$MEDS_DIR/convert_to_MEDS_events/.logs`.
- The first MEDS-Extract stage, `convert_to_parquet`, replaced `shard_events`, whose `row_chunksize` /
    `infer_schema_length` settings no longer exist; per-stage memory is bounded by the number of subjects per shard
    instead.
