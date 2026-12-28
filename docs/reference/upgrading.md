# Upgrading

What changes when you upgrade, release by release, and what to do about it. A dataset built by one release is not
comparable to one built by another: rebuild both arms of a comparison with the same version
(`metadata/dataset.json` records it, see [Provenance](../convert/provenance.md)).

## Upgrading to the next release

### Event counts

- **Eras are off by default** ([#154](https://github.com/rvandewater/OMOP_MEDS/issues/154)): `condition_era`,
    `drug_era` and `dose_era` are converted only with the option of the same name
    (`'++stage_cfg.drug_era=true'`), so a default build has no `CONDITION_ERA//`, `DRUG_ERA//` and `DOSE_ERA//`
    events. An era's end tells that nothing recurred in the 30 days after it, and its start gets past
    `billing_leak_guard` (see [Eras](../convert/optional-tables.md#condition_era-drug_era-dose_era-eras)). For a build
    of 0.7 or 0.8, drop these codes from the input of your models and fit them again. Codes of 0.6 have no era prefix:
    build those again. A run with `reference_dataset` of an earlier build keeps the eras on.

### Configuration and commands

- **The post-check warns about eras**: `era_values` now warns when a build holds era events, not only when era starts
    carry a count.

## Upgrading to 0.8.0

### Event counts

- **Billing copies without a visit are dropped** ([#122](https://github.com/rvandewater/OMOP_MEDS/issues/122),
    [#129](https://github.com/rvandewater/OMOP_MEDS/pull/129)): `billing_leak_guard` now also drops a billing row
    without a visit when a billing row of the same table with a visit has the same person, time and code; before, the
    copy stayed on its original date (see [Copies without a visit](../convert/record-type.md#copies-without-a-visit)).
- **Visit specialty**: a provider whose `specialty_concept_id` is 0 now falls back to its `specialty_source_value`,
    or gets no specialty, instead of the code `VISIT_SPECIALTY//None//No matching concept`
    ([#130](https://github.com/rvandewater/OMOP_MEDS/pull/130)).

### Configuration and commands

- **The pre-MEDS `note` table no longer holds `note_text`** unless a site spec or the new
    [`note_text_output`](../convert/notes.md#note-text-note_text_output) (which writes it to `notes/`) read it; the
    MEDS data is unchanged.
- **`nlp_features` is removed** ([#116](https://github.com/rvandewater/OMOP_MEDS/issues/116),
    [#124](https://github.com/rvandewater/OMOP_MEDS/pull/124)): enabled, it broke the pre-MEDS step for every table,
    and no event read its columns. A site pre-MEDS config that still sets it runs, with a warning; remove the key.
- **`limit_subjects` takes a seeded sample** ([#131](https://github.com/rvandewater/OMOP_MEDS/pull/131)):
    `limit_subjects` now converts a seeded random sample of persons (`limit_subjects_seed`, default `0`) instead of
    the first N rows of `person`; set `limit_subjects_seed: null` for the old behaviour.
- **The post-check's `after_release` uses the export date**
    ([#135](https://github.com/rvandewater/OMOP_MEDS/pull/135)): the cut-off is `dataset_version` when it is a date
    (`YYYY-MM-DD`), else `cdm_source`'s release date, and events are counted after that date, per table and month, not
    after its year.
- **Large Parquet files are read in row ranges** ([#150](https://github.com/rvandewater/OMOP_MEDS/pull/150)): a
    batched table's file with more rows than `pre_meds_batch_input_rows`, a single-file table or a shard, is now read
    in ranges of that many rows instead of whole; its pre-MEDS output becomes a directory of parts. A single-file table
    whose Parquet footer is above 64 MB is first rewritten with larger row groups (`pre_meds_rewrite_large_footers`).
- **Code ancestors from the source's own vocabulary**: the spec's `sumeds_enrich` stage now reads the source's
    `concept` and `concept_ancestor` (`athena_csv`, the pre-MEDS folder), so `codes.parquet` lists every code's
    ancestors in `parent_codes` and is larger. An instance without `concept_ancestor` gets none (listed in
    `missing_vocabulary_tables`); enrich such a build later with an Athena download
    (see [Code metadata](../convert/code-metadata.md#concepts-missing-from-the-instance)). When the ontology packs
    cannot be read, the build keeps these ancestors and `sumeds_enrichment` records `"status": "partial"`, which
    `suMEDS-enrich $MEDS_DIR` [completes later](../convert/code-metadata.md#complete-a-partial-enrichment); before, the
    whole enrichment failed.
- **Kept source values under `metadata/`**: with `source_value_fallback`, a build writes the source values it kept to
    `metadata/omop_meds/source_values.parquet`, which [`reference_dataset`](../convert/index.md#rebuild-with-the-settings-of-a-build) reads.

## Upgrading to 0.7.0

0.7.0 changes codes, event times, values and the output's columns, so task definitions, predicates and models made
for a 0.6 build need checking. Every OMOP version (5.3, 5.4 and 5.5) is affected.

### Codes

- **Every code built from a concept ends in its `concept_code`**, never its `concept_id`
    ([#58](https://github.com/rvandewater/OMOP_MEDS/pull/58)): drug exposures, drug, condition and dose eras,
    specimens, device exposure starts and observation periods ended in the `concept_id` up to 0.6 (e.g.
    `RxNorm//6809//start`, not `RxNorm//1503297//start`). Device start codes now match their `//end` codes. See
    [How codes are built](codes.md#vocabulary_idconcept_code).
- **Notes are coded by their note class** (`note_class_concept_id`, LOINC), else their note type
    ([#58](https://github.com/rvandewater/OMOP_MEDS/pull/58)); they were coded by note type.
- **Era codes carry a prefix** ([#89](https://github.com/rvandewater/OMOP_MEDS/pull/89)):
    `CONDITION_ERA//<vocabulary_id>//<concept_code>//start`, `DRUG_ERA//...`, `DOSE_ERA//...`. A predicate for a
    diagnosis or a drug exposure (`SNOMED//44054006//start`) no longer also matches era starts and ends. See
    [Era prefixes](codes.md#era-prefixes-condition_era-drug_era-dose_era).
- **A concept missing from the `concept` table keeps its id** in a fallback code,
    `OMOP_<table>//<first column>:<id>[,<id>]`, instead of becoming `OMOP_<table>//UNK`
    ([#58](https://github.com/rvandewater/OMOP_MEDS/pull/58), [#74](https://github.com/rvandewater/OMOP_MEDS/pull/74));
    see [Fallbacks](codes.md#fallbacks-omop_table-and-unk).
- **Gender comes from the standard concept first** ([#70](https://github.com/rvandewater/OMOP_MEDS/pull/70)), so
    `GENDER//0` no longer appears for exports that leave the source concept 0; see
    [Person codes](codes.md#person-codes).
- **New events by default**, which add codes (and events) to every build whose export fills them:
    - `VISIT_DETAIL//<vocabulary_id>//<concept_code>//start` and `//end` for `visit_detail` segments (ICU stays,
        transfers) ([#57](https://github.com/rvandewater/OMOP_MEDS/pull/57));
    - `VISIT_SPECIALTY//...` and `VISIT_DETAIL_SPECIALTY//...` at a visit's or segment's start
        ([#65](https://github.com/rvandewater/OMOP_MEDS/pull/65); option `visit_specialty`);
    - `ADMITTED_FROM//...` at a visit's start and `DISCHARGED_TO//...` at its end (`VISIT_DETAIL_ADMITTED_FROM//...`,
        `VISIT_DETAIL_DISCHARGED_TO//...` for segments), `DEATH_CAUSE//...` at the death, and a procedure's `//end`
        at its end (CDM 5.4+) ([#100](https://github.com/rvandewater/OMOP_MEDS/pull/100)). The procedure itself keeps
        its code without `//start`; see [Procedure end](codes.md#procedure-end).
- **Opt-in, off by default** (no change unless turned on):
    - `source_value_fallback` codes a row with no concept at all by its source value,
        `OMOP_<table>_SOURCE//<text>`, instead of `OMOP_<table>//UNK`; a task that counted `UNK` codes must then
        count both ([#114](https://github.com/rvandewater/OMOP_MEDS/pull/114); see
        [Source values](codes.md#source-values-omop_table_source)). `source_value_vocabularies` looks such source
        values up in vocabularies a site declares (see
        [Source values in a site vocabulary](codes.md#source-values-in-a-site-vocabulary-source_value_vocabularies)).
        A site pre-MEDS config whose table blocks replace the packaged ones needs their new `source_value_cols`
        for these options to apply to them.
    - `payer_plan_period`, `note_nlp` and `episode` convert those tables as `PAYER//...`, `NOTE_NLP//...` and
        `EPISODE//...` events ([#99](https://github.com/rvandewater/OMOP_MEDS/pull/99); see
        [Payer periods, NLP terms and episodes](../convert/optional-tables.md)).

### Event times

- **Billing and discharge rows move to their visit's end** ([#104](https://github.com/rvandewater/OMOP_MEDS/pull/104)):
    `billing_leak_guard`, on by default, times every billing or claim row, and every discharge-type diagnosis, of a
    visit at `max(time, visit end)`, where 0.6 kept the source's time (often the visit's start). This is the
    largest change of 0.7.0 for tasks with windows inside a stay: those diagnoses now appear only at discharge (in
    the MIMIC-IV OMOP demo, every `diagnoses_icd` diagnosis moves). Event counts do not change. To keep the
    source's times, e.g. to reproduce a 0.6 build, turn it off and report that you did (`dataset.json` records it):

    ```bash
    meds-extract-run spec=OMOP ... "overrides=['++stage_cfg.billing_leak_guard=false']"
    ```

    See [Billing and discharge times](../convert/record-type.md#billing-and-discharge-times-billing_leak_guard).

- **Date-only times changed** ([#60](https://github.com/rvandewater/OMOP_MEDS/pull/60)), whatever the options:

    - a visit or `visit_detail` start without a time is at **00:00** on its date (it was 23:59:59);
    - era starts and ends, and observation-period ends, are at **23:59:59** on their date (they were at 00:00).

    See [Date-only and midnight times](../convert/times.md#unknown-times). The new
    [`midnight_is_unknown_time`](../convert/times.md#midnight-times-midnight_is_unknown_time) (default `false`, as in
    0.6) can also treat midnight-filled times as unknown.

- **A visit or `visit_detail` end before its start is corrected**
    ([#103](https://github.com/rvandewater/OMOP_MEDS/pull/103)): an end time before the start becomes the end of its
    date, an end date before the start date becomes the start. Tasks that end or trigger at discharge can change; see
    [Ends before their starts](../convert/times.md#ends-before-their-starts).

### Values

- **`unit` is a string**: the unit concept's `concept_code` (UCUM), else `unit_source_value`; it was the unit's
    `concept_id` ([#59](https://github.com/rvandewater/OMOP_MEDS/pull/59)).
- **Categorical results are `text_value`**: the value concept's name, for measurements and (after
    `value_as_string`) observations ([#59](https://github.com/rvandewater/OMOP_MEDS/pull/59)).
- **A measurement with neither a number nor a value concept** keeps its verbatim `value_source_value` as
    `text_value` ([#97](https://github.com/rvandewater/OMOP_MEDS/pull/97)).
- **A drug exposure's `//end` has its `stop_reason`** as `text_value`
    ([#97](https://github.com/rvandewater/OMOP_MEDS/pull/97)).
- **Condition and drug era counts are on the `//end` only** (`condition_occurrence_count`, `drug_exposure_count`),
    as they are known only when the era ends ([#107](https://github.com/rvandewater/OMOP_MEDS/pull/107)). Read them
    from the end.
- **A device exposure's `quantity` is on one event**, not both
    ([#111](https://github.com/rvandewater/OMOP_MEDS/pull/111)): on the `//end` when the exposure ends after it
    starts, else on the start. Sums over device quantities no longer count each exposure twice; see
    [Device exposures](../convert/values.md#device-exposures).

### Output columns and metadata

- **New extension columns** in `data/` (null where the export leaves them empty; see
    [Read the output](../getting-started/output.md)): `visit_specialty`
    ([#65](https://github.com/rvandewater/OMOP_MEDS/pull/65)); `value_operator`, `range_low`, `range_high`, `route`,
    `refills`, `days_supply` ([#97](https://github.com/rvandewater/OMOP_MEDS/pull/97)); `record_type`,
    `condition_status` ([#98](https://github.com/rvandewater/OMOP_MEDS/pull/98)); `episode_object`
    ([#99](https://github.com/rvandewater/OMOP_MEDS/pull/99)); `provider_specialty`, `visit_detail_id`,
    `preceding_visit_occurrence_id` ([#100](https://github.com/rvandewater/OMOP_MEDS/pull/100)); `qualifier`,
    `modifier` ([#112](https://github.com/rvandewater/OMOP_MEDS/pull/112)). A tool that expects the column set of a
    0.6 build drops them, or a site removes them from its own copy of the spec (see
    [Change an event](../tutorials/custom-config.md#change-an-event)).
- **Option columns only when their option is on**: `record_type` and `provider_specialty` are off by default (text
    columns on most events, they cost memory and time in MEDS-Extract's merge), and so is `episode_object` (with
    `episode`). The column of an option that is off is left out of `data/`, not written empty, and
    `dataset.json` names it in `omop_meds.columns_left_out`. Turn them on with
    `"overrides=['++stage_cfg.record_type=true','++stage_cfg.provider_specialty=true']"`. MEDS-Extract merges
    identical events, so events that differed only in these columns (the same code at the same time from two
    record types, providers or tables) are now one event: on EHRSHOT, 0.7% fewer events, 0.4% of them from
    `record_type`.
- **No `table_name` column**: an event's OMOP table is the first part of MEDS-Extract's `source_block`
    (`<table>/<event>`, e.g. `condition_occurrence/condition_end`), which every event already had; leaving the
    duplicate out saves memory and time in MEDS-Extract's merge. Birth and gender come from the `person` block
    (`person/birth`, `person/gender`) and deaths from the `death` block (`death/death`), the tables they are read
    from, instead of a combined `person_birth_death` block. An ACES predicate that filtered on `table_name` filters on
    `source_block` instead, e.g. `source_block: "^condition_occurrence/"`; a site's copy of the spec drops its
    `table_name:` lines and moves the `MEDS_BIRTH`, `GENDER` and `MEDS_DEATH` events the same way.
- **`codes.parquet` has one row per code** ([#56](https://github.com/rvandewater/OMOP_MEDS/pull/56)): `table_name` is
    replaced by `tables`, the sorted list of the tables the code comes from, and `occurrence_count` is summed over
    them.
- **`codes.parquet` has `domain_id`, `concept_class_id` and `standard_concept`** of each code's concept
    ([#96](https://github.com/rvandewater/OMOP_MEDS/pull/96)).
- **`dataset.json` names OMOP_MEDS as the ETL** ([#55](https://github.com/rvandewater/OMOP_MEDS/pull/55)):
    `etl_name` is `OMOP_MEDS` and `etl_version` its version, and an `omop_meds` block records the options, input
    tables, source release and versions. Without `dataset_version=`, the version is
    `<cdm_release_date>:<OMOP_MEDS version>` from the input's `cdm_source`, else `unknown:<OMOP_MEDS version>`. See
    [Provenance](../convert/provenance.md).
- **Every option is recorded in `dataset.json`**, an empty one too
    ([#114](https://github.com/rvandewater/OMOP_MEDS/pull/114)); the source release date and the CDM `metadata`
    table are recorded too ([#96](https://github.com/rvandewater/OMOP_MEDS/pull/96)).
- **`unit` is a MEDS code modifier** ([#106](https://github.com/rvandewater/OMOP_MEDS/pull/106)): `dataset.json`
    lists it in `code_modifier_columns`, no longer in `other_extension_columns`. The data is unchanged; see
    [Units](../getting-started/output.md#units-one-code-values-in-more-than-one-unit).
- **`raw_source_id_columns`** adds `visit_detail_id` and `preceding_visit_occurrence_id`
    ([#100](https://github.com/rvandewater/OMOP_MEDS/pull/100)).

### Configuration and commands

- **The `OMOP_MEDS` and `MEDS_extract-OMOP` commands are removed** (deprecated since 0.6.0). Run
    `meds-extract-run spec=OMOP`; the [table below](#from-the-omop_meds-runner) maps the old arguments.

- **`OMOP_MEDS.event_config` is removed.** Load the spec with `OmegaConf.load(OMOP_MEDS.EVENT_CFG)`.

- **Configuration mistakes fail fast** ([#86](https://github.com/rvandewater/OMOP_MEDS/pull/86)): a pre-MEDS block
    whose input table has none of its `reference_cols` or none of its `datetime_resolver` columns, and an
    `etl.raw_source_id_columns` (or other extension-column category) entry that no event emits, stop the run before
    it converts; configured columns the input lacks are named in a warning. See
    [Pre-MEDS table configs](options.md#pre-meds-table-configs).

- **`metadata_cols_to_drop` is removed** from `configs/pre_MEDS/common.yaml`
    ([#113](https://github.com/rvandewater/OMOP_MEDS/pull/113)). It dropped no column, so no output changes; each
    block's `output_data_cols` decides which columns are kept, as before. A site config that sets it still runs,
    with a warning: remove it. A top-level `output_data_cols` in a site config now fails the run: list the column in
    its table block's `output_data_cols` (see
    [Keep an extension column](../tutorials/custom-config.md#worked-example-keep-an-extension-column-on-measurement)).
    `OMOP_MEDS.pre_meds_utils.col_selector` is removed.

- **OMOP 5.3 visit columns go by their CDM 5.4 names** in the pre-MEDS tables
    ([#95](https://github.com/rvandewater/OMOP_MEDS/pull/95)), so the spec reads the same columns from every
    version; the input files keep their 5.3 names (`column_renames` in `omop_5.3.yaml`). A site pre-MEDS config or
    copy of the spec that names one of these columns must switch to the 5.4 name:

    | Table                                 | CDM 5.3 name (input)          | Pre-MEDS column (CDM 5.4 name) |
    | ------------------------------------- | ----------------------------- | ------------------------------ |
    | `visit_occurrence` and `visit_detail` | `admitting_source_concept_id` | `admitted_from_concept_id`     |
    | `visit_occurrence` and `visit_detail` | `admitting_source_value`      | `admitted_from_source_value`   |
    | `visit_occurrence` and `visit_detail` | `discharge_to_concept_id`     | `discharged_to_concept_id`     |
    | `visit_occurrence` and `visit_detail` | `discharge_to_source_value`   | `discharged_to_source_value`   |
    | `visit_detail`                        | `visit_detail_parent_id`      | `parent_visit_detail_id`       |

    See [OMOP CDM versions](../convert/omop-versions.md#the-same-columns-from-every-version).

- **New `omop_pre_meds` options**, all recorded in `dataset.json`: `visit_specialty` and `billing_leak_guard` (on
    by default), `provider_specialty`, `record_type`, `midnight_is_unknown_time`, `source_value_fallback`,
    `source_value_min_count`, `source_value_vocabularies`, `pre_meds_config`, `payer_plan_period`, `note_nlp` and
    `episode`; and `visit_specialty_on_all_events` of `omop_codes_metadata`. See [Stage options](options.md).
    `payer_plan_period` and `note_nlp` left the default `tables_to_ignore`: present but off, they are listed in
    `dataset.json` as `tables_present_not_converted`.

- **Polars 2.1 or later is required** ([#61](https://github.com/rvandewater/OMOP_MEDS/pull/61)): Polars 1.41 streams
    the `visit_detail` joins pathologically slowly.

## Upgrading to 0.6.0

### From the `OMOP_MEDS` runner

0.6.0 replaced the `OMOP_MEDS` runner with the MEDS-Extract spec `OMOP`; the `OMOP_MEDS` and `MEDS_extract-OMOP`
commands translated their arguments into `meds-extract-run spec=OMOP` until they were removed in 0.7.0. Translate an
old command by hand with this table. The output stays in `ROOT/MEDS_cohort`; the pre-MEDS tables move from
`ROOT/pre_MEDS` to `ROOT/MEDS_cohort/omop_pre_meds`, and are deleted after a successful run unless
`"overrides=['cleanup_intermediates=false']"`.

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

`OMOP_VERSION` is read as before. The recorded `dataset_version` no longer ends in `:OMOP_<version>`.

### From a single pre-MEDS config

`configs/pre_MEDS_minimal.yaml`, with its `5.3:` / `5.4:` blocks, and the unused `configs/pre_MEDS.yaml` were
replaced by one file per version. If you changed `pre_MEDS_minimal.yaml`, copy each table block into
`omop_<version>.yaml` without the version level, and the top-level settings into `common.yaml` (since 0.7.0, a
[site pre-MEDS config](../tutorials/custom-config.md#change-the-pre-meds-table-configs) is the better place for
them). In Python, `OMOP_MEDS.PRE_MEDS_CFG` became `OMOP_MEDS.omop_versions.pre_meds_config_path(version)`, and
`OMOP_MEDS.premeds_cfg` now holds only the shared settings.

The table lists in `configs/OMOP.yaml` (`OMOP_MEDS.OMOP_CFG`, `OMOP_MEDS.omop_cfg`) were replaced by the schemas'
`get_table_names()`, and `OMOP_MEDS.omop_versions.OMOPSchemaV55` by `omop_schema.schema.v5_5.OMOPSchemaV55`.

The OMOP 5.4 `visit_occurrence` and `visit_detail` blocks asked for `admitted_source_value` and
`admitted_source_concept_id` instead of the CDM 5.4 `admitted_from_source_value` and `admitted_from_concept_id`, so
pre-MEDS output from OMOP 5.4 data lacked them. They are now kept; no event read them in 0.6.0, so the MEDS events
were unchanged.

### From MEDS-Extract 0.6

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
