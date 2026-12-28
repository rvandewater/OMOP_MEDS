# Stage options

Set an option for one run as an override, or for good in [your copy of the spec](../tutorials/custom-config.md#set-stage-options-for-good):

=== "One run"

    ```bash
    meds-extract-run spec=OMOP output_dir=$MEDS_DIR do_download=false input_dir=$OMOP_DIR \
    	"overrides=['++stage_cfg.limit_subjects=50','++stage_cfg.prefer_source=true']"
    ```

=== "In the spec"

    ```yaml
    etl:
      pre_stages:
        - omop_pre_meds:
            limit_subjects: 50
            prefer_source: true
    ```

## `omop_pre_meds`

Defaults are [`PRE_MEDS_DEFAULTS`](../api/OMOP_MEDS/stages.md#OMOP_MEDS.stages.PRE_MEDS_DEFAULTS) in `src/OMOP_MEDS/stages.py`. An unknown option
stops the stage with `Unknown pre-MEDS option(s)`.

| Option                      | Default   | Meaning                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                        |
| --------------------------- | --------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `omop_version`              | `null`    | the OMOP CDM version of the input (5.3, 5.4 or 5.5); `null` reads the `OMOP_VERSION` environment variable, else 5.3. See [OMOP CDM versions](../convert/omop-versions.md)                                                                                                                                                                                                                                                                                                                                                                                                                                                      |
| `prefer_source`             | `false`   | use the source concept rather than the standard concept of tables that have both. See [Standard or source concepts](../convert/concepts.md)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `source_value_fallback`     | `false`   | code a row with no concept at all (every concept column 0 or null) by its source value, `OMOP_<table>_SOURCE//<text>`, instead of `OMOP_<table>//UNK`. Source values are free text and may be sensitive. New in 0.7.0. See [Source values](codes.md#source-values-omop_table_source)                                                                                                                                                                                                                                                                                                                                           |
| `source_value_min_count`    | `11`      | with `source_value_fallback`, a source value that fewer rows without a concept have, over the whole table, stays `UNK` (`1`: use every value). New in 0.7.0. See [Source values](codes.md#source-values-omop_table_source)                                                                                                                                                                                                                                                                                                                                                                                                     |
| `source_value_vocabularies` | `{}`      | `{table: [vocabulary_id, ...]}`: a row with no concept at all whose source value is exactly the code of one concept of these vocabularies gets that concept, or, unless `prefer_source`, its one standard "Maps to" target; with or without `source_value_fallback`, before it. E.g. `"overrides=['++stage_cfg.source_value_vocabularies={procedure_occurrence:[SITE_PROC]}']"`. New in 0.7.0. See [Source values in a site vocabulary](codes.md#source-values-in-a-site-vocabulary-source_value_vocabularies)                                                                                                                 |
| `join_on_visit`             | `false`   | keep only persons with at least one visit; needs a `visit_occurrence` table                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                    |
| `visit_specialty`           | `true`    | give each visit and `visit_detail` segment its provider's specialty: a `VISIT_SPECIALTY//...` (`VISIT_DETAIL_SPECIALTY//...`) event and the `visit_specialty` column at its start. New in 0.7.0. See [Provider specialty](../convert/visits.md#provider-specialty)                                                                                                                                                                                                                                                                                                                                                             |
| `provider_specialty`        | `false`   | give the events of conditions, drugs, procedures, measurements, observations, devices and notes the specialty of their own provider in the `provider_specialty` column (off: no such column). New in 0.7.0. See [Provider specialty](../convert/visits.md#provider-specialty)                                                                                                                                                                                                                                                                                                                                                  |
| `midnight_is_unknown_time`  | `false`   | whether a `<x>_datetime` of exactly 00:00:00 is an unknown time: `false`, `true` or `auto` (decided per column and type concept, recorded in `dataset.json`). New in 0.7.0. See [Date-only and midnight times](../convert/times.md#midnight-times-midnight_is_unknown_time)                                                                                                                                                                                                                                                                                                                                                    |
| `record_type`               | `false`   | give every clinical event its row's type concept (`*_type_concept_id`: EHR, EHR billing record, claim, ...) in the `record_type` column (off: no such column). New in 0.7.0. See [Record type](../convert/record-type.md#record-type-record_type)                                                                                                                                                                                                                                                                                                                                                                              |
| `billing_leak_guard`        | `true`    | move the rows known only at their visit's end (billing and claim records, discharge diagnoses; `known_at_visit_end` in `configs/pre_MEDS/common.yaml`) to `max(time, visit end)`, so they do not leak into predictions during the stay, and drop such rows without a visit that copy one with a visit ([#122](https://github.com/rvandewater/OMOP_MEDS/issues/122)). New in 0.7.0. See [Billing and discharge times](../convert/record-type.md#billing-and-discharge-times-billing_leak_guard)                                                                                                                                 |
| `open_visit_known_at_end`   | `keep`    | with `billing_leak_guard`, a row it would move whose visit has no end (an admission still ongoing at export): `keep` leaves it at its time, often the visit's start, where it leaks during the stay; `query_time` (recommended) moves it to the time its table was queried from the source database (`query_time`, else the input's `_manifest.json`, else a date `dataset_version`), leak-free and without loss; `drop` leaves it out. Counted per table in the log and in `dataset.json` (`open_visits`). New in 0.8.0. See [Visits without an end](../convert/record-type.md#visits-without-an-end-open_visit_known_at_end) |
| `query_time`                | `null`    | when the input was queried from its source database: an ISO 8601 datetime in the data's local time, or `now`; `null` takes each table's `queried_until` from the export's `_manifest.json`, else a `dataset_version` that is a date (the end of that day). Read by `open_visit_known_at_end=query_time` and `open_visit_stale_days`. New in 0.8.0. See [Visits without an end](../convert/record-type.md#visits-without-an-end-open_visit_known_at_end)                                                                                                                                                                        |
| `open_visit_stale_days`     | `null`    | with `billing_leak_guard`, a visit without an end that started more than this many days before the query time is taken as missing its end: its rows known only at its end move to its last event (`null`: off). New in 0.8.0. See [Old visits without an end](../convert/record-type.md#old-visits-without-an-end-open_visit_stale_days)                                                                                                                                                                                                                                                                                       |
| `limit_subjects`            | `0`       | convert only N persons (0: all), for debugging: a random sample that `limit_subjects_seed` fixes, the same persons on every run of the same input. See [Debug on a few persons](../convert/index.md#debug-on-a-few-persons-first)                                                                                                                                                                                                                                                                                                                                                                                              |
| `limit_subjects_seed`       | `0`       | the seed of the `limit_subjects` sample (any integer); `null` keeps the first N rows of `person` in file order instead. New in 0.8.0. See [Debug on a few persons](../convert/index.md#debug-on-a-few-persons-first)                                                                                                                                                                                                                                                                                                                                                                                                           |
| `pre_meds_config`           | `null`    | a site pre-MEDS config (a YAML path) layered over the packaged one: each table block or shared setting it has replaces the packaged one. New in 0.7.0. See [Change the pre-MEDS table configs](../tutorials/custom-config.md#change-the-pre-meds-table-configs)                                                                                                                                                                                                                                                                                                                                                                |
| `tables_to_ignore`          | see below | CDM tables that are present but not converted, without a warning. Setting it replaces the list. It does not drop tables that are converted                                                                                                                                                                                                                                                                                                                                                                                                                                                                                     |
| `payer_plan_period`         | `false`   | convert health plan enrolment periods: `PAYER//...//start` and `...//end` events. Enrolment can be recorded retroactively. New in 0.7.0. See [Payer periods](../convert/optional-tables.md#payer_plan_period-health-plan-enrolment)                                                                                                                                                                                                                                                                                                                                                                                            |
| `note_nlp`                  | `false`   | convert NLP-extracted note terms: `NOTE_NLP//...` events at their note's leakage-safe time, never `nlp_date`; terms with `term_exists = 'N'` are dropped. Off because the terms depend on the NLP system and repeat coded data. New in 0.7.0. See [NLP terms](../convert/optional-tables.md#note_nlp-concepts-extracted-from-notes)                                                                                                                                                                                                                                                                                            |
| `episode`                   | `false`   | convert oncology episodes (CDM 5.4+): `EPISODE//...//start` and `...//end` events with an `episode_object` column. Abstracted after the fact. New in 0.7.0. See [Episodes](../convert/optional-tables.md#episode-oncology-episodes-cdm-54)                                                                                                                                                                                                                                                                                                                                                                                     |
| `condition_era`             | `false`   | convert condition eras: `CONDITION_ERA//...//start` and `...//end` events. Off because an era's end tells that nothing recurred in the 30 days after it. New in the release after 0.8.0; before, always converted. See [Eras](../convert/optional-tables.md#condition_era-drug_era-dose_era-eras)                                                                                                                                                                                                                                                                                                                              |
| `drug_era`                  | `false`   | convert drug eras: `DRUG_ERA//...//start` and `...//end` events. Off because an era's end tells that nothing recurred in the 30 days after it. New in the release after 0.8.0; before, always converted. See [Eras](../convert/optional-tables.md#condition_era-drug_era-dose_era-eras)                                                                                                                                                                                                                                                                                                                                        |
| `dose_era`                  | `false`   | convert dose eras: `DOSE_ERA//...//start` and `...//end` events. Off because an era's end tells that nothing recurred in the 30 days after it. New in the release after 0.8.0; before, always converted. See [Eras](../convert/optional-tables.md#condition_era-drug_era-dose_era-eras)                                                                                                                                                                                                                                                                                                                                        |
| `note_text_output`          | `false`   | write the note text to `notes/<split>/<shard>.parquet`, one row per note event of the data shard of the same name (`subject_id`, `time`, `link_id`, `code`, `note_title`, `note_text`). Off, the text is not even kept in the pre-MEDS note table. `notes/` holds identifying text. New in 0.8.0. See [Note text](../convert/notes.md#note-text-note_text_output)                                                                                                                                                                                                                                                              |
| `reference_dataset`         | `null`    | the `metadata/dataset.json` of an earlier build, to build with its settings: its options, its `midnight_is_unknown_time: auto` decisions and its kept source values, instead of deriving them from this input. Only the file's hash is recorded. New in 0.8.0. See [Rebuild with the settings of a build](../convert/index.md#rebuild-with-the-settings-of-a-build)                                                                                                                                                                                                                                                            |
| `reference_strict`          | `false`   | with `reference_dataset`, stop when the input's `vocabulary_version`, the configs' `config_sha256` or the OMOP_MEDS version differ from the reference's, or it recorded no kept source values; else warn. New in 0.8.0. See [Rebuild with the settings of a build](../convert/index.md#rebuild-with-the-settings-of-a-build)                                                                                                                                                                                                                                                                                                   |

The default `tables_to_ignore`: `fact_relationship`, `location`, `care_site`, `provider`, `cost`, `metadata`,
`cdm_source`, `concept_class`, `cohort_definition`, `attribute_definition`, `vocabulary`, `concept_ancestor`,
`concept_relationship`, `pack_content`, `concept_metadata`, `concept_relationship_metadata`. `payer_plan_period`,
`note_nlp`, `episode` and the three era tables are converted only with their option on; a present one that is off is logged, and listed in
`dataset.json` as not converted.

Batching options, for very large tables (see [Large datasets](../convert/large-datasets.md#batching-large-tables)):

| Option                            | Default                                      | Meaning                                        |
| --------------------------------- | -------------------------------------------- | ---------------------------------------------- |
| `pre_meds_chunked_tables`         | `[measurement, observation, note, note_nlp]` | tables eligible for batched processing         |
| `pre_meds_batching_row_threshold` | `10000000`                                   | row count above which a table is batched       |
| `pre_meds_batch_mode`             | `auto`                                       | `auto`, `per_shard`, `by_shards`, or `by_rows` |
| `pre_meds_batch_size_shards`      | `1`                                          | shards per batch in `by_shards` mode           |
| `pre_meds_batch_input_rows`       | `10000000`                                   | max rows per batch in `by_rows` mode           |
| `pre_meds_rewrite_large_footers`  | `true`                                       | rewrite single files with footers above 64 MB  |

## `omop_codes_metadata`

Defaults are [`CODES_METADATA_DEFAULTS`](../api/OMOP_MEDS/stages.md#OMOP_MEDS.stages.CODES_METADATA_DEFAULTS) in `src/OMOP_MEDS/stages.py`.

| Option                          | Default | Meaning                                                                                                                                                                                                                                                       |
| ------------------------------- | ------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `athena_csv_dir`                | `null`  | a local OHDSI Athena download (the directory with `CONCEPT.csv` and `CONCEPT_RELATIONSHIP.csv`), to fill descriptions and parents of concepts missing from the source's own concept table. See [Athena fallback](../convert/code-metadata.md#athena-fallback) |
| `visit_specialty_on_all_events` | `false` | also give every event with a `visit_occurrence_id` its visit's specialty in the `visit_specialty` column. New in 0.7.0. See [Provider specialty](../convert/visits.md#provider-specialty)                                                                     |
| `visit_columns_on_all_events`   | `[]`    | columns of the visit start event (e.g. a site's `dept_specialty`) to give every event of the visit too, like `visit_specialty_on_all_events`; columns no event has are skipped, with a warning. See [Visits](../convert/visits.md#provider-specialty)         |

## `sumeds_enrich`

The stage comes from [suMEDS](https://github.com/rvandewater/SumMEDS). Its options (`rules`, `strict`, `offline`,
`ontology_source`, `loinc_hierarchy`, ...) are those of `suMEDS-enrich`, spelled with underscores; see the
[suMEDS documentation](https://github.com/rvandewater/SumMEDS/blob/main/docs/usage.md#enrich-inside-a-meds-extract-etl)
and [suMEDS enrichment](../convert/code-metadata.md#sumeds-enrichment). The spec sets `rules: OMOP` and
`athena_csv: ${output_dir}/omop_pre_meds`, the source's own vocabulary (`concept`, `concept_ancestor`), from which
every code gets its ancestors; `"overrides=['++stage_cfg.athena_csv=null']"` leaves it out.

## MEDS-Extract and runner options

| Setting                                  | Where                                                                                          | Default                                    |
| ---------------------------------------- | ---------------------------------------------------------------------------------------------- | ------------------------------------------ |
| `dataset_version=`                       | `meds-extract-run` argument                                                                    | see [Provenance](../convert/provenance.md) |
| `etl_metadata.dataset_name`              | override (registered spec), `etl.dataset_name` (own spec)                                      | `OMOP`                                     |
| `cleanup_intermediates`                  | override, or `etl.cleanup_intermediates`                                                       | `true` in the spec                         |
| `n_subjects_per_shard`                   | `++stage_cfg.n_subjects_per_shard` override, or `etl:`                                         | `10000`                                    |
| `split_fracs`, `external_splits_json_fp` | `etl:` block of your spec                                                                      | 80/10/10, none                             |
| `seed`                                   | `"overrides=['seed=7']"`                                                                       | `1`                                        |
| `skip_stages=[...]`                      | `meds-extract-run` argument; e.g. `[sumeds_enrich]`                                            | none                                       |
| `stage_runner_fp=`                       | `meds-extract-run` argument; [parallel workers](../convert/large-datasets.md#parallel-workers) | none                                       |

See the [MEDS-Extract documentation](https://meds-extract.readthedocs.io/en/latest/) for the rest.

## Pre-MEDS table configs

`configs/pre_MEDS/omop_<version>.yaml` has one block per OMOP table, with these keys
(`OMOP_MEDS.omop_versions.TABLE_BLOCK_KEYS`; any other key fails loudly):

| Key                       | Meaning                                                                                                                                                                                                                                                              |
| ------------------------- | -------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `reference_cols`          | concept ID columns joined to the `concept` table to build the event code. List the mapped `*_concept_id` before its `*_source_concept_id`: the first is preferred, unless `prefer_source`                                                                            |
| `output_data_cols`        | columns kept in the pre-MEDS output. A listed CDM column missing from the input is added as nulls, any other is left out, with a warning (below), so use the CDM field names                                                                                         |
| `concept_cols`            | columns kept from the concept join                                                                                                                                                                                                                                   |
| `concept_lookup_cols`     | `<x>_concept_id: concept_code \| concept_name \| code`; adds that field of the concept as `<x>_concept_code` or `<x>_concept_name` (null for concept 0 or a concept missing from the vocabulary), or with `code` the concept as a code, `<x>_code` (below)           |
| `source_value_cols`       | the `<x>_source_value` column that codes a row with no concept at all when [`source_value_fallback`](#omop_pre_meds) is on, as `OMOP_<table>_SOURCE//<text>` (see [Source values](codes.md#source-values-omop_table_source)); the first of several with text is used |
| `datetime_resolver`       | builds `preferred_time` from a primary and an optional later (last-edit) timestamp; see [Notes](../convert/notes.md#leakage-safe-note-times)                                                                                                                         |
| `column_renames`          | `<CDM 5.3 name>: <CDM 5.4 name>` of the fields CDM 5.4 renamed (`omop_5.3.yaml` only); input columns are renamed first, so the other keys use the 5.4 names                                                                                                          |
| `start_datetime_cols`     | ordered `*_datetime` columns (e.g. site extensions) the table's `<x>_start_datetime` is taken from: the first non-null of them, else the CDM column. Unset in the packaged configs; see [below](#start-and-end-datetime-columns)                                     |
| `end_datetime_cols`       | the same for `<x>_end_datetime`                                                                                                                                                                                                                                      |
| `milestone_datetime_cols` | `*_datetime` columns (e.g. site extensions) a site spec emits as events of their own, each nulled where it precedes the row's start. Unset in the packaged configs; see [below](#milestone-datetime-columns)                                                         |
| `placeholder_cols`        | columns (e.g. site extensions) whose [placeholder values](#placeholder-values-and-ids) are nulled; listed columns are kept. Unset in the packaged configs                                                                                                            |

`code` is how a concept other than the row's own becomes part of an event code or an extension column. `<x>_code`
is the concept's `vocabulary_id//concept_code` (from the dataset's `concept` table); else the row's non-empty
`<x>_source_value` as `<x>_source_value//<text>`; else, for a non-zero concept ID missing from the `concept` table,
`concept_id//<id>`; else null (concept 0 or null). `<x>_code_concept_id` is the concept in the first case, and links
a code built from `<x>_code` (e.g. `code: f"DEATH_CAUSE//{$cause_code}"`) to its concept in `codes.parquet`
(`OMOP_MEDS.pre_meds_utils.join_concept_lookups`). The admission source, discharge destination and cause of death
codes are built this way (see [Visits](../convert/visits.md#admission-source-and-discharge-destination)).

Before it converts any table, `omop_pre_meds` checks each block against the columns of the input table as read. A
configured CDM column the input lacks is added to the pre-MEDS table as nulls of its CDM type, so every OMOP version
gives the event config the same columns; any other configured column the input lacks is left out. One warning per
table names the table, the columns, the OMOP version and the config file:

```text
The input observation table lacks columns that omop_5.3.yaml configures for OMOP 5.3. CDM 5.3 column(s)
['unit_source_value'] are added to its pre-MEDS table as nulls: the export may be of another CDM version, or
incomplete. ['value_as_numbr'] are not CDM 5.3 fields of observation and are left out of its pre-MEDS table: they
may be misspelled.
```

The extension columns that only some exports have (`OMOP_MEDS.omop_versions.EXTENSION_COLUMNS`, such as the notes'
last-edit times, and the columns `note_nlp` gets from its parent note) are left out without a warning. An input table with none of a block's `reference_cols`, or none of its
`datetime_resolver` columns, fails the run instead, as no event of the table would get its concept or its time.

### Start and end datetime columns

`start_datetime_cols` and `end_datetime_cols` let a site time a table's intervals from columns of its own, such as
check-in and check-out times when the CDM `visit_start_datetime` and `visit_end_datetime` are date-only
(`OMOP_MEDS.pre_meds_utils.take_datetime_cols`). They apply to a table whose CDM table has one `*_start_datetime`
(`*_end_datetime`) column, such as `visit_occurrence`, `visit_detail`, `condition_occurrence` or `drug_exposure`:

- Listing a column is enough: every input column is read, and the chosen time is written to the CDM column. Add a
    listed column to `output_data_cols` only if your spec reads it itself.
- Listed columns must be named `*_datetime`, so that [`midnight_is_unknown_time`](../convert/times.md) treats them as
    every datetime column: `true` nulls their midnights, `auto` judges each column on its own. A nulled listed time
    passes to the next column, then to the CDM one.
- Where a listed column gives the time, `<x>_start_date` (`<x>_end_date`) becomes its date, so the date fallbacks
    of the spec (`?? $visit_start_date`) and the correction below see the date of the time used.
- The times are taken before the [end-before-start correction](../convert/times.md#ends-before-their-starts) of
    visits and visit segments, and the visit ends `billing_leak_guard` moves rows to are the taken ones.

A table with either key gets string columns naming where each final time came from, for a site spec to read:
`<x>_start_datetime_source` (`<x>_end_datetime_source`) holds the listed column that gave it, the CDM column, or
`date` (no time, an unknown midnight included). Visits and visit segments get both whichever key is set, as a custom
start changes which ends the correction moves, and their end's source also says what the correction did:
`end_of_date` or `moved_to_start` (`OMOP_MEDS.pre_meds_utils.datetime_sources`). Without the keys, no column is
added. `dataset.json` records the lists set, per table, as `datetime_cols`; see
[the worked example](../tutorials/custom-config.md#where-each-visit-time-came-from) for a spec that uses them.

The pre-check reads the packaged configs, so its counts do not reflect these columns.

### Milestone datetime columns

`milestone_datetime_cols` lists other times of a row that a site spec turns into events of their own, such as a
visit's check-out, discharge or ED departure ([example](../tutorials/custom-config.md#worked-example-visit-milestones-as-events-of-their-own)).
Such an event at a time before its visit starts would reveal the stay's outcome or length at admission, so
`omop_pre_meds` cleans the listed columns (`OMOP_MEDS.pre_meds_utils.null_milestones_before_start`). They apply to
the tables `start_datetime_cols` applies to:

- A listed time before the row's start is a data error, treated as unknown: it is nulled, so it gives no event
    (MEDS-Extract drops rows without a time, with a warning). The start is the final one, after
    `start_datetime_cols` and the end-before-start correction: `<x>_start_datetime`, else `<x>_start_date` at 00:00
    for visits and visit segments, at 23:59:59 for other tables, as their start events are timed. The log counts
    the nulled times per column.
- A time at or after the start is kept, also after the row's end: later is no leak.
- Listed columns must be named `*_datetime`; [`midnight_is_unknown_time`](../convert/times.md) treats them as every
    datetime column (`true` nulls their midnights, `auto` judges each column on its own). A milestone has no date
    to fall back to, so an unknown midnight gives no event either.
- Listing a column is enough: it is kept in the pre-MEDS output as a datetime. A listed column the input lacks is
    left out with a warning, and a spec reading it then fails.

### Placeholder values and IDs

Exports often fill a missing text with a placeholder (`''`, `UNKNOWN`, `No matching concept`, or a site's own
`*`-prefixed labels), and point a row without a provider or care site at a dummy row with ID 0. Turned into codes
or columns, these become categories: a `VISIT_SPECIALTY//specialty_source_value//UNKNOWN` event, or a department
"unknown" that a selection by department then matches. A site config can declare them, at its top level (nothing is
a placeholder by default, `OMOP_MEDS.omop_versions.placeholder_settings`):

```yaml title="site_pre_meds.yaml"
placeholder_values: ['', UNKNOWN, No matching concept]
placeholder_ids: [0]
visit_occurrence:
  # reference_cols, output_data_cols, ... as packaged
  placeholder_cols: [xtn_hospital_service]
```

- `placeholder_values`: texts that mean "no value". A value is one when, with surrounding whitespace removed, it
    equals a listed text exactly (case-sensitive: list `UNKNOWN` and `Unknown` for both; `''` also matches blanks).
    It is nulled in the provider specialty (`specialty_source_value` and the specialty concept's code, so the
    visit gets no [`VISIT_SPECIALTY` event or `visit_specialty`](../convert/visits.md#provider-specialty)), in the
    text columns of the `provider` and `care_site` tables (the visits' `care_site_name`, and these tables as written
    for [spec joins](../tutorials/custom-config.md#extension-columns-from-other-tables-spec-joins)), and in the
    columns a table block lists as `placeholder_cols`.
- `placeholder_ids`: provider and care site IDs that mean "no row". The `provider` and `care_site` rows with such
    an ID are left out, so a visit naming one gets no specialty and no care site values, and a spec join on it
    gets nulls. The visit's own `provider_id` and `care_site_id` are kept.
- `placeholder_cols` (a table block key): listing a column is enough, it is kept in the pre-MEDS output. Its
    placeholders are nulled before the table is converted (`OMOP_MEDS.pre_meds_utils.null_placeholders`).

The log counts the values and rows nulled per table and column, and `dataset.json` records the settings that are set
(`placeholder_values`, `placeholder_ids`, and `placeholder_cols` per table). The pre-check reads the packaged
configs, so its counts do not reflect these settings.

`configs/pre_MEDS/common.yaml` holds the settings shared by every version: `subject_id` (`person_id`),
`admission_id` (`visit_occurrence_id`), `raw_data_extensions`, and the `known_at_visit_end` rules of
`billing_leak_guard`. A site file given as [`pre_meds_config`](#omop_pre_meds) may replace table blocks and the
last setting, and set [`placeholder_values` and `placeholder_ids`](#placeholder-values-and-ids)
(`OMOP_MEDS.omop_versions.load_pre_meds_config`).

Every column of an input table is read, extension columns (`xtn_`, `etl_`, ...) included; only the columns its
block's `output_data_cols` lists reach the pre-MEDS table. There is no setting that keeps or drops columns for every
table at once: a top-level `output_data_cols` fails the run, and `metadata_cols_to_drop`, which never dropped a
column, is ignored with a warning (see [Upgrading](upgrading.md#configuration-and-commands)).
