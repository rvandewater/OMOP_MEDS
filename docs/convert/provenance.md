# Provenance and versioning

A MEDS dataset should say what it was built from and how, so that a model trained on it can be traced and the build
repeated. OMOP_MEDS records that in `metadata/dataset.json`, the MEDS
[dataset metadata](https://github.com/Medical-Event-Data-Standard/meds#the-datasetmetadataschema-schema).

## Name and version a build

```bash
meds-extract-run spec=OMOP output_dir=$MEDS_DIR do_download=false input_dir=$OMOP_DIR \
	dataset_version=2026-01 "overrides=['etl_metadata.dataset_name=MY_OMOP_DATASET']"
```

| Field             | With the options above | Without them                                                                                                                                                                |
| ----------------- | ---------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `dataset_name`    | `MY_OMOP_DATASET`      | `OMOP`                                                                                                                                                                      |
| `dataset_version` | `2026-01`              | `<cdm_release_date>:<OMOP_MEDS version>` from the input's [`cdm_source`](https://ohdsi.github.io/CommonDataModel/cdm54.html#cdm_source), else `unknown:<OMOP_MEDS version>` |

Name the source release in `dataset_version` (an export date, a data freeze), so two builds of different exports
never share a version. A build from [your own copy of the spec](../tutorials/custom-config.md) names itself with
`etl.dataset_name` in the spec, and its version without `dataset_version=` is the spec's raw version alone (e.g.
`unknown`).

## What `dataset.json` records

`etl_name` is `OMOP_MEDS` and `etl_version` its version, and an `omop_meds` block records what built the dataset
beyond what the OMOP_MEDS version implies:

- every [`omop_pre_meds` option](../reference/options.md#omop_pre_meds), an empty one too, but the batching ones
    and the site config's path (`pre_meds_*`): `omop_version` (resolved), `prefer_source`,
    `midnight_is_unknown_time`, `visit_specialty`, `provider_specialty`, `record_type`, `billing_leak_guard`,
    `source_value_fallback`, `source_value_min_count`, `source_value_vocabularies`, `join_on_visit`,
    `limit_subjects`, `limit_subjects_seed`, `payer_plan_period`, `note_nlp`, `episode`, `condition_era`, `drug_era`
    and `dose_era`, with `tables_to_ignore` as its difference from
    the default (`tables_to_ignore_added`, `tables_to_ignore_removed`);
- the input's tables by name: `tables_converted` (those with a pre-MEDS config that the spec reads),
    `tables_present_not_converted` (those the spec does not read), `missing_vocabulary_tables`
    (without `concept_relationship`, codes have no "Maps to" parents, without `concept_ancestor` no ancestors);
- the source release, from [`cdm_source`](https://ohdsi.github.io/CommonDataModel/cdm54.html#cdm_source):
    `cdm_source_name`, `cdm_source_abbreviation`, `cdm_holder`, `source_release_date`, `cdm_release_date`,
    `cdm_version`, `cdm_release_identifier` (CDM 5.5) and `vocabulary_version` (else from the `vocabulary` table).
    `source_release_date` is the source's data cut-off: an event after it cannot be in the data, so a subject
    without an outcome by then is censored, not outcome-free. Of several `cdm_source` rows, the first is recorded;
    the free text (`source_description`) and references (`source_documentation_reference`, `cdm_etl_reference`,
    often site-internal URLs) are not;
- `cdm_metadata`: the rows of the [`metadata`](https://ohdsi.github.io/CommonDataModel/cdm54.html#metadata) table,
    where a site notes facts about the dataset such as date shifting, as `name`, `value_as_string`, `value_as_number`
    and `metadata_date` (strings, dates as `YYYY-MM-DD`). At most the first 20 rows are recorded, each value cut to
    500 characters, as the table can hold anything; concept IDs are left out;
- `known_at_visit_end`: with `billing_leak_guard` on, the rules it applied (see
    [Billing and discharge times](record-type.md#billing-and-discharge-times-billing_leak_guard));
- `datetime_cols`: per table, the [`start_datetime_cols` and `end_datetime_cols`](../reference/options.md#start-and-end-datetime-columns)
    a site pre-MEDS config set (only the tables and keys that are set);
- `placeholder_values`, `placeholder_ids` and `placeholder_cols` (per table): the
    [placeholders](../reference/options.md#placeholder-values-and-ids) a site pre-MEDS config set (only if set);
- `midnight_decisions`: with `midnight_is_unknown_time: auto`, the decision for each `<x>_datetime` column and type
    concept (see [Date-only and midnight times](times.md#midnight-times-midnight_is_unknown_time)); the decision
    with `type_concept_id` null is the column's, for every type concept without one of its own;
- `source_values_file`: with `source_value_fallback` (and `source_value_min_count` above 1), the file under
    `metadata/` that lists the source values the build kept, per table (`omop_meds/source_values.parquet`, columns
    `table` and `source_value`, no counts). They are the texts of the build's `OMOP_<table>_SOURCE//<text>` codes,
    each with at least `source_value_min_count` rows over the whole table, so protect the file like `codes.parquet`;
    with `limit_subjects` it may list values the sampled persons do not have;
- `reference`: with [`reference_dataset`](index.md#rebuild-with-the-settings-of-a-build), the build it took its
    settings from: the sha256 of its `dataset.json`, its `dataset_name`, `dataset_version` and
    `omop_meds_version`;
- `splits`: the split fractions, `seed`, `n_subjects_per_shard` and `external_splits` (whether external splits were
    given);
- `tables_passed_through`: the tables the spec reads that have no pre-MEDS config, written as read (such as
    [join targets](../tutorials/custom-config.md#extension-columns-from-other-tables-spec-joins));
- `spec_name`, `spec_distribution` and `spec_distribution_version`: the registered spec that built the dataset (its
    `MEDS_extract.pipelines` entry point, and the package providing it), unless the spec was given by path;
- `config_sha256`: a hash of the spec and the pre-MEDS configs used (with a site
    [`pre_meds_config`](../tutorials/custom-config.md#change-the-pre-meds-table-configs) layered over them);
    `custom_config: true` when the spec is not the packaged one, a site pre-MEDS config was given, or a packaged
    config differs from the installed wheel's; and `install: editable` (or `source`) for an install from a local
    checkout or VCS, whose edits cannot be verified;
- `omop_meds_version`, `meds_extract_version` and `meds_transforms_version`, and the
    [`omop_codes_metadata` options](../reference/options.md#omop_codes_metadata): `athena_fallback` (whether
    `athena_csv_dir` was set), `visit_specialty_on_all_events` and `visit_columns_on_all_events` (the columns every
    event of a visit got from its start event).

Paths and row counts are not recorded, nor are empty values other than options (e.g. no `tables_to_ignore_added`
when the default list is used, no `cdm_metadata` without a `metadata` table). suMEDS adds a `sumeds_enrichment` block:
its `status` (`complete`, `partial` when the ontology packs could not be read, or `failed`), the `sources` it applied,
and for an unfinished enrichment the `retry` command (see
[Was a build enriched?](code-metadata.md#was-a-build-enriched)).

??? example "`dataset.json` of the checked-in demo sample (versions and lists shortened)"

    ```json
    {
      "dataset_name": "OMOP",
      "dataset_version": "unknown:0.7.0",
      "etl_name": "OMOP_MEDS",
      "etl_version": "0.7.0",
      "meds_version": "0.4.1",
      "created_at": "2026-11-29T17:47:34.606210+00:00",
      "raw_source_id_columns": [
        "visit_occurrence_id",
        "link_id",
        "visit_detail_id",
        "preceding_visit_occurrence_id"
      ],
      "code_modifier_columns": [
        "unit"
      ],
      "other_extension_columns": [
        "source_block"
      ],
      "omop_meds": {
        "omop_meds_version": "0.7.0",
        "omop_version": "5.3",
        "prefer_source": false,
        "midnight_is_unknown_time": false,
        "visit_specialty": true,
        "provider_specialty": false,
        "record_type": false,
        "billing_leak_guard": true,
        "source_value_fallback": false,
        "source_value_min_count": 11,
        "source_value_vocabularies": {},
        "join_on_visit": false,
        "limit_subjects": 0,
        "limit_subjects_seed": 0,
        "payer_plan_period": false,
        "note_nlp": false,
        "episode": false,
        "condition_era": false,
        "drug_era": false,
        "dose_era": false,
        "tables_converted": [
          "death",
          "note",
          "observation",
          "person",
          "visit_occurrence"
        ],
        "missing_vocabulary_tables": [
          "concept_relationship",
          "concept_ancestor"
        ],
        "spec_name": "OMOP",
        "spec_distribution": "OMOP-MEDS",
        "spec_distribution_version": "0.7.0",
        "config_sha256": "...",
        "splits": {
          "split_fracs": {
            "train": 0.8,
            "tuning": 0.1,
            "held_out": 0.1
          },
          "seed": 1,
          "n_subjects_per_shard": 10000,
          "external_splits": false
        },
        "known_at_visit_end": {
          "type_concept_id": [
            32821,
            32823,
            32824,
            32810
          ],
          "condition_status_concept_id": [
            32896,
            32903,
            32909,
            32902
          ]
        },
        "meds_extract_version": "0.9.2",
        "meds_transforms_version": "0.7.3",
        "athena_fallback": false,
        "visit_specialty_on_all_events": false,
        "visit_columns_on_all_events": [],
        "columns_left_out": [
          "episode_object",
          "provider_specialty",
          "record_type"
        ]
      }
    }
    ```

## Reproduce a build

A build is reproducible from the same input, the versions in `dataset.json` and the recorded options. Pin the
versions when you install (`pip install OMOP_MEDS==<omop_meds_version>`, which pins compatible MEDS-Extract and
suMEDS ranges), and pass the same options. `custom_config: true` tells you the build used a modified spec or
pre-MEDS config; keep that config with the dataset, as `config_sha256` identifies it but cannot restore it.

The settings a build derives from its data, its `midnight_is_unknown_time: auto` decisions and the source values it
kept, depend on the whole input: to convert a subset or more data with them, build
[with the reference's settings](index.md#rebuild-with-the-settings-of-a-build) (`reference_dataset`).

!!! warning "What is not detected"

    The packaged configs count as custom when a file of the installed wheel differs from the hash the wheel
    recorded. An editable (`pip install -e`) or source install has no released hashes, so its edits are **not**
    flagged as `custom_config`; it is recorded as `install: editable` (or `source`) instead. See the
    [custom configs tutorial](../tutorials/custom-config.md#current-limitations).
