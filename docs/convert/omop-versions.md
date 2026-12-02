# OMOP CDM versions

OMOP_MEDS reads OMOP CDM [5.3](https://ohdsi.github.io/CommonDataModel/cdm53.html),
[5.4](https://ohdsi.github.io/CommonDataModel/cdm54.html) and [5.5](https://ohdsi.github.io/CommonDataModel/cdm55.html).
Tell it which one your export is:

=== "Environment variable"

    ```bash
    export OMOP_VERSION=5.4
    meds-extract-run spec=OMOP output_dir=$MEDS_DIR do_download=false input_dir=$OMOP_DIR
    ```

=== "Stage option"

    ```bash
    meds-extract-run spec=OMOP output_dir=$MEDS_DIR do_download=false input_dir=$OMOP_DIR \
    	"overrides=['++stage_cfg.omop_version=5.4']"
    ```

The stage option wins over `OMOP_VERSION`; without either, the input is read as **5.3**. A patch release such as
`5.4.2` counts as its minor version, and `v5.4` is accepted too. Any other version stops the run with
`Unsupported OMOP CDM version`.

!!! question "Which version is my export?"

    The [`cdm_source`](https://ohdsi.github.io/CommonDataModel/cdm54.html#cdm_source) table's `cdm_version` field
    names it, and OMOP_MEDS records it in [`dataset.json`](provenance.md). Field names tell them apart too: 5.4
    renamed `visit_occurrence.admitting_source_concept_id` to `admitted_from_concept_id` and
    `discharge_to_concept_id` to `discharged_to_concept_id`. A wrong version does not fail: configured columns the
    input lacks come out as nulls (see below).

## What the version changes

`OMOP_VERSION` picks the CDM tables and their schemas from [`omop_schema`](https://github.com/rvandewater/omop_schema),
and the pre-MEDS table config `src/OMOP_MEDS/configs/pre_MEDS/omop_<version>.yaml`. Each version's file is complete
on its own: it lists every table the ETL converts and the columns kept from it, under that version's CDM field
names, except that fields CDM 5.4 renamed go by their 5.4 names in every version. Settings that do not depend on
the version (subject and admission ID columns, input file types, NLP features, the
[`billing_leak_guard`](record-type.md#billing-and-discharge-times-billing_leak_guard) rules) are in
`configs/pre_MEDS/common.yaml`. The [event config](../reference/event-config.md)
is shared by all versions.

| From 5.3 to 5.4 ([changes](https://ohdsi.github.io/CommonDataModel/cdm54Changes.html))                             | What OMOP_MEDS does                                                                                                                            |
| ------------------------------------------------------------------------------------------------------------------ | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| `visit_occurrence` / `visit_detail` admission and discharge fields renamed                                         | renames 5.3 to 5.4 names; [admission and discharge events](visits.md#admission-source-and-discharge-destination)                               |
| `visit_detail_parent_id` became `parent_visit_detail_id`                                                           | renames 5.3 to the 5.4 name                                                                                                                    |
| `procedure_occurrence.procedure_end_date` / `_datetime`, `device_exposure` unit fields, `note.note_event_id` added | kept in the pre-MEDS output of 5.4 and 5.5; [procedure end events](../reference/codes.md#procedure-end)                                        |
| `episode` and `episode_event` tables added                                                                         | `episode` converted with [`episode=true`](optional-tables.md#episode-oncology-episodes-cdm-54) (off by default); `episode_event` not converted |

OMOP CDM 5.5 ([changes from 5.4](https://ohdsi.github.io/CommonDataModel/cdm55Changes.html)) only adds optional
fields and vocabulary-metadata tables, so a 5.4 export also converts as 5.5, to the same events. The pre-MEDS output
keeps the new `observation.value_as_date`, `observation.value_as_source_concept_id`,
`observation.unit_source_concept_id` and `specimen.visit_occurrence_id` / `visit_detail_id`. The event config is
shared by all versions, so no MEDS event field reads them yet. The new `pack_content`, `concept_metadata` and
`concept_relationship_metadata` tables are not converted.

## The same columns from every version

The [event config](../reference/event-config.md) is shared by all versions, so pre-MEDS gives it the same columns
whatever the version:

- **Renamed fields.** The `column_renames` of a table block in `omop_5.3.yaml` maps the CDM 5.3 names of the
    fields CDM 5.4 renamed (`visit_occurrence` and `visit_detail`) to their 5.4 names. Input columns are renamed
    before anything else, so the pre-MEDS output of a 5.3 export has `admitted_from_concept_id`, not
    `admitting_source_concept_id`, and the block lists the 5.4 names. A
    [site config](../reference/options.md#pre-meds-table-configs) block replacing such a table uses the 5.4 names
    too, and keeps the packaged `column_renames`.
- **Missing fields.** A configured column that is a CDM field of the version but missing from the input is added as
    nulls, typed as in the `omop_schema` schema, with a [warning](../reference/options.md#pre-meds-table-configs).
    A configured column that is no CDM field (except the known extension columns) is left out, with the same
    warning, so a misspelled column drops data.

## How the configs stay correct

`tests/test_omop_versions.py` checks every configured column against the `omop_schema` schemas (under its 5.4
name for a renamed field), which that package tests against the official CDM field lists. It also requires tables
the CDM left unchanged between versions to be configured identically, so a fix made in one version's file is made
in the others.

Earlier versions (5.2 and before) might work when read as 5.3, but are not tested. CDM
[6.0](https://ohdsi.github.io/CommonDataModel/cdm60.html) is not supported. Pull requests that add a
version are welcome: it needs a schema in `omop_schema` and a pre-MEDS config here.
