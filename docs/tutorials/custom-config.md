# Tutorial: custom configs for your site

Every OMOP export has its particularities: tables it does not fill, events you do not want, options that should
always be on. This tutorial makes your own copy of the ETL's spec, versions it, and runs it
([issue #4](https://github.com/rvandewater/OMOP_MEDS/issues/4)). Everything here works with the released package;
what does not work yet is listed under [Current limitations](#current-limitations).

**You will need** OMOP_MEDS [installed](../getting-started/install.md) and an OMOP export, or the
[demo sample](../getting-started/demo.md#without-a-download) to follow along.

## What you can change, and where

The ETL has two layers of configuration:

| Layer                                            | Decides                                                                                     | Where                                                                                                                                     | Customizable                            |
| ------------------------------------------------ | ------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------- |
| **The spec** (`event_configs.yaml`)              | which events each table gives, their codes, times and values; stage options; splits; naming | [`src/OMOP_MEDS/configs/event_configs.yaml`](https://github.com/rvandewater/OMOP_MEDS/blob/main/src/OMOP_MEDS/configs/event_configs.yaml) | **yes**: copy it, `spec=./my_spec.yaml` |
| **The pre-MEDS configs** (`omop_<version>.yaml`) | which columns of each OMOP table are kept, the concept joins, the note time resolver        | [`src/OMOP_MEDS/configs/pre_MEDS/`](https://github.com/rvandewater/OMOP_MEDS/tree/main/src/OMOP_MEDS/configs/pre_MEDS)                    | only in a fork or an editable install   |
| **The CDM schema** (`omop_schema`)               | which tables are read, and their column types                                               | [`omop_schema`](https://github.com/rvandewater/omop_schema)                                                                               | no                                      |

The spec is a [MEDS-Extract](https://github.com/mmcdermott/MEDS_extract) "MESSY" file. Its event blocks read the
*pre-MEDS* tables that the `omop_pre_meds` stage writes (concepts joined, times resolved), not your raw OMOP tables.
Its syntax is documented in [MEDS-Extract's event configuration guide](https://github.com/mmcdermott/MEDS_extract#-event-configuration-deep-dive),
and the OMOP spec's blocks in the [Event config reference](../reference/event-config.md).

## 1. Copy the spec

```bash
mkdir my_site && cd my_site
python -c "import shutil, OMOP_MEDS; shutil.copy(str(OMOP_MEDS.EVENT_CFG), 'my_spec.yaml')"
```

Keep `my_spec.yaml` in version control, next to the scripts that run it: it is part of how your dataset was built.

## 2. Name your dataset

A spec run by path has no registered name to fall back on, so it must name the dataset in its `etl:` block:

```yaml hl_lines="2"
etl:
  dataset_name: MY_SITE_OMOP
  n_subjects_per_shard: 10000
  # ...
```

Without it the run stops at once with: `The etl: block in .../my_spec.yaml omits dataset_name, which is only allowed when the spec is resolved via a registered MEDS_extract.pipelines entry-point name`. The
`etl_metadata.dataset_name` override of the registered spec does not help here.

The version comes from the copied `sources.dataset_version` (`unknown` for your data). Set it per run with
`dataset_version=`, or for good in the spec:

```yaml
sources:
  dataset_version:
    dataset: '1.0' # quote versions: YAML reads 1.0 as a number
    demo: '0.9'
```

If you delete the `sources:` block (you do not need it for local data), set `etl.raw_dataset_version` instead.

## 3. Run it

```bash
export OMOP_VERSION=5.4
meds-extract-run spec=./my_spec.yaml output_dir=$MEDS_DIR do_download=false input_dir=$OMOP_DIR
```

Write the `./`: a bare name (`spec=my_spec.yaml`) is looked up among the registered specs only, so a typo can never
pick up a stray file. `metadata/dataset.json` now has `dataset_name: MY_SITE_OMOP`, and
[`custom_config: true`](../convert/provenance.md) with a `config_sha256` of your spec.

## Recipes

Each recipe is an edit to `my_spec.yaml`. Try them on a [few persons](../convert/index.md#debug-on-a-few-persons-first)
first.

### Set stage options for good

Options you would otherwise pass as `++stage_cfg.<option>` overrides go on the stages in the `etl:` block. Every
option is listed in [Stage options](../reference/options.md):

```yaml
etl:
  dataset_name: MY_SITE_OMOP
  pre_stages:
    - omop_pre_meds:
        omop_version: '5.4'
        prefer_source: true
  post_stages:
    - omop_codes_metadata:
        athena_csv_dir: /path/to/athena
    - sumeds_enrich:
        rules: OMOP
        loinc_hierarchy: true
```

Keep `rules: OMOP` on `sumeds_enrich`: without it suMEDS does not use its vocabulary packs.

### Drop the note events

Delete the `note:` block, **and** remove `link_id` from `etl.raw_source_id_columns`:

```yaml
etl:
  raw_source_id_columns: [visit_occurrence_id] # was [visit_occurrence_id, link_id]
```

`link_id` only exists in the data through the note events. Without this change the run fails at its
`finalize_MEDS_metadata` stage, after the whole extraction, with
`raw_source_id_columns lists column(s) ['link_id'] that are not extension columns of the extracted data`.

### Drop the events of a table

Delete the table's block, e.g. `drug_era:`, `dose_era:` and `condition_era:` if you want only the events your source
recorded and not the eras the CDM derives from them. The `omop_pre_meds` stage still reads and writes the table (its
tables come from the pre-MEDS config), but no events are made from it.

### Change an event

Edit its fields. Values are [dftly](https://github.com/mmcdermott/MEDS_extract#-event-configuration-deep-dive)
expressions over the pre-MEDS columns: `$column`, `a ?? b` (a, else b), `f"...{$column}..."`. For example, keep a
drug's route and a condition's status as `text_value`:

```yaml hl_lines="4 8"
drug_exposure:
  drug_exposure:
    # code, time, numeric_value, ... as shipped
    text_value: $route_source_value
condition_occurrence:
  condition_occurrence:
    # code, time, ... as shipped
    text_value: $condition_status_source_value
```

An event can only read the columns its pre-MEDS table keeps. A column it does not have fails the run at the
`convert_to_parquet` stage, with an error that lists the columns the table has:
`.../omop_pre_meds/drug_exposure.parquet is missing requested column(s) ['route_source_valu']. It has: [...]`.

!!! tip "Keep the `?? 'UNK'` fallbacks in codes"

    A null part of an f-string code drops the whole event (MEDS-Extract ≥ 0.7), and the dropped rows are counted
    only in the stage logs. Coalesce every part, as the shipped spec does.

### Splits, shards and cleanup

```yaml
etl:
  dataset_name: MY_SITE_OMOP
  n_subjects_per_shard: 50000
  split_fracs: {train: 0.7, tuning: 0.15, held_out: 0.15}
  cleanup_intermediates: false # keep the pre-MEDS tables and every stage's output
```

See [Subject splits](../convert/splits.md) and [Large datasets](../convert/large-datasets.md).

### Ignore tables your site does not convert

`tables_to_ignore` on `omop_pre_meds` lists the CDM tables that are present but not converted, so that the log does
not warn about them. Setting it **replaces** the default list, so start from the default (in
[Stage options](../reference/options.md#omop_pre_meds)) and add yours:

```yaml
etl:
  pre_stages:
    - omop_pre_meds:
        tables_to_ignore: # the default list ...
          - note_nlp
          - fact_relationship
          - location
          - care_site
          - provider
          - payer_plan_period
          - cost
          - metadata
          - cdm_source
          - concept_class
          - cohort_definition
          - attribute_definition
          - vocabulary
          - concept_ancestor
          - concept_relationship
          - pack_content
          - concept_metadata
          - concept_relationship_metadata
          # ... and yours
          - episode
          - episode_event
```

It only silences the warning: a table with a pre-MEDS config is still converted. To drop a table's events, delete its
block from the spec ([above](#drop-the-events-of-a-table)).

## Change the pre-MEDS table configs

The pre-MEDS configs, `configs/pre_MEDS/omop_<version>.yaml`, are always read from the installed package
(`OMOP_MEDS.omop_versions.pre_meds_config_path`); a run cannot point at another copy. To keep another column, join
another concept, or change the [note time resolver](../convert/notes.md#leakage-safe-note-times), work on your own
fork:

```bash
git clone https://github.com/<you>/OMOP_MEDS && cd OMOP_MEDS
pip install -e .
# edit src/OMOP_MEDS/configs/pre_MEDS/omop_5.4.yaml, e.g. add "measurement_source_value" to measurement's
# output_data_cols, and make the same change in omop_5.3.yaml and omop_5.5.yaml where the CDM has the column
pytest tests/test_omop_versions.py
```

Each block's keys (`reference_cols`, `output_data_cols`, `concept_cols`, `concept_lookup_cols`,
`datetime_resolver`) are explained at the top of each file and in the [Stage options](../reference/options.md#pre-meds-table-configs)
reference. `tests/test_omop_versions.py` checks every configured column against the CDM, and that tables the CDM
left unchanged between versions are configured alike. Then use the new column in your spec as above.

If your change is useful beyond your site, please open a pull request.

## Current limitations

!!! warning "Current limitations ([issue #4](https://github.com/rvandewater/OMOP_MEDS/issues/4))"

    - **Pre-MEDS configs come from the package.** Changing which columns are kept needs a fork or an editable
        install, as above. There is no option to point a run at your own `omop_<version>.yaml` yet.
    - **An editable install is not flagged.** `custom_config` detects a changed pre-MEDS config by comparing it with
        the hashes the installed wheel recorded; an editable install records none, so its edits are not flagged in
        `dataset.json`. Record your fork's commit with the dataset yourself.
    - **A misspelled column in a pre-MEDS config silently drops data.** A listed column missing from the input is
        skipped without a warning. `tests/test_omop_versions.py` catches names that are not CDM fields, not columns
        your export lacks. (A misspelled column in the *spec* fails the run, see [above](#change-an-event).)
    - **Site-specific, non-CDM tables are not supported.** The tables read are those of the CDM version's schema; a
        spec block for another table fails with
        `The MESSY spec reads the table <table>, which pre-MEDS does not produce.` Extra columns of CDM tables work
        (see [Input files](../convert/input-formats.md#columns-and-types)).
    - **`tables_to_ignore` does not drop tables**, and setting it replaces the default list (see
        [above](#ignore-tables-your-site-does-not-convert)).
    - **`tables_converted` in `dataset.json` follows the pre-MEDS configs**, not your spec: a table whose block you
        deleted is still listed.
