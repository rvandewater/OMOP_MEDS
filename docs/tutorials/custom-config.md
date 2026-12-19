# Tutorial: custom configs for your site

Every OMOP export has its particularities: tables it does not fill, events you do not want, options that should
always be on. This tutorial makes your own copy of the ETL's spec, versions it, and runs it
([issue #4](https://github.com/rvandewater/OMOP_MEDS/issues/4)). [Spec joins](#extension-columns-from-other-tables-spec-joins),
the [site pre-MEDS config](#change-the-pre-meds-table-configs) and the recorded
[site spec](#a-private-versioned-site-config) are new in 0.7.0; what does not work yet is listed under
[Current limitations](#current-limitations).

**You will need** OMOP_MEDS [installed](../getting-started/install.md) and an OMOP export, or the
[demo sample](../getting-started/demo.md#without-a-download) to follow along.

## What you can change, and where

The ETL has two layers of configuration:

| Layer                                            | Decides                                                                                     | Where                                                                                                                                     | Customizable                            |
| ------------------------------------------------ | ------------------------------------------------------------------------------------------- | ----------------------------------------------------------------------------------------------------------------------------------------- | --------------------------------------- |
| **The spec** (`event_configs.yaml`)              | which events each table gives, their codes, times and values; stage options; splits; naming | [`src/OMOP_MEDS/configs/event_configs.yaml`](https://github.com/rvandewater/OMOP_MEDS/blob/main/src/OMOP_MEDS/configs/event_configs.yaml) | **yes**: copy it, `spec=./my_spec.yaml` |
| **The pre-MEDS configs** (`omop_<version>.yaml`) | which columns of each OMOP table are kept, the concept joins, the note time resolver        | [`src/OMOP_MEDS/configs/pre_MEDS/`](https://github.com/rvandewater/OMOP_MEDS/tree/main/src/OMOP_MEDS/configs/pre_MEDS)                    | **yes**: a site file, `pre_meds_config` |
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

`link_id` only exists in the data through the note events. Without this change the run fails at once, in
`omop_pre_meds`, before any work:

```text
`link_id` is listed in etl.raw_source_id_columns but no event block emits it (the note table does in the packaged
spec: was it removed?): remove it from etl.raw_source_id_columns.
```

The same check covers every column of `etl.raw_source_id_columns`, `site_id_columns`, `code_modifier_columns` and
`additional_value_modality_columns`.

### Drop the events of a table

Delete the table's block, e.g. `drug_era:`, `dose_era:` and `condition_era:` if you want only the events your source
recorded and not the eras the CDM derives from them (their codes are
[prefixed](../reference/codes.md#era-prefixes-condition_era-drug_era-dose_era), so they do not mix with those events
either way). The `omop_pre_meds` stage still reads and writes the table (its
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

### Extension columns from other tables (spec joins)

The pre-MEDS tables keep only the columns of their [pre-MEDS config](#change-the-pre-meds-table-configs), but a
spec can join columns of another table onto an event table with MEDS-Extract's `_table: joins:`. For example, give
each visit start its provider's specialty text and a site extension column of its care site:

```yaml hl_lines="2-5 9 10"
visit_occurrence:
  _table:
    joins:
      provider: {key: provider_id, cols: [specialty_source_value]}
      care_site: {key: care_site_id, cols: [xtn_dept_specialty]}
  visit:
    # code, time, visit_occurrence_id as shipped
    text_value: $care_site_name
    provider_specialty: $specialty_source_value
    dept_specialty: $xtn_dept_specialty
```

A table the spec reads that has no pre-MEDS config, such as `provider` or `care_site` here, is written by
`omop_pre_meds` as it is in the input: only the columns the spec needs from it, its join keys typed like the event
tables' IDs, and extension columns (`xtn_...`, read lower-case) kept. A CDM table your export lacks is written without
rows, so its joined columns are empty. `dataset.json` lists these tables in `tables_passed_through`.

- A joined column must not already exist on the event table: `care_site_name` and `visit_specialty` do (see
    [Visits](../convert/visits.md)), so join other columns.
- A key that repeats in the joined table, such as a care site listed twice, logs
    `The join key ['care_site_id'] of care_site is not unique (...)`. Rows that repeat exactly change nothing (identical
    events are extracted once), but rows with different values give one event per value.
- The new columns are extension columns of the MEDS data, on the events that name them. To have a visit start
    event's column on every event of the visit, list it in
    [`visit_columns_on_all_events`](../convert/visits.md#provider-specialty).

A CSV table outside the CDM, and a CSV table's extension columns, arrive as text: cast them in the spec, with
`::"<format>"` for dates and `::int` or `::float` (`::int64`, `::float64` for 64 bits) for numbers. Parquet columns
keep their types. For a site table `site_visit.csv`:

```yaml
visit_occurrence:
  _table:
    joins:
      site_visit: {key: visit_occurrence_id, cols: [admit_date, n_beds]}
  visit:
    # code, time, ... as shipped
    admit_date: $admit_date::"%Y-%m-%d"
    n_beds: $n_beds::int
```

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
          - fact_relationship
          - location
          - care_site
          - provider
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
          - cohort
          - episode_event
```

It only silences the warning: a table with a pre-MEDS config is still converted. To drop a table's events, delete its
block from the spec ([above](#drop-the-events-of-a-table)).

## Change the pre-MEDS table configs

The pre-MEDS configs, `configs/pre_MEDS/omop_<version>.yaml`, decide which columns of each OMOP table are kept, which
concepts are joined, and the [note time resolver](../convert/notes.md#leakage-safe-note-times). To change them for
your site, write a **site pre-MEDS config** and point the `pre_meds_config` option of `omop_pre_meds` at it (new in
0.7.0). It is layered over the packaged config of your OMOP version, key by key:

- **A table block replaces that table's whole block.** Copy the packaged block and edit it; a key you leave out is
    gone, not inherited. Every table the file does not name keeps its packaged block.
- **A shared setting replaces that setting of `common.yaml`**: `known_at_visit_end`, or sets `placeholder_values`
    or `placeholder_ids` ([below](#worked-example-placeholders-are-no-value)). The other shared settings
    (`subject_id`, `admission_id`, `raw_data_extensions`) cannot be changed. Columns are kept per table, so a
    top-level `output_data_cols` fails the run; the former `metadata_cols_to_drop` and `nlp_features` are ignored
    with a warning.
- **Anything else fails the run**, naming the file and the key: a table the packaged config lacks (such as
    `episode`, or a misspelled `measurements`), a block key not in [the table block keys](../reference/options.md#pre-meds-table-configs),
    or another shared setting. A site file cannot add a table; read other tables with
    [spec joins](#extension-columns-from-other-tables-spec-joins).

### Worked example: keep an extension column on `measurement`

Say your export has a site column `XTN_LAB_SITE` on `measurement` (columns are read lower-case, as `xtn_lab_site`).
The packaged config drops it, as it keeps only the listed `output_data_cols`. Print the packaged block of your
version, here 5.4:

```bash
python -c "from omegaconf import OmegaConf; from OMOP_MEDS.omop_versions import load_pre_meds_tables; \
print(OmegaConf.to_yaml({'measurement': load_pre_meds_tables('5.4').measurement}))" > site_pre_meds.yaml
```

and add the column to its `output_data_cols`:

```yaml title="site_pre_meds.yaml" hl_lines="10"
measurement:
  reference_cols: [measurement_concept_id, measurement_source_concept_id]
  output_data_cols:
    - measurement_date
    - measurement_datetime
    - value_as_number
    - unit_concept_id
    - visit_occurrence_id
    - unit_source_value
    - xtn_lab_site
  concept_lookup_cols:
    unit_concept_id: concept_code
    value_as_concept_id: concept_name
  concept_cols:
    - vocabulary_id
    - concept_code
    - vocabulary_id_source_concept_id
    - concept_code_source_concept_id
    - concept_name_source_concept_id
```

Then name the file on the stage in your spec (an absolute path; `~` is expanded), and use the column in an event:

```yaml hl_lines="5 9"
etl:
  pre_stages:
    - omop_pre_meds:
        omop_version: '5.4'
        pre_meds_config: /path/to/my_site/site_pre_meds.yaml
measurement:
  measurement:
    # code, time, numeric_value, ... as shipped
    lab_site: $xtn_lab_site
```

For one run, pass `"overrides=['++stage_cfg.pre_meds_config=/path/to/my_site/site_pre_meds.yaml']"` instead.
`dataset.json` then records `custom_config: true` and, in `config_sha256`, a hash of the spec and the configs used
(the packaged ones with your file layered over them); the file's path is not recorded. Keep the file in version
control with your spec.

### Worked example: visit times from check-in and check-out columns

If your `visit_start_datetime` and `visit_end_datetime` are mostly midnights but your export has the real times in
extension columns, list them on the `visit_occurrence` block (the packaged block, plus two keys), in order of
preference:

```yaml title="site_pre_meds.yaml"
visit_occurrence:
  # reference_cols, output_data_cols, ... as packaged
  start_datetime_cols: [xtn_check_in_datetime, xtn_inpatient_admission_datetime]
  end_datetime_cols: [xtn_check_out_datetime, xtn_discharge_datetime]
```

Each visit starts at its first non-empty listed start, else its CDM start, and likewise for its end (see
[the keys](../reference/options.md#start-and-end-datetime-columns)). Do this here rather than with a
`time: $xtn_check_in_datetime ?? $visit_start_datetime ?? ...` chain in the spec: the spec reads the visits after
`omop_pre_meds` corrected [ends before their starts](../convert/times.md#ends-before-their-starts) and moved billing
rows to their visit's end, both from the CDM times. A check-out before its check-in would then still end the visit
before it starts, and billing rows would move to the CDM end rather than the discharge.

### Worked example: visit milestones as events of their own

To keep the CDM visit end but add a site's milestones as events at their own times, list them on the
`visit_occurrence` block and add an event per milestone to your spec:

```yaml title="site_pre_meds.yaml"
visit_occurrence:
  # reference_cols, output_data_cols, ... as packaged
  start_datetime_cols: [xtn_check_in_datetime]
  milestone_datetime_cols: [xtn_check_out_datetime, xtn_roomed_datetime]
```

```yaml title="spec"
visit_occurrence:
  # visit, visit_end, ... as shipped
  visit_check_out:
    code: VISIT_CHECK_OUT
    time: $xtn_check_out_datetime
    visit_occurrence_id: $visit_occurrence_id
  visit_roomed:
    code: VISIT_ROOMED
    time: $xtn_roomed_datetime
    visit_occurrence_id: $visit_occurrence_id
```

A visit without the time gets no such event. A milestone before its visit's start (after `start_datetime_cols`)
is nulled first, as [the key](../reference/options.md#milestone-datetime-columns) describes: a spec cannot compare
two columns, and such an event would reveal the stay's outcome or length at admission.

### Worked example: placeholders are no value

If your export fills missing texts with placeholders and points visits without a provider or care site at dummy
rows with ID 0, declare them, so that they give no specialty, care site or department rather than a category of
their own:

```yaml title="site_pre_meds.yaml"
placeholder_values: ['', UNKNOWN, No matching concept]
placeholder_ids: [0]
visit_occurrence:
  # reference_cols, output_data_cols, ... as packaged
  placeholder_cols: [xtn_hospital_service]
```

Values are compared trimmed and case-sensitively; see [the settings](../reference/options.md#placeholder-values-and-ids)
for where they apply. The log counts the nulled values per table and column.

A change that is useful beyond your site belongs in the packaged configs: edit
`src/OMOP_MEDS/configs/pre_MEDS/omop_<version>.yaml` in a fork, in every version whose CDM has the table, run
`pytest tests/test_omop_versions.py` (it checks every configured column against the CDM, and that tables the CDM left
unchanged between versions are configured alike), and open a pull request.

#### Where each visit time came from

With either key set, the pre-MEDS visits also get `visit_start_datetime_source` and `visit_end_datetime_source`:
the listed column that gave the time, the CDM column (`visit_start_datetime`), or `date` (no time), and for the end
`end_of_date` or `moved_to_start` when the [end-before-start correction](../convert/times.md#ends-before-their-starts)
changed it. The visit start event has the same code whichever column timed it, so put the source on the events of
your spec, as an extra column like `visit_specialty`:

```yaml title="my_spec.yaml" hl_lines="5 9"
visit_occurrence:
  visit:
    # code, time, visit_occurrence_id, ... as shipped
    visit_specialty: $visit_specialty
    time_source: $visit_start_datetime_source
  visit_end:
    # code, time, visit_occurrence_id, ... as shipped
    record_type: $record_type
    time_source: $visit_end_datetime_source
```

The packaged spec does not read these columns, as they exist only with the keys. Every event then has a
`time_source` column, empty but on the visit starts and ends; `dataset.json` records the lists you set
(`datetime_cols`), and the [post-check](../convert/postcheck.md) reports the shares of visit starts and ends by
source (`visit_time_sources`; it reads the column named `time_source`).

## A private, versioned site config

A spec in a folder works, but a private Python package of your own makes it a versioned, installable artifact: it
pins the OMOP_MEDS version it was written for, runs by name, and puts its own version in `dataset.json`. Register the
spec in MEDS-Extract's `MEDS_extract.pipelines` entry point:

```text
my-site-omop/
├── pyproject.toml
├── uv.lock               # the exact versions of OMOP_MEDS, MEDS-Extract and suMEDS
├── CHANGELOG.md          # what each version changed in the spec
└── src/my_site_omop/
    ├── __init__.py
    └── configs/
        ├── __init__.py
        └── my_site.yaml  # your spec
```

```toml title="pyproject.toml"
[project]
name = "my-site-omop"
version = "1.2.0"
dependencies = ["OMOP-MEDS==x.y.z"]

[project.entry-points."MEDS_extract.pipelines"]
MY_SITE = "my_site_omop.configs:my_site.yaml"

[tool.setuptools.package-data]
"my_site_omop.configs" = ["*.yaml"]
```

A registered spec may leave out `etl.dataset_name`: the dataset is then named after the entry point. Install the
package (`uv sync`, or `pip install -e .`) and run it by its name:

```bash
meds-extract-run spec=MY_SITE output_dir=$MEDS_DIR do_download=false input_dir=$OMOP_DIR
```

`dataset.json` then records which spec built the dataset, in its `omop_meds` block:

```json
{
  "spec_name": "MY_SITE",
  "spec_distribution": "my-site-omop",
  "spec_distribution_version": "1.2.0",
  "custom_config": true,
  "config_sha256": "..."
}
```

Bump the package's version, and note why in `CHANGELOG.md`, whenever the spec changes. Keep the package in a private
repository if the spec names site tables or columns; it holds no data.

## Current limitations

!!! warning "Current limitations ([issue #4](https://github.com/rvandewater/OMOP_MEDS/issues/4))"

    - **A site pre-MEDS config replaces whole table blocks** and cannot add tables (see
        [above](#change-the-pre-meds-table-configs)).
    - **Edits in an editable or source install cannot be verified.** `custom_config` detects an edited packaged
        config by comparing it with the hashes the installed wheel recorded. An install from a local checkout or VCS
        has no released hashes to compare with, so `dataset.json` records `install: editable` (or `source`)
        instead; `config_sha256` still identifies the configs used. Record your fork's commit with the dataset
        yourself.
    - **A misspelled column in a pre-MEDS config drops its data.** A listed column that is no CDM field and is missing
        from the input is left out, with a [warning](../reference/options.md#pre-meds-table-configs) that names it;
        the run goes on.
        `tests/test_omop_versions.py` catches names that are not CDM fields. (A misspelled column in the *spec*
        fails the run, see [above](#change-an-event), and so does an `etl.raw_source_id_columns` column no event
        emits, see [above](#drop-the-note-events).)
    - **Tables without a pre-MEDS config are read as they are.** A table your spec reads that has none, a
        [join target](#extension-columns-from-other-tables-spec-joins) or a site table, gets no concept joins or time
        handling. A site table that is not in the input fails the run with
        `The MESSY spec reads the table <table>, which pre-MEDS does not produce and the input ... lacks.`
    - **`tables_to_ignore` does not drop tables**, and setting it replaces the default list (see
        [above](#ignore-tables-your-site-does-not-convert)).
