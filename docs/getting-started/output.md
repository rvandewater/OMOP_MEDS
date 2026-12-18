# Read the output

The output follows the [MEDS 0.4 schemas](https://github.com/Medical-Event-Data-Standard/meds#the-schemas) and its
[layout on disk](https://github.com/Medical-Event-Data-Standard/meds#organization-on-disk). Everything below can be
read with [Polars](https://pola.rs/) (installed with OMOP_MEDS).

## `data/`: the events

`data/<split>/<shard>.parquet` holds the events, sorted by subject and time, one shard per
[split](../convert/splits.md) and up to 10,000 subjects per shard.

```python
import polars as pl

events = pl.scan_parquet("demo_meds/data/**/*.parquet")
events.group_by(pl.col("source_block").str.extract(r"^([^/]+)/")).len().collect()
```

| Column                          | Type     | Meaning                                                                                                                                                                                                                  |
| ------------------------------- | -------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `subject_id`                    | int64    | the OMOP `person_id`                                                                                                                                                                                                     |
| `time`                          | datetime | when the event happened; null for static facts (gender, race, ethnicity); see [time handling](../reference/time-handling.md)                                                                                             |
| `code`                          | string   | e.g. `LOINC//718-7`, `Visit//IP//start`; see [how codes are built](../reference/codes.md)                                                                                                                                |
| `numeric_value`                 | float32  | `value_as_number`, a drug `quantity`, ...                                                                                                                                                                                |
| `text_value`                    | string   | a text, concept-name or verbatim value, a note title, a visit's care site, a drug's stop reason                                                                                                                          |
| `unit`                          | string   | the unit's concept code, else its source value                                                                                                                                                                           |
| `visit_occurrence_id`           | int64    | the OMOP visit the event belongs to                                                                                                                                                                                      |
| `link_id`                       | int64    | the OMOP `note_id` of a note event, to join it back to its text                                                                                                                                                          |
| `visit_specialty`               | string   | the provider specialty of a visit or `visit_detail` start event (of every event of a visit with `visit_specialty_on_all_events`); see [provider specialty](../convert/visits.md#provider-specialty)                      |
| `preceding_visit_occurrence_id` | int64    | the person's previous visit, on a visit start event; see [Visits](../convert/visits.md#visits)                                                                                                                           |
| `visit_detail_id`               | int64    | the OMOP `visit_detail` (segment) of the event, where the export fills it; see [visit_detail](../convert/visits.md#visit_detail-icu-stays-and-transfers)                                                                 |
| `provider_specialty`            | string   | the specialty of the event's own provider (conditions, drugs, procedures, measurements, observations, devices, notes), with `provider_specialty=true`; see [provider specialty](../convert/visits.md#provider-specialty) |
| `value_operator`                | string   | a measurement's operator concept (`<`, `>`, ...) as `vocabulary_id//concept_code`; see [lab results](../convert/values.md)                                                                                               |
| `range_low`                     | float32  | a measurement's reference range, low end                                                                                                                                                                                 |
| `range_high`                    | float32  | a measurement's reference range, high end                                                                                                                                                                                |
| `route`                         | string   | a drug exposure's route (start event); see [drug details](../convert/values.md#drug-exposures)                                                                                                                           |
| `refills`                       | int64    | a drug exposure's refills (start event)                                                                                                                                                                                  |
| `days_supply`                   | int64    | a drug exposure's days supply (start event)                                                                                                                                                                              |
| `record_type`                   | string   | the type concept of the event's row (its provenance: EHR, EHR billing record, claim, ...), with `record_type=true`; see [record type](../convert/record-type.md)                                                         |
| `condition_status`              | string   | a condition's status (admitting, primary, discharge diagnosis, ...); see [condition status](../convert/record-type.md#condition-status-condition_status)                                                                 |
| `qualifier`                     | string   | an observation's qualifier (e.g. a severity); see [qualifiers and modifiers](../convert/values.md#observation-qualifiers-and-procedure-modifiers)                                                                        |
| `modifier`                      | string   | a procedure's modifier (e.g. a CPT/HCPCS modifier); see [qualifiers and modifiers](../convert/values.md#observation-qualifiers-and-procedure-modifiers)                                                                  |
| `episode_object`                | string   | what an [episode](../convert/optional-tables.md#episode-oncology-episodes-cdm-54) is about, as `vocabulary_id//concept_code`, with `episode=true`                                                                        |
| `source_block`                  | string   | the spec block that made the event, `<table>/<event>`: its first part is the OMOP table (e.g. `observation/observation`, `person/birth`, `death/death`)                                                                  |

`subject_id`, `time`, `code` and `numeric_value` are the MEDS core columns; the others are extension columns, which
`dataset.json` lists by role.

### Units: one code, values in more than one unit

A code's values can come in more than one unit, such as a body temperature in °F and in °C. The code stays the same, so that a task or a model can find it by code
alone; the unit is in `unit`. `dataset.json` declares `unit` a MEDS **code modifier** (`code_modifier_columns`): a
column that refines its code when values are aggregated.

Split by it where statistics over the values must not mix units. MEDS-Transforms does this with
`code_modifiers=[unit]`: its `aggregate_code_metadata` then groups by code and unit, and `normalization`,
`occlude_outliers`, `filter_measurements` and `bin_numeric_values` apply the statistics of each row's own code and
unit, so that 98.6 °F and 37.0 °C both normalize to a typical temperature. Without it, both units' values share one
mean and standard deviation.

`unit` is the unit's concept code where the unit concept is known, else the export's `unit_source_value`, so one unit
can appear as two strings (`mg/dL` and a verbatim `MG/DL`), and rows without a unit form a group of their own.

## `metadata/codes.parquet`: one row per code

Every code in the data, once, with its OMOP concept:

| Column                          | Meaning                                                                                             |
| ------------------------------- | --------------------------------------------------------------------------------------------------- |
| `code`                          | the code as in `data/`                                                                              |
| `description`                   | the concept's `concept_name`                                                                        |
| `parent_codes`                  | the `vocabulary_id//concept_code` of every concept it "Maps to", then suMEDS's vocabulary ancestors |
| `concept_id`                    | the OMOP concept the code was built from                                                            |
| `vocabulary_id`, `concept_code` | the concept's vocabulary and code                                                                   |
| `domain_id`, `concept_class_id` | the concept's domain (e.g. `Condition`) and class (e.g. `Clinical Finding`)                         |
| `standard_concept`              | `S` for a standard concept, `C` for a classification concept, else null                             |
| `occurrence_count`              | how many events have the code                                                                       |
| `tables`                        | the OMOP tables it comes from                                                                       |

It validates against [`meds.CodeMetadataSchema`](https://github.com/Medical-Event-Data-Standard/meds#the-codemetadataschema-schema).
How it is filled, and how to fill its gaps, is in [How codes are built](../reference/codes.md#code-metadata) and
[Athena fallback and suMEDS enrichment](../convert/code-metadata.md).

## `metadata/dataset.json`: what built the dataset

The MEDS [dataset metadata](https://github.com/Medical-Event-Data-Standard/meds#the-datasetmetadataschema-schema)
(`dataset_name`, `dataset_version`, `meds_version`, `created_at`, the extension columns), with
`etl_name: OMOP_MEDS`, `etl_version`, and an `omop_meds` block that records the options, input tables, source
release and library versions of the build. See [Provenance and versioning](../convert/provenance.md).

```bash
python -c "import json, sys; print(json.dumps(json.load(open(sys.argv[1])), indent=2))" demo_meds/metadata/dataset.json
```

## `notes/`: the note text (opt-in)

Only with [`note_text_output`](../convert/notes.md#note-text-note_text_output): `notes/<split>/<shard>.parquet`
holds the text of the note events of `data/<split>/<shard>.parquet`. It is identifying text: protect it like the
OMOP export.

## `metadata/subject_splits.parquet`

`subject_id` and `split` (`train`, `tuning` or `held_out`; 80/10/10 by default). See
[Subject splits](../convert/splits.md).

## Logs and run files

`.logs/pipeline.log` is the run's log, next to one `<stage>.done` marker per finished stage.
`.meds_extract_run/pipeline.yaml` is the pipeline config the run synthesized from the spec, with every value
inlined. Warnings that matter (a missing table, a failed enrichment) are written to the log, not to the console.
Each stage's own logs live in its working directory, `<output_dir>/<stage>/.logs`, which a successful run deletes
unless you [keep the intermediate outputs](../convert/index.md#intermediate-outputs-and-resuming).
