# Convert your OMOP data

## The command

```bash
export OMOP_VERSION=5.4 # 5.3, 5.4 or 5.5
meds-extract-run spec=OMOP output_dir=$MEDS_DIR do_download=false input_dir=$OMOP_DIR \
	dataset_version=1.0 "overrides=['etl_metadata.dataset_name=MY_OMOP_DATASET']"
```

- `$OMOP_DIR` holds the OMOP CDM tables: CSV, gzipped CSV or Parquet files, or directories of their shards (see
    [Input files and formats](input-formats.md)). Your OMOP data is never modified.
- `$MEDS_DIR` receives the MEDS dataset (`data/` and `metadata/`, per the
    [MEDS standard](https://medical-event-data-standard.github.io/)).
- `OMOP_VERSION` names the CDM version of the input (see [OMOP CDM versions](omop-versions.md)).
- `dataset_version=` and `etl_metadata.dataset_name` name the build in `metadata/dataset.json`. Without them, a build
    is named `OMOP` with version `<cdm_release_date>:<OMOP_MEDS version>` (the input's
    [`cdm_source`](https://ohdsi.github.io/CommonDataModel/cdm54.html#cdm_source) release), or
    `unknown:<OMOP_MEDS version>` without one. See [Provenance and versioning](provenance.md).

## Find your situation

| Your data...                                                                     | Read                                                              |
| -------------------------------------------------------------------------------- | ----------------------------------------------------------------- |
| is OMOP CDM 5.3, 5.4 or 5.5                                                      | [OMOP CDM versions](omop-versions.md)                             |
| is Parquet, CSV.gz, sharded, has upper-case headers or prefixes                  | [Input files and formats](input-formats.md)                       |
| lacks some tables, or the vocabulary tables                                      | [Missing and vocabulary tables](vocabulary.md)                    |
| should keep your local (source) codes instead of standard ones                   | [Standard or source concepts](concepts.md)                        |
| has dates without times, or times filled with midnight                           | [Date-only and midnight times](times.md)                          |
| has clinical notes                                                               | [Notes and leakage-safe note times](notes.md)                     |
| has payer periods, NLP-extracted note terms or oncology episodes                 | [Payer periods, NLP terms and episodes](optional-tables.md)       |
| has ICU stays, transfers or care sites                                           | [Visits, visit_detail and care sites](visits.md)                  |
| has text lab results, drug routes, observation qualifiers or procedure modifiers | [Lab results, drug details, qualifiers and modifiers](values.md)  |
| has billing or claim records, or discharge diagnoses                             | [Record type, condition status and billing times](record-type.md) |
| is large (hundreds of millions of rows or more)                                  | [Large datasets](large-datasets.md)                               |
| has codes without descriptions, or runs without internet                         | [Athena fallback and suMEDS enrichment](code-metadata.md)         |
| must be traceable: which version and options built it                            | [Provenance and versioning](provenance.md)                        |
| needs fixed or extra held-out splits                                             | [Subject splits](splits.md)                                       |
| is INSPECT or EHRSHOT on Redivis                                                 | [INSPECT and EHRSHOT](redivis.md)                                 |
| needs other tables or events than the default                                    | [Tutorial: custom configs](../tutorials/custom-config.md)         |

Before converting a new export, read the OHDSI
[data model conventions](https://ohdsi.github.io/CommonDataModel/dataModelConventions.html) your ETL followed; the
pages above say where OMOP_MEDS relies on them.

## Options for one run

The OMOP stages take their options as `++stage_cfg.<option>` overrides. All overrides go in one list:

```bash
meds-extract-run spec=OMOP output_dir=$MEDS_DIR do_download=false input_dir=$OMOP_DIR \
	"overrides=['++stage_cfg.limit_subjects=50','++stage_cfg.prefer_source=true','cleanup_intermediates=false']"
```

Every option is listed in [Stage options](../reference/options.md). To change options for good, copy the spec and
set them there: see the [custom configs tutorial](../tutorials/custom-config.md).

!!! tip "Quote brackets"

    Quote arguments with brackets (`'skip_stages=[sumeds_enrich]'`): shells such as zsh would otherwise expand them.
    Quote each `overrides=` element too: the values contain `=`, which
    [Hydra's override grammar](https://hydra.cc/docs/advanced/override_grammar/basic/) otherwise rejects.

## Debug on a few persons first

A new export is best tried on a few persons, with its intermediate outputs kept:

```bash
meds-extract-run spec=OMOP output_dir=/tmp/meds_debug do_download=false input_dir=$OMOP_DIR \
	'skip_stages=[sumeds_enrich]' "overrides=['++stage_cfg.limit_subjects=50','cleanup_intermediates=false']"
```

`limit_subjects` converts a random sample of that many persons, with all their events, and drops every other
person's events from every table. The sample is fixed by `limit_subjects_seed` (default `0`): the same input, number
and seed give the same persons on every run and machine, so a fix can be checked on the same persons; another seed
(`'++stage_cfg.limit_subjects_seed=1'`) gives another sample. With the same seed, the persons of a smaller sample are
among those of a larger one. A person is in the sample when the hash of its `person_id` and the seed (splitmix64) is
among the N lowest, whatever the order of the person table; with `join_on_visit`, among the persons with a visit.

The first rows of an export are often not typical: an export sorted by when persons entered the source can start
with persons who have only a few events. `'++stage_cfg.limit_subjects_seed=null'` keeps the first N rows of `person`
in file order instead, as up to 0.7.1.

Then read `/tmp/meds_debug/.logs/pipeline.log` for warnings such as `No files found for <table>` or
`No function needed for <table>`, and check `metadata/dataset.json` (`tables_converted`,
`tables_present_not_converted`, `missing_vocabulary_tables`).

## Rebuild with the settings of a build

Some settings of a build come from its input data, so a build of a subset of that input (a few persons, one
patient), or of more data from the same source, would derive them differently:

- with [`midnight_is_unknown_time: auto`](times.md#midnight-times-midnight_is_unknown_time), which midnights are
    unknown times: a type concept with fewer than 1,000 rows is judged with its whole column, so a small input judges
    fewer type concepts on their own;
- with [`source_value_fallback`](../reference/codes.md#source-values-omop_table_source), which source values are frequent
    enough to become codes: at least `source_value_min_count` rows over the whole table.

`reference_dataset` takes them from an earlier build instead:

```bash
meds-extract-run spec=OMOP output_dir=$SUBSET_MEDS_DIR do_download=false input_dir=$SUBSET_OMOP_DIR \
	"overrides=['++stage_cfg.reference_dataset=$MEDS_DIR/metadata/dataset.json']"
```

The run then:

- takes the reference's recorded [options](../reference/options.md#omop_pre_meds), but `limit_subjects`,
    `limit_subjects_seed`, `pre_meds_config`, `query_time` and the batching options, which are the run's own. An option left at
    its default takes the reference's value. One set to a third value (neither the default nor the reference's) is
    kept with a warning, except `midnight_is_unknown_time`, `source_value_fallback` and `source_value_min_count`,
    which stop the run: the reference's decisions would not apply;
- applies the reference's `midnight_decisions` verbatim, without profiling its own input: a type concept the
    reference did not judge on its own takes its column's decision, and a column it did not judge keeps its
    midnights, as in the reference;
- codes by the source values the reference kept (`metadata/omop_meds/source_values.parquet`, see
    [Provenance](provenance.md#what-datasetjson-records)), without counting them in its own input;
- compares its input's `vocabulary_version`, its configs' `config_sha256` and the OMOP_MEDS version with the
    reference's, and warns when they differ: codes, descriptions and `source_value_vocabularies` lookups come from
    the input's own concept tables, and the pre-MEDS rules from its configs. With
    `'++stage_cfg.reference_strict=true'` it stops instead, also when the reference recorded no source values (a
    build before this option);
- records the reference in its own `dataset.json` (`omop_meds.reference`: the hash of the reference's
    `dataset.json`, its `dataset_name`, `dataset_version` and OMOP_MEDS version; never its path).

A subset converted this way has the events the reference has for the same persons. Pass the same site
`pre_meds_config` as the reference, if it had one: the strict check compares the hash of the configs.

## Convert a few persons in one process

`meds-extract-run` starts each stage as a process of its own and splits the subjects into train, tuning and
held-out sets: on a few persons it takes 15-20 seconds, nearly all of it process start-up, and its default split
needs at least three subjects. [`convert_in_process`](../api/OMOP_MEDS/in_process.md) converts a small input in the
Python process that calls it, in well under a second on a few persons. It runs the same code, the pre-MEDS
conversion and MEDS-Extract's event extraction of the spec, with
[the settings of a reference build](#rebuild-with-the-settings-of-a-build), and returns the events as one Polars
frame. It writes no splits, shards or metadata:

```python
from OMOP_MEDS import convert_in_process

events = convert_in_process(
    "/path/to/few_persons_omop",  # the OMOP tables of a few persons
    "/path/to/meds/metadata/dataset.json",  # the batch build to take the settings from
    vocabulary_dir="/path/to/meds/omop_pre_meds",  # optional: its pre-MEDS vocabulary
)
```

or, writing a Parquet file:

```bash
omop-meds-convert-in-process --input-dir $FEW_OMOP_DIR --reference $MEDS_DIR/metadata/dataset.json \
	--vocabulary-dir $MEDS_DIR/omop_pre_meds --out events.parquet
```

- The events are those the reference's batch build has for these persons: the same rows, columns and types, sorted
    by `subject_id` and `time` as in a MEDS data shard. The order of a subject's events at the same time can differ,
    as it can between two batch runs. Columns such as `visit_specialty` that the reference gave every event of a
    visit (`visit_columns_on_all_events`) are filled the same way, and the columns it left out are left out.
- `vocabulary_dir` is the reference's pre-MEDS vocabulary: `concept.parquet`, `concept_relationship.parquet` and
    `codes.parquet` in its `omop_pre_meds` directory, which a build keeps with `"overrides=['cleanup_intermediates=false']"`
    (copy those three files and delete the rest). The input then needs no concept tables, and a whole vocabulary,
    most of the work on a small input, is not converted again.
- `spec` and `pre_meds_config` name a site's spec and pre-MEDS config, as for the batch build; `options` sets
    further [`omop_pre_meds` options](../reference/options.md#omop_pre_meds), such as `reference_strict`.
- Temporary files go to a new temporary directory, or under `work_dir`, and are deleted when done.
- Everything is read into memory: convert whole datasets with `meds-extract-run`.

## Intermediate outputs and resuming

**By default, a successful run keeps only the MEDS cohort**: `data/` and `metadata/`, with the run's logs in
`.logs/` and `.meds_extract_run/`. Each stage's working output under `$MEDS_DIR/<stage>`, including the pre-MEDS
tables in `$MEDS_DIR/omop_pre_meds`, is deleted once the run has succeeded; a failed run keeps everything. To keep
the intermediate outputs, e.g. to debug a new OMOP export, turn the cleanup off:

```bash
meds-extract-run spec=OMOP output_dir=$MEDS_DIR do_download=false input_dir=$OMOP_DIR \
	"overrides=['cleanup_intermediates=false']"
```

For good, copy the spec and set `cleanup_intermediates: false` in its `etl:` block.

A run that is started again resumes, and skips the stages it has finished, also after a cleanup. To convert again
from scratch, use a new `output_dir`. (`cleanup_intermediates` is the
[MEDS-Transforms](https://github.com/mmcdermott/MEDS_transforms) runner's option, which this spec turns on in its
`etl:` block. MEDS-Extract 0.9 removed `do_cleanup_intermediates=`, and stops with a message naming the override if
it is given.)

!!! warning "Patient data"

    The pre-MEDS tables, the logs and the MEDS output hold patient-level data like your OMOP export does. Keep
    `output_dir` on the same protected storage, and do not share logs from real data without reading them first.
