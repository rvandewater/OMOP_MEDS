# Missing and vocabulary tables

## Clinical tables

The ETL reads every table of the input's [OMOP CDM version](omop-versions.md) and converts the ones it has a config
for:

| Converted to MEDS events                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| ---------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| [`person`](https://ohdsi.github.io/CommonDataModel/cdm54.html#person), [`death`](https://ohdsi.github.io/CommonDataModel/cdm54.html#death), [`visit_occurrence`](https://ohdsi.github.io/CommonDataModel/cdm54.html#visit_occurrence), [`visit_detail`](https://ohdsi.github.io/CommonDataModel/cdm54.html#visit_detail), [`condition_occurrence`](https://ohdsi.github.io/CommonDataModel/cdm54.html#condition_occurrence), [`drug_exposure`](https://ohdsi.github.io/CommonDataModel/cdm54.html#drug_exposure), [`procedure_occurrence`](https://ohdsi.github.io/CommonDataModel/cdm54.html#procedure_occurrence), [`device_exposure`](https://ohdsi.github.io/CommonDataModel/cdm54.html#device_exposure), [`measurement`](https://ohdsi.github.io/CommonDataModel/cdm54.html#measurement), [`observation`](https://ohdsi.github.io/CommonDataModel/cdm54.html#observation), [`note`](https://ohdsi.github.io/CommonDataModel/cdm54.html#note), [`specimen`](https://ohdsi.github.io/CommonDataModel/cdm54.html#specimen), [`observation_period`](https://ohdsi.github.io/CommonDataModel/cdm54.html#observation_period), [`condition_era`](https://ohdsi.github.io/CommonDataModel/cdm54.html#condition_era), [`drug_era`](https://ohdsi.github.io/CommonDataModel/cdm54.html#drug_era), [`dose_era`](https://ohdsi.github.io/CommonDataModel/cdm54.html#dose_era) |

- **`person` is required.** Without it the run stops with
    `No OMOP person table in <input_dir> or the directories below it.`
- **`visit_occurrence` is optional**, unless [`join_on_visit`](../reference/options.md#omop_pre_meds) is on. Without
    it the run logs `No visit_occurrence table found in the input directory: converting without visits.` and
    converts every person without visit events; the other events are unchanged. With `join_on_visit=true`, which
    keeps only persons with a visit, the `omop_pre_meds` stage stops with
    `No visit_occurrence table found in <input_dir>, but join_on_visit=true keeps only persons with a visit.`
- **Every other clinical table is optional.** A table the input lacks is logged (`No files found for <table>`)
    and written to the pre-MEDS output without rows, so the one spec fits every OMOP dataset. A dataset without
    notes therefore still has an (empty) `link_id` column, like one with notes.
- **Tables that are read but not converted**: `care_site` gives visits their [care site name](visits.md), and
    `provider` the [specialty](visits.md#provider-specialty) of visits (`visit_specialty`) and of other events
    (`provider_specialty`); `cdm_source`, `metadata` and `vocabulary` are recorded in
    [`dataset.json`](provenance.md#what-datasetjson-records). These and the others (`location`, `cost`,
    `fact_relationship`, the vocabulary tables, ...) are in the `tables_to_ignore` default, so they are not
    converted, without a warning. `payer_plan_period`, `note_nlp` and `episode` are converted only when their
    option is on (see [Payer periods, NLP terms and episodes](optional-tables.md)). A table of the CDM that is present but
    neither converted nor ignored is logged as `No function needed for <table>`, and listed in `dataset.json` as
    `tables_present_not_converted`.
- **Tables outside the CDM** (site-specific tables) are read only when a custom spec reads them, for example in a
    [spec join](../tutorials/custom-config.md#extension-columns-from-other-tables-spec-joins): `omop_pre_meds` then
    writes them as read, and `dataset.json` lists them as `tables_passed_through`.

## Vocabulary tables

The [standardized vocabularies](https://ohdsi.github.io/TheBookOfOhdsi/StandardizedVocabularies.html) turn the
`*_concept_id` of each row into a code. The ETL reads three of their tables:

| Table                                                                                             | Needed?      | Without it                                                                                                 |
| ------------------------------------------------------------------------------------------------- | ------------ | ---------------------------------------------------------------------------------------------------------- |
| [`concept`](https://ohdsi.github.io/CommonDataModel/cdm54.html#concept)                           | **required** | the run stops with `No concept table found in the input directory.`                                        |
| [`concept_relationship`](https://ohdsi.github.io/CommonDataModel/cdm54.html#concept_relationship) | recommended  | codes get no "Maps to" parent codes in `codes.parquet`, with a warning; the events are unchanged           |
| [`concept_ancestor`](https://ohdsi.github.io/CommonDataModel/cdm54.html#concept_ancestor)         | recommended  | codes get no [ancestors](../reference/codes.md#code-metadata) in `codes.parquet`; the events are unchanged |

A concept missing from `concept` gives a fallback code (`OMOP_<table>//<column>:<concept_id>`, see
[How codes are built](../reference/codes.md)), so a partial vocabulary loses names, not events. Missing vocabulary
tables are listed in `dataset.json` as `missing_vocabulary_tables`.

### OMOP data without vocabulary tables

Some releases ship only the clinical tables. Take `CONCEPT.csv`, `CONCEPT_RELATIONSHIP.csv` and
`CONCEPT_ANCESTOR.csv` from an
[OHDSI Athena](https://athena.ohdsi.org) download instead (Athena's
[vocabulary download](https://ohdsi.github.io/TheBookOfOhdsi/StandardizedVocabularies.html#accessVocabularies)
is free after registration; some vocabularies, such as CPT4, need a license). Athena's files are tab-separated and
write dates as `YYYYMMDD`, so convert them to Parquet first:

```python
import polars as pl

ATHENA_DIR = "/path/to/athena"
OMOP_DIR = "/path/to/omop"

for name in ("concept", "concept_relationship", "concept_ancestor"):
    (
        pl.scan_csv(
            f"{ATHENA_DIR}/{name.upper()}.csv",
            separator="\t",
            quote_char=None,
            infer_schema_length=0,
        )
        .with_columns(
            pl.col(c).str.to_date("%Y%m%d")
            for c in ("valid_start_date", "valid_end_date")
            if name != "concept_ancestor"
        )
        .sink_parquet(f"{OMOP_DIR}/{name}.parquet")
    )
```

Use the Athena release your export was mapped with (its `vocabulary_version` in `cdm_source`), so that every
`concept_id` means what the export meant. To only fill the *names* of concepts a partial `concept` table lacks, the
[Athena fallback](code-metadata.md#athena-fallback) is lighter: it leaves the events alone.
