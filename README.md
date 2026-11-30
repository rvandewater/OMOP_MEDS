<div align="center">
  <img src="https://github.com/rvandewater/OMOP_MEDS/blob/main/static/omop_to_meds_logo.svg?raw=true"
alt="omop-to-meds logo" height="300">
</div>

<!-- --8<-- [start:intro] -->

# MEDS OMOP ETL

[![PyPI - Version](https://img.shields.io/pypi/v/OMOP_MEDS)](https://pypi.org/project/OMOP_MEDS/)
[![docs](https://img.shields.io/badge/docs-rvandewater.github.io%2FOMOP__MEDS-blue)](https://rvandewater.github.io/OMOP_MEDS/)
[![codecov](https://codecov.io/gh/rvandewater/OMOP_MEDS/graph/badge.svg?token=RW6JXHNT0W)](https://codecov.io/gh/rvandewater/OMOP_MEDS)
[![tests](https://github.com/rvandewater/OMOP_MEDS/actions/workflows/tests.yaml/badge.svg)](https://github.com/rvandewater/OMOP_MEDS/actions/workflows/tests.yml)
[![code-quality](https://github.com/rvandewater/OMOP_MEDS/actions/workflows/code-quality-main.yaml/badge.svg)](https://github.com/rvandewater/OMOP_MEDS/actions/workflows/code-quality-main.yaml)
![python](https://img.shields.io/badge/-Python_3.11%20%7C%203.12%20%7C%203.13-blue?logo=python&logoColor=white)
[![license](https://img.shields.io/badge/License-MIT-green.svg?labelColor=gray)](https://github.com/rvandewater/OMOP_MEDS#license)
[![PRs](https://img.shields.io/badge/PRs-welcome-brightgreen.svg)](https://github.com/rvandewater/OMOP_MEDS/pulls)
[![contributors](https://img.shields.io/github/contributors/rvandewater/OMOP_MEDS.svg)](https://github.com/rvandewater/OMOP_MEDS/graphs/contributors)
[![DOI](https://zenodo.org/badge/940565218.svg)](https://doi.org/10.5281/zenodo.19398854)
[![MEDS v0.4](https://img.shields.io/badge/MEDS-0.4-blue)](https://medical-event-data-standard.github.io/)

An ETL pipeline for transforming Observational Medical Outcomes Partnership (OMOP) Common Data Model (CDM)
datasets into [MEDS](https://medical-event-data-standard.github.io/) using
[MEDS-Extract](https://github.com/mmcdermott/MEDS_extract).

- **OMOP CDM [5.3](https://ohdsi.github.io/CommonDataModel/cdm53.html),
    [5.4](https://ohdsi.github.io/CommonDataModel/cdm54.html) and
    [5.5](https://ohdsi.github.io/CommonDataModel/cdm55.html)**, read with
    [`omop_schema`](https://github.com/rvandewater/omop_schema).
- **CSV, gzipped CSV and Parquet**, single files or directories of shards.
- **Leakage-aware times**, code metadata from the OMOP vocabulary, and a recorded provenance for every build.

<!-- --8<-- [end:intro] -->

**Documentation: [rvandewater.github.io/OMOP_MEDS](https://rvandewater.github.io/OMOP_MEDS/)**

<!-- --8<-- [start:body] -->

## Install

```bash
pip install OMOP_MEDS
```

Requires Python `>=3.11.4,<3.14`. Extras for parallelism and very large data are listed in
[Install](https://rvandewater.github.io/OMOP_MEDS/getting-started/install/).

## Quickstart

Convert the public [MIMIC-IV OMOP demo](https://physionet.org/content/mimic-iv-demo-omop/0.9/) (downloads ~11 MB):

```bash
meds-extract-run spec=OMOP output_dir=./demo_meds dataset_key=demo
```

Convert your own OMOP export:

```bash
export OMOP_VERSION="5.4" # 5.3, 5.4 or 5.5
meds-extract-run spec=OMOP output_dir=$MEDS_DIR do_download=false input_dir=$OMOP_DIR \
	dataset_version=1.0 "overrides=['etl_metadata.dataset_name=MY_OMOP_DATASET']"
```

`$OMOP_DIR` holds the OMOP CDM tables; `$MEDS_DIR` receives the MEDS dataset (`data/` and `metadata/`).

<details markdown="1">
<summary>What the run does</summary>

The ETL is one MEDS-Extract spec, registered as `OMOP`, with three OMOP-specific stages around MEDS-Extract's own:

1. `omop_pre_meds` joins the OMOP tables to their concepts and resolves event times. Your OMOP data is never
    modified.
2. `omop_codes_metadata` writes `metadata/codes.parquet` from the source's own vocabulary tables, and records the
    build's provenance in `metadata/dataset.json`.
3. `sumeds_enrich` ([suMEDS](https://github.com/rvandewater/SumMEDS)) adds official vocabulary titles and ancestors.

By default only `data/` and `metadata/` are kept. See
[How a run works](https://rvandewater.github.io/OMOP_MEDS/reference/pipeline/).

</details>

## From OMOP tables to one timeline per subject

Every clinical OMOP table becomes events on one time-sorted timeline per person (`person_id`) in `data/`. A made-up
subject with an emergency admission and a follow-up visit, one lane per table:

```mermaid
---
config:
  # Fixed light colours on a white background, so the chart reads the same in light and dark mode.
  theme: base
  themeVariables:
    fontSize: 13px
    sectionBkgColor: "#a5b4fc"
    altSectionBkgColor: "#e2e8f0"
    taskBkgColor: "#bfdbfe"
    taskBorderColor: "#1d4ed8"
    taskTextColor: "#111827"
    taskTextOutsideColor: "#111827"
    taskTextDarkColor: "#111827"
    activeTaskBkgColor: "#bbf7d0"
    activeTaskBorderColor: "#15803d"
    doneTaskBkgColor: "#e5e7eb"
    doneTaskBorderColor: "#6b7280"
    critBkgColor: "#fecdd3"
    critBorderColor: "#be123c"
    titleColor: "#111827"
    gridColor: "#cbd5e1"
    textColor: "#4b5563"
  # themeCSS paints the white background (the time axis line, filled and widened) and light day lines.
  themeCSS: "g.grid path.domain { fill: #fff; stroke: #fff; stroke-width: 1600px; stroke-linecap: square; } g.grid .tick line { stroke: #cbd5e1; }"
  gantt:
    useWidth: 760
    leftPadding: 160
    barHeight: 20
    barGap: 6
    fontSize: 12
    sectionFontSize: 13
    numberSectionStyles: 2
---
gantt
  %% One made-up subject on its MEDS timeline. A row is one event (diamond) or a //start and //end pair (bar).
  %% Add an event:  label : [tag,] id, start, end   in the section of its table, e.g.
  %%   LOINC//718-7 · 7.9 g/dL : milestone, m3, 2023-03-03 07:00:00, 0m
  %%   RxNorm//197361          : d2, 2023-03-03 08:00:00, 2023-03-04 08:00:00
  %% Tags colour a row: active (green) = visits and periods, done (grey) = eras, crit (red) = birth and death.
  %% Add a lane: a "section <table>" line with its events below it.
  %% Labels cannot contain ":", ";" or "#"; write a colon as #58; (e.g. 23#58;59#58;59).
  dateFormat YYYY-MM-DD HH:mm:ss
  axisFormat %a %d %b
  tickInterval 1day
  todayMarker off

  section person
    MEDS_BIRTH ◀ 1958-04-12, off the chart                 : crit, milestone, birth, 2023-03-02 00:00:00, 0m
  section visit_occurrence
    Visit//ERIP · ER, then inpatient                       : active, v1, 2023-03-02 08:10:00, 2023-03-06 14:30:00
    Visit//OP · date only, 00#58;00 to 23#58;59#58;59      : active, v2, 2023-03-07 00:00:00, 2023-03-07 23:59:59
  section visit_detail
    VISIT_DETAIL//Visit//ER                                : active, vd1, 2023-03-02 08:10:00, 2023-03-02 13:00:00
    VISIT_DETAIL//Visit//OMOP4822460 · ICU                 : active, vd2, 2023-03-02 13:00:00, 2023-03-04 10:00:00
    VISIT_DETAIL//Visit//IP · ward                         : active, vd3, 2023-03-04 10:00:00, 2023-03-06 14:30:00
  section condition_occurrence
    SNOMED//233604007 · at 23#58;59#58;59                  : c1, 2023-03-02 23:59:59, 2023-03-06 23:59:59
  section procedure_occurrence
    SNOMED//399208008                                      : milestone, p1, 2023-03-02 09:30:00, 0m
  section measurement
    LOINC//1988-5 · 08#58;45, 182 mg/L                     : milestone, m1, 2023-03-02 08:45:00, 0m
    LOINC//1988-5 · 40 mg/L                                : milestone, m2, 2023-03-05 06:00:00, 0m
  section drug_exposure
    RxNorm//1665021                                        : d1, 2023-03-02 10:15:00, 2023-03-05 10:15:00
  section device_exposure
    HCPCS//A4615                                           : dv1, 2023-03-02 13:00:00, 2023-03-04 10:00:00
  section observation
    LOINC//72166-2 · Never smoker                          : milestone, o1, 2023-03-02 09:00:00, 0m
  section specimen
    SNOMED//119297000                                      : milestone, s1, 2023-03-02 08:40:00, 0m
  section note
    LOINC//18842-5 · at its last edit                      : milestone, n1, 2023-03-06 18:20:00, 0m
  section condition_era, drug_era
    CONDITION_ERA//SNOMED//233604007                       : done, ce1, 2023-03-02 23:59:59, 2023-03-06 23:59:59
    DRUG_ERA//RxNorm//2193                                 : done, de1, 2023-03-02 23:59:59, 2023-03-05 23:59:59
  section observation_period
    Type Concept//OMOP4976890                              : active, op1, 2023-03-02 00:00:00, 2023-03-08 23:59:59
  section death
    MEDS_DEATH · date only                                 : crit, milestone, death, 2023-03-08 23:59:59, 0m
```

A diamond is one event. A bar is two: `<code>//start` at its left end and `<code>//end` at its right end (e.g.
`Visit//ERIP//start`, `Visit//ERIP//end`). `<vocab>//<code>` is the `vocabulary_id` and `concept_code` of the row's
concept. Every event also has `table_name`.

| OMOP table                              | MEDS code                                                                            | Time; if only a date is known                                 | Other columns                                                                                           |
| --------------------------------------- | ------------------------------------------------------------------------------------ | ------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| `person`                                | `MEDS_BIRTH`; `GENDER//Female`, `RACE//<concept_id>`, `ETHNICITY//<concept_id>`      | birth: its datetime, else 00:00; the others: none (static)    |                                                                                                         |
| `death`                                 | `MEDS_DEATH`                                                                         | datetime, else 23:59:59                                       |                                                                                                         |
| `visit_occurrence`                      | `Visit//<code>//start`, `//end`; `VISIT_SPECIALTY//<specialty>`                      | start: datetime, else **00:00**; end: datetime, else 23:59:59 | `visit_occurrence_id`; on the start: `text_value` = care site name, `visit_specialty`                   |
| `visit_detail`                          | `VISIT_DETAIL//Visit//<code>//start`, `//end`; `VISIT_DETAIL_SPECIALTY//<specialty>` | as `visit_occurrence`                                         | as `visit_occurrence`                                                                                   |
| `condition_occurrence`                  | `<vocab>//<code>//start`, `//end`                                                    | datetime, else 23:59:59                                       | `visit_occurrence_id`                                                                                   |
| `procedure_occurrence`                  | `<vocab>//<code>`                                                                    | datetime, else 23:59:59                                       | `numeric_value` = quantity, `visit_occurrence_id`                                                       |
| `measurement`                           | `<vocab>//<code>`                                                                    | datetime, else 23:59:59                                       | `numeric_value`, `unit`, `text_value` = value concept name, `visit_occurrence_id`                       |
| `drug_exposure`                         | `<vocab>//<code>//start`, `//end`                                                    | datetime, else 23:59:59                                       | `numeric_value` = quantity (start), `visit_occurrence_id`                                               |
| `device_exposure`                       | `<vocab>//<code>//start`, `//end`                                                    | datetime, else 23:59:59                                       | `numeric_value` = quantity, `visit_occurrence_id`                                                       |
| `observation`                           | `<vocab>//<code>`                                                                    | datetime, else 23:59:59                                       | `numeric_value`, `unit`, `text_value` = value as string, else value concept name, `visit_occurrence_id` |
| `specimen`                              | `<vocab>//<code>`                                                                    | datetime, else 23:59:59                                       | `numeric_value` = quantity, `unit`                                                                      |
| `note`                                  | `<vocab>//<code>` of its note class, else its note type                              | `note_datetime`, or its last edit if later; else 23:59:59     | `text_value` = title, `visit_occurrence_id`, `link_id` = `note_id`                                      |
| `condition_era`, `drug_era`, `dose_era` | `CONDITION_ERA//<vocab>//<code>//start`, `//end`; `DRUG_ERA//…`, `DOSE_ERA//…`       | dates only: 23:59:59                                          | `numeric_value` = count of occurrences, of exposures, or the dose (`dose_era`: also `unit`)             |
| `observation_period`                    | `<vocab>//<code>//start`, `//end` of its period type                                 | dates only: start **00:00**, end 23:59:59                     |                                                                                                         |

- **Vocabulary**: `concept` and `concept_relationship` describe the codes in `metadata/codes.parquet` (description,
    "Maps to" parent codes, domain and concept class).
- **Dataset metadata**: `cdm_source` and `metadata` (and `vocabulary` for its version) are recorded in
    `metadata/dataset.json`.
- **Not converted**: `cost`, `payer_plan_period`, `location`, `fact_relationship`, `note_nlp`, `episode`,
    `episode_event`, `cohort`, `cohort_definition`, `attribute_definition`, `source_to_concept_map` and the other
    vocabulary tables. `care_site` and `provider` only add the care site name and specialty to visits.

Details: [how codes are built](https://rvandewater.github.io/OMOP_MEDS/reference/codes/),
[time handling](https://rvandewater.github.io/OMOP_MEDS/reference/time-handling/) and
[which tables are converted](https://rvandewater.github.io/OMOP_MEDS/convert/vocabulary/).

## Where to go next

| I want to...                                     | Read                                                                                                                                                    |
| ------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------------------------------------------- |
| try it and understand the output                 | [Getting started](https://rvandewater.github.io/OMOP_MEDS/getting-started/)                                                                             |
| convert my OMOP export                           | [Convert your OMOP data](https://rvandewater.github.io/OMOP_MEDS/convert/)                                                                              |
| check an export and get recommended settings     | [Pre-check](https://rvandewater.github.io/OMOP_MEDS/convert/precheck/)                                                                                  |
| pick the OMOP CDM version                        | [OMOP CDM versions](https://rvandewater.github.io/OMOP_MEDS/convert/omop-versions/)                                                                     |
| read Parquet, sharded or upper-case exports      | [Input files and formats](https://rvandewater.github.io/OMOP_MEDS/convert/input-formats/)                                                               |
| convert data without vocabulary tables           | [Missing and vocabulary tables](https://rvandewater.github.io/OMOP_MEDS/convert/vocabulary/)                                                            |
| keep source codes instead of standard concepts   | [Standard or source concepts](https://rvandewater.github.io/OMOP_MEDS/convert/concepts/)                                                                |
| handle date-only times and notes without leakage | [Date-only and midnight times](https://rvandewater.github.io/OMOP_MEDS/convert/times/), [Notes](https://rvandewater.github.io/OMOP_MEDS/convert/notes/) |
| convert a large dataset, in parallel or on SLURM | [Large datasets](https://rvandewater.github.io/OMOP_MEDS/convert/large-datasets/)                                                                       |
| describe more codes, or run without internet     | [Athena fallback and suMEDS enrichment](https://rvandewater.github.io/OMOP_MEDS/convert/code-metadata/)                                                 |
| convert INSPECT or EHRSHOT                       | [INSPECT and EHRSHOT](https://rvandewater.github.io/OMOP_MEDS/convert/redivis/)                                                                         |
| change which tables and events are converted     | [Tutorial: custom configs for your site](https://rvandewater.github.io/OMOP_MEDS/tutorials/custom-config/)                                              |
| know every option, code and time rule            | [Concepts and reference](https://rvandewater.github.io/OMOP_MEDS/reference/)                                                                            |
| upgrade from the deprecated `OMOP_MEDS` command  | [Upgrading](https://rvandewater.github.io/OMOP_MEDS/reference/upgrading/)                                                                               |
| use the Python API                               | [API reference](https://rvandewater.github.io/OMOP_MEDS/api/OMOP_MEDS/)                                                                                 |
| contribute                                       | [Contributing](https://rvandewater.github.io/OMOP_MEDS/contributing/)                                                                                   |

The pages are also readable on GitHub, in [`docs/`](https://github.com/rvandewater/OMOP_MEDS/tree/main/docs).

## Background

- OMOP: the [OHDSI CommonDataModel](https://ohdsi.github.io/CommonDataModel/) and
    [The Book of OHDSI](https://ohdsi.github.io/TheBookOfOhdsi/).
- MEDS: [medical-event-data-standard.github.io](https://medical-event-data-standard.github.io/).
- We gratefully acknowledge the developers of the first OMOP MEDS ETL,
    [meds_etl](https://github.com/Medical-Event-Data-Standard/meds_etl), from which we took inspiration; see the
    [differences](https://rvandewater.github.io/OMOP_MEDS/reference/meds-etl-omop/).

## Citation

If you use this ETL for your research, please use the citation link in Github, which points to the Zenodo DOI,
and which is also included below:

```
@software{van_de_Water_OMOP_MEDS_ETL_2025,
author = {van de Water, Robin Philippus},
doi = {10.5281/zenodo.15132444},
license = {MIT},
month = feb,
title = {{OMOP\_MEDS ETL}},
url = {https://github.com/rvandewater/OMOP_MEDS},
year = {2025}
}
```

## License

[MIT](https://github.com/rvandewater/OMOP_MEDS/blob/main/LICENSE)

<!-- --8<-- [end:body] -->
