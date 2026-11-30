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

Every table of OMOP CDM 5.4 and where it ends up: the clinical tables become the events of one timeline per person
(`person_id`) in `data/`, the vocabulary describes their codes in `metadata/codes.parquet`, and the dataset
metadata is recorded in `metadata/dataset.json`.

```mermaid
flowchart LR
  %% Every OMOP CDM 5.4 table, and where OMOP_MEDS puts it in the MEDS dataset.
  %% To edit: each table is one node line, id["label"]:::class, in the subgraph of its group.
  %%   - To regroup a table, move its line to another subgraph and change its :::class.
  %%   - The labels on the arrows into the MEDS dataset give the codes of each group.
  %%   - The colours are the classDef lines at the end, one class per group.

  subgraph PERSON["The person"]
    direction TB
    person["<b>person</b><br/>MEDS_BIRTH<br/>GENDER//, RACE//,<br/>ETHNICITY// (no time)"]:::person
    death["<b>death</b><br/>MEDS_DEATH"]:::person
  end

  subgraph CONTEXT["Health-system context"]
    direction TB
    visit_occurrence["<b>visit_occurrence</b><br/>Visit//IP//start<br/>Visit//IP//end"]:::context
    visit_detail["<b>visit_detail</b><br/>VISIT_DETAIL//…//start<br/>VISIT_DETAIL//…//end"]:::context
    care_site["<b>care_site</b><br/>care_site_name"]:::context
    provider["<b>provider</b><br/>VISIT_SPECIALTY//…"]:::context
    care_site & provider -.-> visit_occurrence & visit_detail
  end

  subgraph INTERVALS["Clinical events with an end"]
    direction TB
    condition_occurrence["<b>condition_occurrence</b>"]:::event
    drug_exposure["<b>drug_exposure</b>"]:::event
    device_exposure["<b>device_exposure</b>"]:::event
  end

  subgraph POINTS["Clinical events at one time"]
    direction TB
    measurement["<b>measurement</b><br/>value · unit"]:::event
    observation["<b>observation</b><br/>value · unit · text"]:::event
    procedure_occurrence["<b>procedure_occurrence</b>"]:::event
    specimen["<b>specimen</b><br/>quantity · unit"]:::event
    note["<b>note</b><br/>title · leakage-safe time"]:::event
  end

  subgraph DERIVED["Spans and eras"]
    direction TB
    observation_period["<b>observation_period</b><br/>vocab//code//start<br/>vocab//code//end"]:::derived
    condition_era["<b>condition_era</b><br/>CONDITION_ERA//…//start<br/>CONDITION_ERA//…//end"]:::derived
    drug_era["<b>drug_era</b><br/>DRUG_ERA//…//start<br/>DRUG_ERA//…//end"]:::derived
    dose_era["<b>dose_era</b><br/>DOSE_ERA//…//start<br/>DOSE_ERA//…//end"]:::derived
  end

  subgraph VOCAB["Vocabulary"]
    direction TB
    concept["<b>concept</b><br/>every code, its description,<br/>domain and class"]:::vocab
    concept_relationship["<b>concept_relationship</b><br/>parent codes (Maps to)"]:::vocab
  end

  subgraph META["Dataset metadata"]
    direction TB
    cdm_source["<b>cdm_source</b><br/>source and CDM release"]:::meta
    metadata["<b>metadata</b><br/>site notes"]:::meta
    vocabulary["<b>vocabulary</b><br/>vocabulary version<br/>(if not in cdm_source)"]:::meta
  end

  subgraph SKIPPED["Not converted"]
    direction TB
    cost["cost<br/><i>billing</i>"]:::skipped
    payer_plan_period["payer_plan_period<br/><i>insurance</i>"]:::skipped
    location["location<br/><i>address</i>"]:::skipped
    fact_relationship["fact_relationship<br/><i>links</i>"]:::skipped
    note_nlp["note_nlp<br/><i>NLP</i>"]:::skipped
    episode["episode<br/><i>oncology</i>"]:::skipped
    episode_event["episode_event<br/><i>oncology</i>"]:::skipped
    cohort["cohort<br/><i>analyses</i>"]:::skipped
    cohort_definition["cohort_definition<br/><i>analyses</i>"]:::skipped
    source_to_concept_map["source_to_concept_map<br/><i>ETL</i>"]:::skipped
    concept_ancestor["concept_ancestor<br/><i>suMEDS</i>"]:::skipped
    concept_synonym["concept_synonym<br/><i>synonyms</i>"]:::skipped
    domain["domain<br/><i>lookup</i>"]:::skipped
    concept_class["concept_class<br/><i>lookup</i>"]:::skipped
    relationship["relationship<br/><i>lookup</i>"]:::skipped
    drug_strength["drug_strength<br/><i>dosing</i>"]:::skipped
    %% Invisible links (~~~) only lay these tables out in a grid.
    cost ~~~ payer_plan_period ~~~ location ~~~ fact_relationship
    note_nlp ~~~ episode ~~~ episode_event ~~~ cohort
    cohort_definition ~~~ source_to_concept_map ~~~ concept_ancestor ~~~ concept_synonym
    domain ~~~ concept_class ~~~ relationship ~~~ drug_strength
  end

  subgraph MEDS["MEDS dataset"]
    direction TB
    timeline[("<b>One timeline per subject</b><br/>data/*.parquet<br/>subject_id · time · code<br/>numeric_value · text_value")]:::output
    codes_parquet["<b>metadata/codes.parquet</b><br/>one row per code"]:::output
    dataset_json["<b>metadata/dataset.json</b><br/>provenance"]:::output
  end

  %% Each group flows into the MEDS file it ends up in; the label is the codes it gives.
  PERSON -- "birth, death, static codes" --> timeline
  CONTEXT -- "visits and their segments" --> timeline
  INTERVALS -- "vocab//code//start, //end" --> timeline
  POINTS -- "vocab//code" --> timeline
  DERIVED -- "//start, //end" --> timeline
  VOCAB --> codes_parquet
  META --> dataset_json
  %% Not converted: an invisible link keeps the group below the others.
  SKIPPED ~~~ dataset_json

  classDef person fill:#fde2e4,stroke:#c9184a,color:#1f2937
  classDef context fill:#dcfce7,stroke:#15803d,color:#1f2937
  classDef event fill:#dbeafe,stroke:#1d4ed8,color:#1f2937
  classDef derived fill:#ede9fe,stroke:#6d28d9,color:#1f2937
  classDef vocab fill:#fef3c7,stroke:#b45309,color:#1f2937
  classDef meta fill:#ccfbf1,stroke:#0f766e,color:#1f2937
  classDef output fill:#312e81,stroke:#1e1b4b,color:#ffffff
  classDef group fill:none,stroke:#94a3b8
  class PERSON,CONTEXT,INTERVALS,POINTS,DERIVED,VOCAB,META,SKIPPED,MEDS group
  classDef skipped fill:none,stroke:#9ca3af,color:#6b7280,stroke-dasharray:4 3
```

The diagram shows OMOP CDM 5.4 in this version of OMOP_MEDS. Details:
[which tables are converted](https://rvandewater.github.io/OMOP_MEDS/convert/vocabulary/) and
[how codes are built](https://rvandewater.github.io/OMOP_MEDS/reference/codes/).

One subject's events in time order, in a made-up example:

```mermaid
flowchart LR
  %% A made-up subject: how the tables above meet in one MEDS timeline, oldest first.
  %% Each subgraph is one time; its events are chained with invisible links (~~~) to stack them.
  %% The classes are those of the table diagram: colour an event by the group of its table.
  subgraph T0["no time (static)"]
    direction TB
    gender["GENDER//Female"]:::person ~~~ race["RACE//8527"]:::person
  end
  subgraph T1["1958-04-12"]
    birth["MEDS_BIRTH"]:::person
  end
  subgraph T2["2023-03-02"]
    direction TB
    visit_start["Visit//IP//start"]:::context ~~~ diagnosis["SNOMED//44054006//start"]:::event ~~~ lab["LOINC//718-7<br/>numeric_value 13.2"]:::event ~~~ drug_start["RxNorm//6809//start"]:::event
  end
  subgraph T3["2023-03-06"]
    direction TB
    drug_end["RxNorm//6809//end"]:::event ~~~ visit_end["Visit//IP//end"]:::context
  end
  subgraph T4["2025-08-19"]
    death["MEDS_DEATH"]:::person
  end
  T0 --> T1 --> T2 --> T3 --> T4

  classDef person fill:#fde2e4,stroke:#c9184a,color:#1f2937
  classDef context fill:#dcfce7,stroke:#15803d,color:#1f2937
  classDef event fill:#dbeafe,stroke:#1d4ed8,color:#1f2937
  classDef time fill:none,stroke:#94a3b8
  class T0,T1,T2,T3,T4 time
```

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
