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
