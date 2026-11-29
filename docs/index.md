# OMOP_MEDS

<p align="center">
  <img src="assets/omop_to_meds_logo.svg" alt="OMOP to MEDS logo" width="420">
</p>

**OMOP_MEDS converts an [OMOP Common Data Model](https://ohdsi.github.io/CommonDataModel/) (CDM) dataset into the
[Medical Event Data Standard (MEDS)](https://medical-event-data-standard.github.io/).** It is one
[MEDS-Extract](https://github.com/mmcdermott/MEDS_extract) spec, registered as `OMOP`, plus three OMOP-specific
stages: it joins every clinical table to its concepts, times each event without leaking information, and describes
every code from the OMOP vocabulary.

- **OMOP CDM [5.3](https://ohdsi.github.io/CommonDataModel/cdm53.html),
    [5.4](https://ohdsi.github.io/CommonDataModel/cdm54.html) and
    [5.5](https://ohdsi.github.io/CommonDataModel/cdm55.html)**, read through the
    [`omop_schema`](https://github.com/rvandewater/omop_schema) package.
- **CSV, gzipped CSV and Parquet**, single files or directories of shards, upper-case headers included.
- **MEDS 0.4** output: `data/`, `metadata/codes.parquet`, `metadata/dataset.json` and
    `metadata/subject_splits.parquet`.
- **Provenance**: `dataset.json` records which OMOP_MEDS version, options and input tables built the dataset.

## The quickest working command

```bash
pip install OMOP_MEDS
meds-extract-run spec=OMOP output_dir=./demo_meds dataset_key=demo
```

This downloads the public [MIMIC-IV OMOP demo](https://physionet.org/content/mimic-iv-demo-omop/0.9/) (~11 MB)
from PhysioNet and writes a MEDS dataset to `./demo_meds`. For your own OMOP export:

```bash
export OMOP_VERSION=5.4 # 5.3, 5.4 or 5.5
meds-extract-run spec=OMOP output_dir=/path/to/meds do_download=false input_dir=/path/to/omop \
	dataset_version=1.0 "overrides=['etl_metadata.dataset_name=MY_OMOP_DATASET']"
```

## Where to go next

<div class="grid cards" markdown>

- **[Getting started](getting-started/index.md)**

    Install the package, convert the MIMIC-IV demo and read the MEDS output.

- **[Convert your OMOP data](convert/index.md)**

    One page per situation: OMOP versions, file formats, missing vocabulary tables, source concepts, date-only
    times, notes, visits, large datasets.

- **[Tutorial: custom configs for your site](tutorials/custom-config.md)**

    Change which tables and events are converted with your own copy of the spec.

- **[Concepts and reference](reference/index.md)**

    How codes are built, the event config, every stage option, the time-handling rules and the API.

</div>

## Background reading

| Topic                                   | Where                                                                                                                                          |
| --------------------------------------- | ---------------------------------------------------------------------------------------------------------------------------------------------- |
| The OMOP CDM tables and fields          | [OHDSI CommonDataModel](https://ohdsi.github.io/CommonDataModel/), [conventions](https://ohdsi.github.io/CommonDataModel/dataModelConventions.html) |
| OMOP in depth                           | [The Book of OHDSI](https://ohdsi.github.io/TheBookOfOhdsi/), chapters [CDM](https://ohdsi.github.io/TheBookOfOhdsi/CommonDataModel.html) and [Standardized Vocabularies](https://ohdsi.github.io/TheBookOfOhdsi/StandardizedVocabularies.html) |
| ETL conventions agreed by the community | [THEMIS](https://ohdsi.github.io/Themis/)                                                                                                       |
| OMOP vocabularies                       | [Athena](https://athena.ohdsi.org), [Vocabulary wiki](https://github.com/OHDSI/Vocabulary-v5.0/wiki)                                             |
| MEDS                                    | [MEDS website](https://medical-event-data-standard.github.io/), [schemas](https://github.com/Medical-Event-Data-Standard/meds#the-schemas)       |
| The extraction framework                | [MEDS-Extract](https://meds-extract.readthedocs.io/en/latest/), [MEDS-Transforms](https://meds-transforms.readthedocs.io/en/latest/)               |
| Code metadata enrichment                | [suMEDS](https://github.com/rvandewater/SumMEDS)                                                                                                 |

## Acknowledgements

We gratefully acknowledge the developers of the first OMOP MEDS ETL,
[meds_etl](https://github.com/Medical-Event-Data-Standard/meds_etl), from which we took inspiration. See
[Differences with meds_etl_omop](reference/meds-etl-omop.md).

## Citation

If you use this ETL for your research, please cite it through its Zenodo DOI
([10.5281/zenodo.15132444](https://doi.org/10.5281/zenodo.15132444)); GitHub's "Cite this repository" button uses
the same record:

```bibtex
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
