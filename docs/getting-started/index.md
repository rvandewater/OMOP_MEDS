# Getting started

Three short steps take you from nothing to a MEDS dataset you understand:

1. **[Install](install.md)** the package (Python 3.11 to 3.13).
2. **[Convert the MIMIC-IV demo](demo.md)**, a public OMOP CDM 5.3 dataset of 100 patients, with one command.
3. **[Read the output](output.md)**: the MEDS layout, `codes.parquet`, `dataset.json` and the subject splits.

Then [convert your own OMOP data](../convert/index.md).

!!! tip "New to OMOP or MEDS?"

    The [OMOP CDM](https://ohdsi.github.io/CommonDataModel/) stores clinical data in fixed tables (`person`,
    `visit_occurrence`, `measurement`, ...) whose facts are *concepts* from standard vocabularies such as SNOMED,
    LOINC and RxNorm; [The Book of OHDSI](https://ohdsi.github.io/TheBookOfOhdsi/CommonDataModel.html) explains it
    well. [MEDS](https://medical-event-data-standard.github.io/docs/intro_pages/intro) stores every subject as a
    sorted list of events (`subject_id`, `time`, `code`, value), the input format of a growing set of
    [machine learning tools](https://medical-event-data-standard.github.io/docs/intro_pages/ecosystem).
