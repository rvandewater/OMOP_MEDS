# INSPECT and EHRSHOT (Redivis)

[INSPECT](https://som-shahlab.github.io/inspect-website)'s EHR data is released on Redivis as OMOP CDM 5.3 tables,
with the OMOP vocabulary (`concept`, `concept_relationship`, ...) included. Download and convert in two commands, so
a re-run of the conversion never downloads again:

1. Export the tables to `$OMOP_DIR` with MEDS-Extract's
    [`redivis` download source](https://github.com/mmcdermott/MEDS_extract/blob/main/src/MEDS_extract/download/README.md),
    which writes each tabular table as `<table>.parquet` (`tables:` is a list of names, or `'*'` for all). It needs a
    Redivis API token for an account with INSPECT access, as `api_token:` or `REDIVIS_API_TOKEN`; keep the `,null`
    default so an unset variable is reported with instructions rather than as an OmegaConf `KeyError`. Pin
    `version:`: an export is reused on a second download only for a pinned version, since Redivis's current version
    can change.

    ```yaml
    # inspect_download.yaml
    sources:
      dataset_version: v1.2
      dataset:
        - type: redivis
          organization: shahlab
          dataset: inspect_ehr:dzc6
          version: ${sources.dataset_version}
          api_token: ${oc.env:REDIVIS_API_TOKEN,null}
          tables: '*'
    ```

    ```bash
    pip install 'OMOP_MEDS[redivis]'
    export REDIVIS_API_TOKEN=... # a token for an account with INSPECT access
    meds-extract-download spec=inspect_download.yaml output_dir=$OMOP_DIR
    ```

2. Check that `concept.parquet` and `concept_relationship.parquet` are in `$OMOP_DIR`. INSPECT's export brings them;
    for an export that lists only the clinical tables, add them as in
    [OMOP data without vocabulary tables](vocabulary.md#omop-data-without-vocabulary-tables).

3. Convert, with downloading turned off:

    ```bash
    export OMOP_VERSION=5.3
    meds-extract-run spec=OMOP output_dir=$MEDS_DIR do_download=false input_dir=$OMOP_DIR \
    	dataset_version=v1.2 "overrides=['etl_metadata.dataset_name=INSPECT']"
    ```

!!! warning "Keep the token out of files you share"

    Use the environment variable, never a token written into the YAML. Both datasets are under a data use agreement:
    keep the downloads and the MEDS output on approved storage.

## EHRSHOT

EHRSHOT's [Redivis dataset](https://redivis.com/datasets/53gc-8rhx41kgt) also ships its data in MEDS
(`EHRSHOT_MEDS.zip`), which needs no conversion: download it with the `redivis` source's `table:` key (a file-index
table, each file checked against its MD5) and `unarchive: auto`. Its OMOP version has the full OMOP tables of the
same patients. If those are tabular tables, they convert like INSPECT; if they are files, download them with `table:`
and point `input_dir` at the OMOP tables.

Both are Stanford [STARR-OMOP](https://med.stanford.edu/starr-omop.html) exports, which fill many unknown times with
midnight; see [Date-only and midnight times](times.md).
