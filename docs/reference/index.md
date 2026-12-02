# Concepts and reference

- **[How a run works](pipeline.md)**: the stages of `meds-extract-run spec=OMOP`, and what each writes.
- **[How codes are built](codes.md)**: `vocabulary_id//concept_code`, the `VISIT_DETAIL//` and era
    prefixes, the `OMOP_<table>//` fallbacks, `UNK`, and `codes.parquet`.
- **[Event config](event-config.md)**: every event the `OMOP` spec makes, table by table.
- **[Stage options](options.md)**: every option of `omop_pre_meds`, `omop_codes_metadata` and `sumeds_enrich`, and
    the keys of the pre-MEDS table configs.
- **[Time handling](time-handling.md)**: how each event gets its time.
- **[Differences with meds_etl_omop](meds-etl-omop.md)**: the choices that differ from the first OMOP MEDS ETL.
- **[Upgrading](upgrading.md)**: what changed in 0.7.0 (codes, times, values, outputs, the removed `OMOP_MEDS`
    command) and in 0.6.0 (the runner, a single pre-MEDS config, MEDS-Extract 0.6).
- **[API reference](../api/OMOP_MEDS/index.md)**: generated from the docstrings.
