# Pre-check (`omop-meds-precheck`)

Before converting a new OMOP database, `omop-meds-precheck` profiles the input and the machine and recommends
settings ([#63](https://github.com/rvandewater/OMOP_MEDS/issues/63)):

```bash
omop-meds-precheck --input-dir $OMOP_DIR --output-dir $MEDS_DIR [--omop-version 5.4] [--json report.json]
```

It is read-only (nothing is written into `$OMOP_DIR`), and its report holds only counts, shares, table and column
names and the names of type concepts: never a value from a data table, nor a path (in the JSON). It reports

- the tables, their format (Parquet, CSV, gzipped CSV, shard directories), files, size and rows (from Parquet
    footers; CSV rows are counted for the converted tables), upper-case headers and non-CDM columns
    (`xtn_*`, ...), and missing vocabulary tables;
- the OMOP versions each table's columns fit, e.g. a 5.3-style `visit_detail` (`admitting_source_concept_id`) in a
    5.4 export, and the version most tables fit (ties: the `cdm_source` version, then the lowest);
- per converted table, one streaming pass: its rows, and the share of concept 0 or null in its standard and source
    concept columns (what `prefer_source` chooses between; the pre-check reports it and does not decide);
- whether `care_site`, `visit_detail`, `note` and `provider` have rows;
- the `midnight_is_unknown_time` profile (see [Date-only and midnight times](times.md)): the `auto` verdict of each
    column and type concept, and a recommended value: `true` when every column and type concept with midnights
    fills unknown times with them, `false` when none does, and `auto` when they differ;
- CPUs, RAM (inside a SLURM job, its allocation: `SLURM_CPUS_PER_TASK`, `SLURM_MEM_PER_NODE` or
    `SLURM_MEM_PER_CPU`), and the free disk at the output dir, against a rough estimate of the intermediates
    (about 50 bytes per row of the converted tables: INSPECT's 245M events needed about 12 GB).

It ends with the recommended settings as a `meds-extract-run` command. The data decides `omop_version` and
`midnight_is_unknown_time`, the same on every machine; the machine decides only performance settings, which do
not change the output: `POLARS_MAX_THREADS` (one thread per 6 GB of RAM, at most one per CPU: INSPECT converted
well within 24 GB with 4 threads) and, below 24 GB of RAM, proportionally smaller pre-MEDS batches. The
recommendations are advice: nothing is applied.
