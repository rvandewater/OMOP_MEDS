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
- per extension column (every column, of any table of the chosen OMOP version, converted or not, that is no CDM
    column of that version, compared case-insensitively: `xtn_*`, `load_table_id`, `trace_id`, ...), in the same
    streaming pass: its dtype, and the count and share of nulls, of 0 (numeric columns), and of empty or
    whitespace-only strings and the string `"0"` (text columns; CSV columns outside the CDM are read as text),
    and the approximate number of distinct non-null values (`approx_n_unique`, HyperLogLog: memory stays bounded
    for ID-like columns, and the estimate can be off by a few percent), one line per column (see below);
- whether `care_site`, `visit_detail`, `note` and `provider` have rows;
- the `midnight_is_unknown_time` profile (see [Date-only and midnight times](times.md)): the `auto` verdict of each
    column and type concept, and a recommended value: `true` when every column and type concept with midnights
    fills unknown times with them, `false` when none does, and `auto` when they differ;
- CPUs, RAM (inside a SLURM job, its allocation: `SLURM_CPUS_PER_TASK`, `SLURM_MEM_PER_NODE` or
    `SLURM_MEM_PER_CPU`), and the free disk at the output dir, against a rough estimate of the intermediates
    (about 50 bytes per row of the converted tables: INSPECT's 245M events needed about 12 GB).

Extension columns are reported as counts and shares only, never a value, example or minimum of a column; a count
from 1 to 10 shows as `<11`, without its share, which would reveal it. In the text report:

```text
  care_site:
    rows: 60
    extension_columns:
      XTN_DEPT_SPECIALTY_SOURCE_CONCEPT_NAME: String, nulls 15 (0.25), empty 12 (0.2), zero_strings <11, ~<11 distinct
```

The `--json` report has the same counts as fields (`nulls`, `nulls_share`, `zeros`, `empty`, `zero_strings`,
`distinct_approx`, ...).

It ends with the recommended settings as a `meds-extract-run` command. The data decides `omop_version` and
`midnight_is_unknown_time`, the same on every machine; the machine decides only performance settings, which do
not change the output: `POLARS_MAX_THREADS` (one thread per 6 GB of RAM, at most one per CPU: INSPECT converted
well within 24 GB with 4 threads) and, below 24 GB of RAM, proportionally smaller pre-MEDS batches. The
recommendations are advice: nothing is applied.
