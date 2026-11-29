# Input files and formats

OMOP_MEDS reads the input tables with [`omop_schema`](https://github.com/rvandewater/omop_schema)
(`omop_schema.scan.scan_table`), which holds the table schemas of OMOP CDM 5.3, 5.4 and 5.5, checked against the
official [CDM specification](https://ohdsi.github.io/CommonDataModel/). Every column gets its CDM type, so an
export's own typing does not matter.

## Where the tables are

`input_dir` holds one entry per OMOP table, named after the table in lower case, as the CDM names it:

```text
omop/
├── person.csv               # a single file
├── visit_occurrence.csv.gz  # gzipped CSV
├── measurement/             # a directory of shards
│   ├── part-0000.parquet
│   └── part-0001.parquet
├── concept.parquet
└── concept_relationship.parquet
```

- **File types**: `.csv`, `.csv.gz` and `.parquet` (`raw_data_extensions` in `configs/pre_MEDS/common.yaml`).

- **Directories of shards**: a directory named after the table holds its shards, as Spark, BigQuery or Redivis
    exports write them. A directory of Parquet shards is read as Parquet, one of CSV shards as CSV.

- **One level down**: if `input_dir` has no `person` table itself, the one directory below it that has one is read
    (e.g. the `1_omop_data_csv` folder of the MIMIC-IV demo download). Two such directories stop the run: point
    `input_dir` at one of them.

- **Table names**: the files must be named after their table, in lower case (`person.csv`, not `PERSON.csv` or
    `cdm_person.csv`). The only prefix recognized is the MIMIC-IV demo's `2b_` (`2b_concept.csv`). For other
    names, make a directory of symbolic links with the OMOP names; the ETL never renames your files:

    ```bash
    mkdir omop_named && for f in /path/to/export/CDM_*.csv; do
    	name=$(basename "$f" .csv); name=${name#CDM_}
    	ln -s "$f" "omop_named/$(echo "$name" | tr '[:upper:]' '[:lower:]').csv"
    done
    ```

A table the input lacks is skipped with a warning (see [Missing and vocabulary tables](vocabulary.md)).

## Columns and types

- **Upper-case headers**: column names are lowercased before the schema is applied, so upper-case headers (as SQL
    Server exports write them) get their types.
- **Extension columns**: columns outside the schema, such as the `xtn_note_last_edit_*` columns notes need for
    [leakage-safe times](notes.md), are kept, also when a table is a directory of Parquet shards. They reach the
    MEDS output only when a table's config lists them; see the [custom configs tutorial](../tutorials/custom-config.md).
- **Dates**: DATE columns written with a midnight time (`2005-05-07 00:00:00`) are read as dates.
- **Strict and permissive typing**: values must fit their OMOP type in CSV files and single Parquet files. Directories
    of Parquet shards are cast permissively (a value that does not fit becomes null), and every schema column is
    added to them, because large exports drift in type from shard to shard.
- **IDs**: OMOP IDs are read as 64-bit integers; `person_id` becomes the MEDS `subject_id` unchanged.

!!! tip "Prefer Parquet for large tables"

    Parquet is read lazily and only its needed columns, and only Parquet tables can be
    [processed in batches](large-datasets.md#batching-large-tables). Convert large CSV exports first, e.g. with
    `pl.scan_csv(...).sink_parquet(...)` in [Polars](https://docs.pola.rs/user-guide/concepts/streaming/).

## Not quite OMOP?

If your schema is non-standard but approximately OMOP, the `omop_schema` package can define your own schema. Which
tables and columns this ETL converts is set in its configs; see the
[custom configs tutorial](../tutorials/custom-config.md) and its
[current limitations](../tutorials/custom-config.md#current-limitations).
