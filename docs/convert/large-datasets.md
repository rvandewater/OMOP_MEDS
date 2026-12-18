# Large datasets

OMOP_MEDS is built for exports with billions of rows, but it is more resource intensive than
[meds_etl](https://github.com/Medical-Event-Data-Standard/meds_etl): watch your memory, and tune the settings below.
Try a run on a few persons first (`++stage_cfg.limit_subjects=50`, see [Debug on a few persons](index.md#debug-on-a-few-persons-first)).

## Where the time and memory go

| Stage                                                          | Work                                                              | Scales with                                                                              |
| -------------------------------------------------------------- | ----------------------------------------------------------------- | ---------------------------------------------------------------------------------------- |
| `omop_pre_meds`                                                | joins every table to its concepts, one table at a time, streaming | the largest table; [batching](#batching-large-tables)                                    |
| `convert_to_parquet` ... `merge_to_MEDS_cohort` (MEDS-Extract) | rewrites the tables, shards them by subject and builds the events | subjects per shard; [workers](#parallel-workers)                                         |
| `omop_codes_metadata`                                          | one rewrite of each data shard; one row per code                  | the data shards, [in parallel](#rewriting-the-data-shards); the number of distinct codes |
| `sumeds_enrich`                                                | one row per code                                                  | the number of distinct codes                                                             |

`omop_pre_meds` and `sumeds_enrich` run as a single process; MEDS-Extract's stages can run in parallel, and
`omop_codes_metadata` rewrites the data shards in parallel on its own.

### Rewriting the data shards

`omop_codes_metadata` rewrites every data shard once, to give every event of a visit the visit's columns
(`visit_specialty_on_all_events`, `visit_columns_on_all_events`) and to leave out the columns of options that are
off (found empty from the Parquet footers, without reading the data). It needs no setting:

- **Workers**: shards are rewritten in worker processes, largest first, as many as fit in the job's CPUs and in
    65% of its memory (LSF's `LSB_DJOB_NUMPROC`, SLURM's variables, the cgroup's limits and CPU affinity, as the
    [pre-check](precheck.md) detects them), each with its share of the CPUs as `POLARS_MAX_THREADS`. Fewer run at
    once when a worker's measured peak memory shows they do not fit, and a killed worker (out of memory) halves
    them. The log says what it chose, e.g.
    `omop_codes_metadata: 1298 data shards, 412 already done, 886 to rewrite: 8 workers (8 CPUs LSB_DJOB_NUMPROC, ...)`.
- **Resume**: each shard done is recorded in `$MEDS_DIR/omop_codes_metadata/data_shards.jsonl`. When the job is
    killed during the stage, rerunning the same command skips the shards already rewritten; other settings start
    over.

The output is the same with any number of workers.

## Batching large tables

`omop_pre_meds` streams every table through Polars. Very large tables (Polars has trouble with billions of rows in
one lazy query, even when streaming) can be processed in batches of their Parquet shards, each written as one part
of a `omop_pre_meds/<table>/` directory. Batching reduces memory use, but increases the runtime, so use it with
caution.

| Option                            | Default                            | Meaning                                                                                         |
| --------------------------------- | ---------------------------------- | ----------------------------------------------------------------------------------------------- |
| `pre_meds_chunked_tables`         | `[measurement, observation, note]` | tables eligible for batching                                                                    |
| `pre_meds_batching_row_threshold` | `10000000`                         | batch a table only above this many rows (from Parquet metadata); 0 batches every eligible table |
| `pre_meds_batch_mode`             | `auto`                             | `per_shard`, `by_shards`, `by_rows`, or `auto` (below)                                          |
| `pre_meds_batch_size_shards`      | `1`                                | shards per batch in `by_shards` mode                                                            |
| `pre_meds_batch_input_rows`       | `10000000`                         | rows per batch in `by_rows` mode: shards are added to a batch until it reaches this many        |

- `per_shard` processes one shard at a time; `by_shards` a fixed number of shards; `by_rows` whole shards up to a
    row budget.
- `auto` uses `by_rows` when `pre_meds_batch_input_rows` is above 0, else `by_shards` when
    `pre_meds_batch_size_shards` is above 1, else `per_shard`. With the defaults it is `by_rows`.
- Batching needs **Parquet** input: row counts come from the Parquet footers. In a directory with both formats, CSV
    shards take precedence and are read as one table. Convert large CSV tables to Parquet first (see
    [Input files](input-formats.md)).
- A file with more rows than `pre_meds_batch_input_rows`, a single-file table (as a Redivis download writes each
    table) or a large shard, is read in consecutive row ranges of that many rows, each a batch. Without a row budget, a
    single-file table uses `pre_meds_batching_row_threshold` rows per range and shards are not split.

```bash
meds-extract-run spec=OMOP output_dir=$MEDS_DIR do_download=false input_dir=$OMOP_DIR \
	"overrides=['++stage_cfg.pre_meds_batch_mode=by_rows','++stage_cfg.pre_meds_batch_input_rows=5000000']"
```

Batching does not change the output, so the batching options are not recorded in `dataset.json`.

A file written in many small row groups has a large Parquet footer (INSPECT's `measurement.parquet`: 140,000 row
groups, a 358 MiB footer). Reading it costs several times its footer in memory, once per row range, whatever the
batch size, and that memory stays in use for the rest of pre-MEDS. So pre-MEDS first rewrites a single-file table
whose footer is above 64 MB with larger row groups, in a child process whose memory is returned when it exits,
reads the rewrite, and deletes it when done (`pre_meds_rewrite_large_footers: false` turns this off). On INSPECT,
the rewrite of `measurement` (footer 358 MiB to 4.6 MiB) takes 16 s with a 1.9 GB peak, and until
`condition_occurrence` is written the peak falls from 10.2 GB to 7.3 GB and the time from 68 s to 34 s. It needs
disk space for a copy of the table in the pre-MEDS directory. A shard with a large footer is not rewritten (pre-MEDS
warns); rewrite it once yourself:

```bash
python -c "import polars as pl; pl.scan_parquet('part-0.parquet').sink_parquet('part-0_new.parquet')"
```

## Subjects per shard

MEDS-Extract splits the subjects into shards of 10,000 by default; per-stage memory is bounded by the number of
subjects per shard. Fewer, larger shards lower the overhead of parallel workers on big machines; smaller shards
lower the memory per worker:

```bash
meds-extract-run spec=OMOP ... "overrides=['++stage_cfg.n_subjects_per_shard=100000']"
```

The first MEDS-Extract stage, `convert_to_parquet`, rewrites each pre-MEDS Parquet table once, keeping only the
columns the event config reads.

## Parallel workers

With `OMOP_MEDS[local_parallelism]` ([hydra-joblib-launcher](https://hydra.cc/docs/plugins/joblib_launcher/)),
pass a stage runner file that sets the number of workers:

```bash
printf 'parallelize:\n  n_workers: 8\n  launcher: joblib\n' > runner.yaml
meds-extract-run spec=OMOP output_dir=$MEDS_DIR do_download=false input_dir=$OMOP_DIR stage_runner_fp=runner.yaml
```

Each worker processes shards on its own, so memory use grows with the number of workers. Parallelism is a runner
argument rather than a spec option: a worker count is a property of the machine, not of the dataset (see
[MEDS-Extract](https://github.com/mmcdermott/MEDS_extract#passing-knobs-through-to-the-children)).

### SLURM

With `OMOP_MEDS[slurm_parallelism]` ([hydra-submitit-launcher](https://hydra.cc/docs/plugins/submitit_launcher/)),
the workers become SLURM jobs. The runner file passes `launcher_params` to the launcher; adapt them to your cluster:

```yaml
# runner.yaml
parallelize:
  n_workers: 16
  launcher: submitit_slurm
  launcher_params:
    timeout_min: 240
    cpus_per_task: 4
    mem_gb: 32
    partition: compute
```

Run `meds-extract-run` itself from a login node or a small job: it submits the workers and waits for them. The suMEDS
enrichment needs internet; on compute nodes without it, see
[Sites without internet](code-metadata.md#sites-and-compute-nodes-without-internet).

## Memory and row counts

- The default Polars build indexes at most 2³² rows per frame. For larger tables install `OMOP_MEDS[large_data]`
    (`polars[rt64]`).
- Keep `measurement`, `observation` and `note` as directories of Parquet shards, so they can be batched.
- Running out of memory in `omop_pre_meds`: lower `pre_meds_batch_input_rows`. In MEDS-Extract's stages: lower
    `n_subjects_per_shard` or the number of workers.
- A failed run keeps its finished stages: fix the setting and start the same command again to resume.
