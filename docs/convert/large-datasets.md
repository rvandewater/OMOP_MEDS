# Large datasets

OMOP_MEDS is built for exports with billions of rows, but it is more resource intensive than
[meds_etl](https://github.com/Medical-Event-Data-Standard/meds_etl): watch your memory, and tune the settings below.
Try a run on a few persons first (`++stage_cfg.limit_subjects=50`, see [Debug on a few persons](index.md#debug-on-a-few-persons-first)).

## Where the time and memory go

| Stage                                                          | Work                                                              | Scales with                                           |
| -------------------------------------------------------------- | ----------------------------------------------------------------- | ----------------------------------------------------- |
| `omop_pre_meds`                                                | joins every table to its concepts, one table at a time, streaming | the largest table; [batching](#batching-large-tables) |
| `convert_to_parquet` ... `merge_to_MEDS_cohort` (MEDS-Extract) | rewrites the tables, shards them by subject and builds the events | subjects per shard; [workers](#parallel-workers)      |
| `omop_codes_metadata`, `sumeds_enrich`                         | one row per code                                                  | the number of distinct codes                          |

The OMOP stages run as a single process; MEDS-Extract's stages can run in parallel.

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
- Batching needs a **directory of Parquet shards**: row counts come from the Parquet footers. Single files are
    read as one table. In a directory with both formats, CSV shards take precedence and are read as one table.
    Convert large CSV tables to Parquet shards first (see [Input files](input-formats.md)).
- Shards are never split, so very large shards still form one batch: re-shard them if one does not fit in memory.

```bash
meds-extract-run spec=OMOP output_dir=$MEDS_DIR do_download=false input_dir=$OMOP_DIR \
	"overrides=['++stage_cfg.pre_meds_batch_mode=by_rows','++stage_cfg.pre_meds_batch_input_rows=5000000']"
```

Batching does not change the output, so the batching options are not recorded in `dataset.json`.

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
