# Post-check (`OMOP_MEDS-postcheck`)

After a conversion, `OMOP_MEDS-postcheck` (also installed as `omop-meds-postcheck`) checks the finished MEDS dataset for temporal leakage and profiles it: the
counterpart of the [pre-check](precheck.md), run on `data/` and `metadata/` rather than on the OMOP input.

```bash
OMOP_MEDS-postcheck --meds-dir $MEDS_DIR [--json report.json] [--omop-dir $OMOP_DIR] [--strict] [--exact]
```

It is read-only. It prints a one-line verdict per check, then the report as YAML; `--json` also writes the report as
JSON, and `--strict` exits with status 1 when a check fails (for a pipeline step after the conversion). It checks
several shards at once, as many as the job's CPUs and memory allow, without options (see
[Large datasets and clusters](#large-datasets-and-clusters)).

## What it checks

Each rule is one function in `OMOP_MEDS.postcheck` (`context_counts`, `guarded_inside_stay`, `death_cause_counts`,
...). The conversion's tests call these functions on the output of small inputs; the post-check calls them on every
shard of a real build and adds the counts up. So a rule is defined once, and a change to it is tested where it is
used. Other rules, e.g. the year of the source's release, are checks of the post-check only. The tests also read the
output with the post-check's `read_events` and `visit_intervals`, and a test checks that the code prefixes, tables
and columns the post-check looks for are the ones the spec writes, so that a renamed code cannot make a check find
nothing and pass.

The post-check shares what it reads with the conversion, not how it converts: it reads `--omop-dir` with the
conversion's loader (any layout the conversion accepts) and builds the codes of the guard's concepts with the
conversion's `join_concept_lookups`, but it never reuses the conversion's timing code (the visit-end correction, the
guard's move), which would let a bug in it pass its own check.

| Check                    | Fails (or warns) when                                                                                                                                                             | Also checked by                                                                                |
| ------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------------------- | ---------------------------------------------------------------------------------------------- |
| `shard_schemas`          | shards differ in their columns or column types (a strict MEDS reader fails on them, a loose one fills or casts silently)                                                          | MEDS layout; the tests' `read_events`                                                          |
| `sorted`                 | a shard is not sorted by subject, then time (untimed events first)                                                                                                                | MEDS layout                                                                                    |
| `splits`                 | a subject is in more than one split or shard, or its split is not the one in `subject_splits.parquet`                                                                             | MEDS layout                                                                                    |
| `untimed`                | an event other than gender, race and ethnicity has no time (it would be visible at every prediction time)                                                                         | `e2e_synthea_test` (static codes)                                                              |
| `visit_end_before_start` | a visit or `visit_detail` segment ends before it starts                                                                                                                           | `test_end_before_start::test_no_visit_ends_before_it_starts`                                   |
| `context_at_anchor`      | an admission source precedes its visit's (segment's) start, or a discharge destination its end (one at the end of its date, an unknown time, is counted)                          | `test_visit_context` (admission source, discharge destination, unknown times)                  |
| `billing_guard`          | with `billing_leak_guard` on, a row of one of its record types is dated before its visit's end                                                                                    | `test_record_type_leak_guard` (moves only the guarded rows, uses corrected visit ends)         |
| `death_cause_at_death`   | a cause of death precedes `MEDS_DEATH`; warns when later or without a death                                                                                                       | `test_visit_context::test_the_cause_of_death_at_the_death_time`                                |
| `note_nlp_at_note`       | an NLP term precedes its note (by `link_id`)                                                                                                                                      | `test_optional_tables::test_nlp_terms_that_exist_are_timed_at_their_note`                      |
| `preceding_visit`        | the previous visit (`preceding_visit_occurrence_id`) starts after the visit; reports how often it is still running                                                                | `test_visit_context::test_the_previous_visit_is_on_the_visit_start`                            |
| `era_values`             | warns when era start events carry the era's count, which is known only at its end                                                                                                 | [#91](https://github.com/rvandewater/OMOP_MEDS/issues/91)                                      |
| `life`                   | warns on events before birth, or more than 30 days after death ([drop them](times.md#implausible-dates))                                                                          | new                                                                                            |
| `after_release`          | warns on events after the release date: `dataset_version` when it is a date (the export date), else `cdm_source`'s; per table and month ([drop them](times.md#implausible-dates)) | new                                                                                            |
| `codes_metadata`         | warns on codes missing from `codes.parquet`; reports the share without a description                                                                                              | `e2e_demo_test::test_local_e2e_demo_codes_metadata_covers_every_code`                          |
| `record_type_timing`     | information: per table and record type, the shares of events with a visit dated before its start, during it, at its end, within a day after it, or later                          | [Record type](record-type.md), [visits](visits.md#joining-events-on-their-visit)               |
| `observation_periods`    | information: per table, events outside the span of their subject's observation periods                                                                                            | `test_unknown_midnight::test_observation_periods_hold_every_event_of_their_first_and_last_day` |
| `visit_time_sources`     | information: with a `time_source` column on visit events, the shares of visit starts and ends by where their time came from; skipped without it                                   | [Custom visit times](../tutorials/custom-config.md#where-each-visit-time-came-from)            |

`billing_guard` reads the guard's rules from `dataset.json` and builds the codes their concepts get as the conversion
does: `concept_id//32821` for a concept the export's concept table lacks, else, with `--omop-dir`, the concept's
`vocabulary_id//concept_code` (`Type Concept//OMOP4976894`). Without either, the check is skipped and
`record_type_timing` still shows where each record type lies. Both need the `record_type` column, which a build has
only with [`record_type=true`](record-type.md#record-type-record_type) (off by default); without it they are skipped.

What a finished dataset cannot show is left to the tests and to the pre-check: whether a note's last edit was used
(the edit time is not in the output), which midnights were unknown, how many rows the guard moved (the pre-check's
`visit_end_moves` counts them on the input), and the configuration-level tests (loaders, configs, CLI options).

## The profile

Next to the checks, the report profiles the dataset:

- events per split, and subjects per split;
- events per subject, in powers of 2;
- per table: events, share of all events, shares untimed, at 00:00:00 and at 23:59:59 (an unknown time's
    fallback), years spanned, the share with a `numeric_value` and their mean and standard deviation, and the share
    of each other column that is filled;
- events per table and year;
- per table and start/end suffix, the share at 00:00:00 (see [Date-only and midnight times](times.md));
- per table, the number of distinct codes and the most frequent ones (`--top-codes`, 20 by default; 0 leaves them
    out; codes as frequent are listed by name, so that the report does not depend on the order shards are read in);
- codes whose values come in more than one unit (see [Units](../getting-started/output.md#units-one-code-values-in-more-than-one-unit));
- per table, the record types and their shares.

## Privacy: shareable and exact reports

The post-check and the [pre-check](precheck.md) suppress small counts with the same code (`OMOP_MEDS.disclosure`) and
take the same `--exact` and `--min-cell` flags. Both reports hold aggregates only: counts, shares, means, years, and table, column and code names. Neither holds a
subject ID, an exact time, a `text_value` or a path. Its first line says which one it is.

**Shareable (the default).** Review this report before sharing it. Exact totals and overlapping groups can
reveal suppressed counts by subtraction, within one report or across reports.

- counts from 1 to 10 are shown as `"<11"` (`--min-cell` sets the threshold);
- a share is shown as `"<11 rows"` or `"all but <11 rows"` when its rows, or the rest, are that few, or as
    `"<11 rows"` when the whole is, so that a share cannot give a suppressed count back;
- a table's years, and the years listed, only count years with at least 11 events: one stray event's year is not shown;
- the text of a source value in a code, record type or condition status (`<column>_source_value//<text>`, and the
    codes of [`source_value_fallback`](../reference/codes.md#source-values-omop_table_source),
    `OMOP_<table>_SOURCE//<text>`) is replaced by `<text>`;
- only codes built from a concept (described in `codes.parquet`) are listed by name, never one built from a source
    value;
- units are counted per code, but not named: a unit falls back to the export's `unit_source_value`.

Whether aggregates of a dataset may be shared at all, and with which services, is for its data use agreement to say.

**Exact (`--exact`).** For reading where the data is: exact counts and shares, every code, source-value text, unit
strings, the full span of years, and the minimum and maximum `numeric_value` per table. Do not share it or paste it into
outside services.

## Large datasets and clusters

Every check is within a subject, whose events are all in one shard, so the post-check reads one shard at a time per
process, with lazy Polars queries: memory follows the largest shard, not the dataset. It checks several shards at
once, each in a worker process of its own, and adds their counts up into the same report as one process gives. In a
batch job it needs no options:

```bash
OMOP_MEDS-postcheck --meds-dir $MEDS_DIR --json postcheck.json
```

It logs what it found and how many workers it starts, e.g.

```text
INFO: postcheck: 8 CPUs (LSB_DJOB_NUMPROC), 200.0 GiB (cgroup memory limit); 8 workers x 1 Polars threads, budget 130.0 GiB, ~1.2 GiB per worker for the largest shard (70 MiB)
INFO: postcheck: shard 512/1298 (8 workers): data/train/411.parquet
```

**CPUs and memory** are found as the [pre-check](precheck.md) finds them: the job's allocation (SLURM's
`SLURM_CPUS_PER_TASK` and `SLURM_MEM_PER_NODE`/`SLURM_MEM_PER_CPU`, LSF's `LSB_DJOB_NUMPROC`, the cgroup's CPU quota
and memory limit, the CPU affinity), else the machine's. When it runs in a job whose memory limit it cannot see (e.g.
LSF without cgroups) it warns, and takes the machine's memory: pass the job's memory with `--memory-gb`.

**Workers.** At most one per CPU and per shard, and as many as fit in a memory budget of 65% of the memory (the rest
is headroom for the main process, which holds the counts, the page cache and Polars' spikes). Each worker uses
`CPUs / workers` Polars threads (`POLARS_MAX_THREADS`), so that all of them together use about the CPUs given and
stay within a per-user thread limit. Until a worker's memory is measured, it is estimated at 512 MiB plus 10 times the
size of the largest shard file: on shards with the output's columns, a worker peaked at 4 to 8 times the file size
above the 110 MiB of a process with Polars loaded (0.1 to 0.7 GiB for files of 3 to 140 MiB), so the estimate is
about twice that. The largest shards are checked first, so that the peak shows early. Each worker's peak memory is
measured; when the largest peak times the workers would exceed the budget, fewer shards are checked at once from then
on. A worker process is replaced after 4 shards, so that memory Polars keeps goes back to the system. If a worker is
killed nonetheless (by the kernel's out-of-memory killer, in a cgroup), the shards not done are checked again with
half as many workers. Without `--workers`, datasets under 64 MiB are checked in one process.

| Option           | Default                       | What it does                                                                                                                            |
| ---------------- | ----------------------------- | --------------------------------------------------------------------------------------------------------------------------------------- |
| `--workers N`    | `0`: as many as fit           | at most `N` shards at once (still within the memory budget); `1` checks one at a time in this process, with `POLARS_MAX_THREADS` as set |
| `--memory-gb GB` | the job's, else the machine's | the memory the budget is a share of, when the post-check cannot see the job's                                                           |

Workers spawn fresh Python processes. The main process keeps the `POLARS_MAX_THREADS` it was started with; set it to
the job's CPUs where the scheduler does not pin the job to its CPUs, so that Polars does not start a thread for every
CPU of the node.

On a cluster, each array task can also check every n-th shard and write its partial counts; a last step merges them
into the report. The merged report is the same as that of one run over every shard. Partial files hold counts, and per split a
checksum of the subject IDs (to find a subject in two shards) instead of the IDs.

```bash
#!/bin/bash
#SBATCH --array=0-15
#SBATCH --cpus-per-task=4
#SBATCH --mem=32G
OMOP_MEDS-postcheck run --meds-dir $MEDS_DIR --part ${SLURM_ARRAY_TASK_ID}/16 \
    --partial-out $WORK/postcheck/part_${SLURM_ARRAY_TASK_ID}.json
```

```bash
# After the array: one report.
OMOP_MEDS-postcheck merge --meds-dir $MEDS_DIR --json postcheck.json $WORK/postcheck/part_*.json
```

Each task checks its shards with the workers its allocation allows, as above. `merge` refuses partials that share a
shard, and warns when they miss some.

Before it checks any shard, the post-check reads `metadata/`: it stops at once when `dataset.json` is not a JSON
object, or `subject_splits.parquet` or `codes.parquet` lack the columns the report needs (`subject_id` and `split`;
`code`), rather than after hours of checking. A `codes.parquet` without `description` is not an error: `codes_metadata`
warns that its descriptions are missing in metadata, and a shareable report names no code.
