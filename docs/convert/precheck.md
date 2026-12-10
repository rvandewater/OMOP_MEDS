# Pre-check (`OMOP_MEDS-precheck`)

Before converting a new OMOP database, `OMOP_MEDS-precheck` (also installed as `omop-meds-precheck`) profiles the input and the machine and recommends
settings ([#63](https://github.com/rvandewater/OMOP_MEDS/issues/63)):

```bash
OMOP_MEDS-precheck --input-dir $OMOP_DIR --output-dir $MEDS_DIR [--omop-version 5.4] [--json report.json] [--exact] [--quiet] \
    [--cpus 32] [--memory-gb 200]
```

`--output-dir` is optional: it is only checked for free disk space and filled into the recommended command.

While it runs, it logs its progress on stderr (the report goes to stdout): each of its seven steps as it starts,
the table it is reading, and each step's time and the peak memory so far, with the time of day. On an export of
thousands of shards on a shared filesystem (GPFS, NFS, Lustre), reading the shards' Parquet footers takes a large
part of the time; they are read in parallel threads, and each table is scanned once per run. The log holds only
steps, table names, counts, times and memory, never a value. `--quiet` leaves only warnings.

After the conversion, the [post-check](postcheck.md) checks the finished dataset for leakage.

It is read-only (nothing is written into `$OMOP_DIR`), and its report holds only counts, shares, table and column
names and the names of type concepts: never a value from a data table, nor a path (in the JSON). It reports

- the tables, their format (Parquet, CSV, gzipped CSV, shard directories), files, size and rows (from Parquet
    footers; CSV rows are counted for the converted tables), upper-case headers and non-CDM columns
    (`xtn_*`, ...), and missing vocabulary tables;
- the OMOP versions each table's columns fit, e.g. a 5.3-style `visit_detail` (`admitting_source_concept_id`) in a
    5.4 export, and the version chosen, with its `reason` and each version's `votes` (the tables it fits):
    `--omop-version` if given; else the version `cdm_source` declares, unless a table contradicts it; else the
    version most tables fit (ties: the `cdm_source` version, then the lowest). A table contradicts a version when it
    has another version's columns in place of that version's own, none of which it has: a `visit_occurrence` with
    `admitted_from_*` but no `admitting_source_*` contradicts 5.3. Columns of another version beside a version's own
    do not: a 5.3 export with 5.4's `latitude` on `location`, or both names on `visit_occurrence`, is 5.3 with
    columns added, which are kept as extension columns. The report lists them (`added_columns`,
    `contradicting_columns`) against the chosen version;
- `columns_under_both_names`: per converted table, the column pairs the conversion renames (a 5.3 name to its 5.4
    one, `column_renames` of the pre-MEDS config) that the export has under both names, each profiled like an
    extension column. The conversion keeps the new name's column and drops the old one; when the kept one has a
    value in fewer rows than the dropped one (by more than 5 points), a warning says so;
- per converted table, one streaming pass: its rows, and the share of concept 0 or null in its standard and source
    concept columns (what `prefer_source` chooses between; the pre-check reports it and does not decide), and from
    them `codes`: the share of rows coded by their standard concept, by their source concept (no standard one), and
    by neither (`UNK`, or the source value with `source_value_fallback`), with the default order (a standard
    concept missing from the `concept` table also falls back, which the shares do not count);
- per extension column (every column, of any table of the chosen OMOP version, converted or not, that is no CDM
    column of that version, compared case-insensitively: `xtn_*`, `load_table_id`, `trace_id`, ...), in the same
    streaming pass: its dtype, and the count and share of nulls, of 0 (numeric columns), and of empty or
    whitespace-only strings and the string `"0"` (text columns; CSV columns outside the CDM are read as text),
    and the number of distinct non-null values, one line per column (see below);
- whether `care_site`, `visit_detail`, `note` and `provider` have rows;
- the `midnight_is_unknown_time` profile (see [Date-only and midnight times](times.md)): the `auto` verdict of each
    column and type concept, and a recommended value: `true` when every column and type concept with midnights
    fills unknown times with them, `false` when none does, and `auto` when they differ;
- `visit_end_moves`: per table with rows known only at their visit's end (billing and claim records, discharge
    diagnoses), how many [`billing_leak_guard`](record-type.md#billing-and-discharge-times-billing_leak_guard)
    moves to that end (on by default; `moved`: dated before it) and leaves (`not_moved`: no visit end, or already at
    or after it), suppressed like the other counts, with a warning when any would move. It does not count the
    [copies without a visit](record-type.md#copies-without-a-visit) the guard drops, which need the codes the
    conversion builds;
- `source_value_fallback`: per converted table with `source_value_cols`, of its rows with no concept at all but
    with a source value, how many
    [`source_value_fallback`](../reference/codes.md#source-values-omop_table_source) would code (`coded`: their
    value has at least `source_value_min_count`, 11, such rows) and how many would stay `UNK` (`rare`), suppressed
    like the other counts, and the number of distinct values of each (`distinct_coded`, `distinct_rare`; never a
    value). One streaming aggregate per table, with the run's own code. When it would code more than 5% of a table's
    rows, the pre-check recommends the option, with a warning that source values are free text;
- `source_value_lookup`: per converted table with `source_value_cols`, of its rows with no concept at all but with a
    source value, the share whose value is exactly the `concept_code` of concepts of one vocabulary of the `concept`
    table (`one_vocabulary`, and the five largest such vocabularies in `by_vocabulary`), of several vocabularies
    (`several_vocabularies`, which the lookup leaves alone as ambiguous) and of none (`no_match`), suppressed like
    the other counts; only vocabulary IDs, never a value or a code. A vocabulary that matches at least 10% of those
    rows is `suggested`. It is `possibly_chance` when less than 1% of the concepts in the table's own concept
    columns are of it and its matched concepts are not the site's own (concept IDs below 2,000,000,000, the OMOP
    range for local concepts): short source values can equal codes of an unrelated vocabulary, such as condition
    source values that are also RxNorm codes, while a site vocabulary (local procedure codes, say) is plausible even
    when no concept column of the table uses it. The plausible suggestions
    are printed as a
    [`source_value_vocabularies`](../reference/codes.md#source-values-in-a-site-vocabulary-source_value_vocabularies)
    override to check, not added to the recommended command;
- `end_before_start`: per visit table (`visit_occurrence`, `visit_detail`) with start and end dates and datetimes,
    the visits that end before they start, as the run counts them: `end_time_before_start` (an end time before the
    start, typically a 00:00 placeholder on the start date) and `end_date_before_start` (an end date before the
    start date), suppressed like the other counts. They are counted with midnights kept
    (`midnight_is_unknown_time: false`, the default) and, when the recommended value differs, with the midnights it
    nulls nulled first, as a run does: a midnight end nulled as unknown already falls back to the end of its date.
    It is informational, not a warning: `omop_pre_meds` corrects these visits, an end time before the start to the
    end of its date (23:59:59), an end date before the start date to the start (see
    [Ends before their starts](times.md#ends-before-their-starts)), and the [post-check](postcheck.md)'s
    `visit_end_before_start` checks that none is left in the output;
- CPUs, RAM and the free disk at the output dir, against a rough estimate of the intermediates (about 50 bytes
    per row of the converted tables: INSPECT's 245M events needed about 12 GB). CPUs and RAM are a scheduler
    job's allocation where the pre-check can see it, and say where they come from (`cpu_source`, `ram_source`):
    - CPUs: `--cpus`, else SLURM's `SLURM_CPUS_PER_TASK`, else LSF's `LSB_DJOB_NUMPROC`, else the CPU affinity,
        lowered to a cgroup CPU quota;
    - RAM: `--memory-gb`, else SLURM's `SLURM_MEM_PER_NODE` or `SLURM_MEM_PER_CPU`, else the memory limit of the
        process's cgroup (v1 or v2, the lowest on the way up: how LSF, SLURM and containers enforce a job's
        memory), else the physical memory. LSF sets no variable for a job's memory: when it does not enforce it
        through cgroups, the pre-check sees the node's memory and warns inside a job; pass the job's memory with
        `--memory-gb` (and its cores with `--cpus`).

Extension columns are reported as counts and shares only, never a value, example or minimum of a column.

The number of distinct values counts categories (how many department specialties there are), not people, so it
is not suppressed. It is exact (a streaming `unique` of each such column, one column at a time, which holds only
its distinct values) when the HyperLogLog estimate (`approx_n_unique`) is at most 10,000; above that (ID-like
columns such as `trace_id`) it stays the estimate, which keeps memory bounded and can be off by a few percent, and
the text report marks it `~`. In tables of more than 100M rows (`--exact-distinct-max-rows`), every distinct count
stays the estimate: an exact count reads every row once per column, minutes for each billion-row table.

The pre-check applies small-cell suppression to individual metrics using the same code as the
[post-check](postcheck.md#privacy-shareable-and-exact-reports) (`OMOP_MEDS.disclosure`). Review the report before
sharing it. Subtracting overlapping totals can reveal suppressed counts. `--min-cell`
sets the threshold (11), and `--exact` turns suppression off, for a report read where the data is; the report's
`disclosure` says which it is.

- a count from 1 to 10 shows as `<11`;
- a count whose complement, `rows` minus it, is from 1 to 10 shows as `>N` with `N = rows - 11`: with 40,000,000
    rows, 39,999,997 nulls show as `>39999989`, which does not reveal the 3 values;
- if a column's nulls, zeros, empty and `"0"` strings together leave 1 to 10 other rows, the largest of them shows
    as a bound the same way (20 nulls and 17 zeros of 40 rows: nulls `>12`);
- a suppressed count has no share, which would reveal it with `rows` (its `_share` is `null` in the JSON and left
    out of the text);
- the share of concept 0 or null in a standard or source concept column follows the same rules: when it would
    reveal 1 to 10 rows, it shows as `<11 rows` or `all but <11 rows` in place of the share;
- the distinct count bounds the non-null rows from below, so when a column has 1 to 10 non-null rows, or 1 to 10
    rows besides its reported counts, its distinct count shows as `<11` too (or, in the rare case that it is
    above 10, as `null`, "distinct withheld").

The table's `rows` itself is not suppressed: a table with fewer than 11 rows shows its row count. In the text
report (synthetic data):

```text
  care_site:
    rows: 60
    extension_columns:
      XTN_DEPT_SPECIALTY_SOURCE_CONCEPT_NAME: String, nulls 15 (0.25), empty 12 (0.2), zero_strings <11, 4 distinct
  location:
    rows: 40
    extension_columns:
      trace_id: Int64, nulls 28 (0.7), zeros 0 (0.0), 12 distinct
      xtn_rare: String, nulls >29, empty 0 (0.0), zero_strings 0 (0.0), <11 distinct
      xtn_category: String, nulls 0 (0.0), empty 0 (0.0), zero_strings 0 (0.0), 5 distinct
      xtn_flag: Int64, nulls >12, zeros 17 (0.425), <11 distinct
  visit_occurrence:
    rows: 50
    zero_or_null_concepts:
      visit_concept_id: '>39'
      visit_source_concept_id: 1.0
```

The `--json` report has the same counts as fields (`nulls`, `nulls_share`, `zeros`, `empty`, `zero_strings`, ...,
`distinct`, and `distinct_exact`, false for an estimate).

## Expected output

`expected_output` (in the text report: *Expected MEDS output*) says what the conversion will make of the input
with the recommended settings, from what the pre-check measured:

- `subjects` (the `person` rows) and the rows of each converted table (`source_rows`); the MEDS data has more
    events, as visits, drugs and conditions also give end events;
- `codes`: per table, where codes come from (see above);
- `date_only_times`: per CDM datetime column, the share of its rows with a time, and of those the share whose time
    the recommended `midnight_is_unknown_time` treats as unknown, which gives an event at the start or the end of
    its day ([Date-only and midnight times](times.md)); birth times are left out, as they keep their time;
- `unused_precise_times`: extension datetime columns with real times (fewer than 5% midnights, not judged to fill
    unknown times) that the conversion does not read, on tables where a CDM datetime column is mostly dates
    (more than half its times unknown), with the share of rows that have one. A site config can use them, e.g. a
    check-in time as the visit start ([site pre-MEDS configs](../tutorials/custom-config.md#change-the-pre-meds-table-configs));
- `billing_leak_guard_moves` and `visit_end_corrections`: the rows `billing_leak_guard` moves to their visit's end,
    and the visits ending before they start that `omop_pre_meds` corrects, with the recommended setting;
- `empty_optional_tables`: what an empty `care_site`, `visit_detail`, `note` or `provider` leaves out.

The text report also shows the midnight profile by count of type concepts; the type concepts behind each verdict
are in the JSON report (`midnight_decisions`, `midnights`). Without `--output-dir`, or with an empty one (an unset
`$MEDS_DIR`), a warning says the disk check was skipped or measured the current folder.

## Recommended settings

It ends with the recommended settings as a `meds-extract-run` command. The data decides `omop_version`,
`midnight_is_unknown_time` and whether to add `source_value_fallback=true`, the same on every machine; the machine decides only performance settings, which do
not change the output: `POLARS_MAX_THREADS` (one thread per 6 GB of RAM, at most one per CPU: INSPECT converted
well within 24 GB with 4 threads) and pre-MEDS batches (`pre_meds_batch_input_rows` and
`pre_meds_batching_row_threshold`) in proportion to the RAM against those 24 GB: smaller below, larger above (fewer
batches run faster), at most 8 times the defaults (80M rows), an extrapolation from that one run. The
recommendations are advice: nothing is applied.
