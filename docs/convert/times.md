# Date-only and midnight times

OMOP requires an event's date but not its time: every event table has a required `<x>_date` and an optional
`<x>_datetime`. For an unknown time of day, the CDM gives two conventions:

- its [general conventions](https://ohdsi.github.io/CommonDataModel/dataModelConventions.html#time-span-of-available-data)
    fill the time with **00:00:00** ("if time is unknown the default time of 00:00:00 should be chosen");
- its field-level conventions (e.g. [`condition_occurrence`](https://ohdsi.github.io/CommonDataModel/cdm54.html#condition_occurrence))
    leave `<x>_datetime` **NULL**.

Exports follow either, or both, often per source system: billing diagnoses and problem lists are date-only, lab
results are timed to the minute. OMOP_MEDS covers sources that follow either.

## Why it matters

A model that predicts at a given time may only see events that happened before it. An event placed at 00:00 on its
date sorts before everything else that day, so a diagnosis billed after discharge would be visible to a prediction
made that morning: a temporal leak.

The rules below place an event within its own date. A row whose date is not when it became known, such as a
billing code or a discharge diagnosis that the source dates at the visit's start, needs more:
[`billing_leak_guard`](record-type.md#billing-and-discharge-times-billing_leak_guard), on by default since 0.7.0,
moves such rows to their visit's end after these rules.

## Unknown times

A time is **unknown** when its `<x>_datetime` is empty, or exactly 00:00:00 when
[`midnight_is_unknown_time`](#midnight-times-midnight_is_unknown_time) says so. An event with an unknown time is timed:

| Event                                                                                                                                                             | Unknown time becomes                                                                                                                   |
| ----------------------------------------------------------------------------------------------------------------------------------------------------------------- | -------------------------------------------------------------------------------------------------------------------------------------- |
| point events and results, interval ends, era starts and ends (conditions, drugs, devices, procedures, measurements, observations, specimens, eras), deaths, notes | **23:59:59** on its date: the latest time it can have happened, so it never leaks into the rest of its day                             |
| starts of the intervals that anchor the others: `visit_occurrence`, `visit_detail`, `observation_period`                                                          | **00:00** on its date, so an admission stays before that day's events: an early anchor gives a prediction less information, never more |
| `MEDS_BIRTH`                                                                                                                                                      | unchanged: [THEMIS](https://ohdsi.github.io/Themis/missing_birthdatetime.html) sets an unknown birth time to midnight                  |

An observation period from 00:00 on its first date to 23:59:59 on its last holds every event of those days, as the
CDM requires ("no record can be outside of a valid OBSERVATION_PERIOD"). Events of the same code and value on the
same date with unknown times become identical rows, which MEDS keeps once.

```yaml
# event_configs.yaml
measurement:
  measurement:
    # the datetime, else the end of the date
    time: $measurement_datetime ?? ($measurement_date @ 11:59:59 p.m.)
visit_occurrence:
  visit:
    # an anchoring start: the datetime, else the start of the date
    time: $visit_start_datetime ?? $visit_start_date
```

The full rule set is in [Time handling](../reference/time-handling.md).

!!! info "New in 0.7.0"

    The start-of-day fallback for visit, `visit_detail` and observation-period starts, the end-of-day fallback for
    eras and observation-period ends, and `midnight_is_unknown_time` came with
    [PR #60](https://github.com/rvandewater/OMOP_MEDS/pull/60) ([#54](https://github.com/rvandewater/OMOP_MEDS/issues/54)),
    after the 0.6.0 release. In 0.6.x, every empty `<x>_datetime` fell back to 23:59:59, eras and observation
    periods were timed at 00:00, and midnights were always kept.

## Midnight times: `midnight_is_unknown_time`

```bash
meds-extract-run spec=OMOP ... "overrides=['++stage_cfg.midnight_is_unknown_time=auto']"
```

- **`false`** (default) keeps every midnight, as [meds_etl](https://github.com/Medical-Event-Data-Standard/meds_etl)
    does. If the source fills unknown times with midnight, those events sort before the rest of their day and can leak
    into predictions made that day; the run's log says so.
- **`auto`** decides from the data. A real time is no more likely to be 00:00:00 than another whole hour, but a
    date-only source (billing, problem lists, histories) puts every row there. So each `<x>_datetime` column is judged
    per [`<x>_type_concept_id`](https://ohdsi.github.io/Themis/type_concepts.html), the provenance of its rows: its
    midnights are unknown times when 00:00:00 is at least 5 times as common as the mean of the other 23 whole hours
    (with one pseudo-count per hour, so a handful of midnights is no evidence). A type concept with fewer than 1,000
    rows is judged with its whole column. This takes one extra streaming pass over each table's datetime and type
    columns (batch by batch for batched tables). Every decision is logged and recorded in `metadata/dataset.json`
    under `omop_meds.midnight_decisions`: the table, column and type concept (null: the whole column), its rows, the
    share at 00:00:00, the ratio to the other whole hours and the verdict. The thresholds are
    `MIDNIGHT_EXCESS_RATIO` and `MIN_GROUP_ROWS` in [`OMOP_MEDS.unknown_times`](../api/OMOP_MEDS/unknown_times.md).
- **`true`** treats every midnight as unknown. A real event at midnight then moves to 23:59:59 the same day.

On Stanford's STARR-OMOP (EHRSHOT, INSPECT), `auto` finds date-only sources (encounter and billing diagnoses,
billing procedures, histories, medication orders) next to timed ones (lab results, medication administrations) whose
midnights are as common as other hours. On the public MIMIC-IV OMOP demo it keeps every midnight.

A note whose `note_datetime` is a midnight judged unknown has an unknown time: it is timed at 23:59:59 on its
`note_date`, and its last edit overrides that only when it is later (see [Notes](notes.md)). The
[pre-check](precheck.md) profiles a source and recommends a value.

!!! tip "Checking a new export"

    A run with `auto` on a [few persons](index.md#debug-on-a-few-persons-first) shows, in `midnight_decisions`, which
    columns and type concepts look date-only. `true` fits an export whose every midnight is filled in; `false`
    reproduces a build made before 0.7.0. To convert a subset or more data with the decisions of an earlier build,
    see [Rebuild with the settings of a build](index.md#rebuild-with-the-settings-of-a-build).

## Ends before their starts

Some exports record a visit end before the visit's start, nearly always on the start's date with an end at
00:00:00: a placeholder for an unknown discharge time on a visit whose start is timed. Kept as is, such a visit's
`//end` event would come before its `//start`, and so reveal at admission that the stay is short: a temporal leak, for
any task that predicts from the admission on. A midnight end before a timed start remains even with
`midnight_is_unknown_time: false`, and an end at another time before the start remains with every setting.

So, by default and with every `midnight_is_unknown_time`, the ends of
[`visit_occurrence`](https://ohdsi.github.io/CommonDataModel/cdm54.html#visit_occurrence) and
[`visit_detail`](https://ohdsi.github.io/CommonDataModel/cdm54.html#visit_detail) rows are compared with their start
as its event is timed (`<x>_start_datetime`, else `<x>_start_date` at 00:00, after the midnight rules):

| End                                              | Becomes                                                                                                            |
| ------------------------------------------------ | ------------------------------------------------------------------------------------------------------------------ |
| `<x>_end_datetime` before the start              | an unknown end time: the end of `<x>_end_date` (**23:59:59**), as an empty `<x>_end_datetime`                      |
| `<x>_end_date` before the start date (an error)  | **the start**: a zero-length visit, rather than a made-up length (`<x>_end_datetime` and `<x>_end_date` both move) |
| on or after the start, or without `<x>_end_date` | unchanged                                                                                                          |

A site that takes its visit times from other columns
([`start_datetime_cols`, `end_datetime_cols`](../reference/options.md#start-and-end-datetime-columns)) has them
compared and corrected in the same way. The run's log counts the rows changed, per table, and the
[pre-check](precheck.md)'s `end_before_start` counts them on the input before a run. Every event timed at the visit
end moves with it. The OHDSI [Data Quality Dashboard](https://ohdsi.github.io/DataQualityDashboard/) flags such
rows with its `plausibleStartBeforeEnd` check.

!!! warning "Upgrading"

    These ends were kept before 0.7.0, so a build of such an export now has later visit ends: tasks that end or
    trigger at a discharge (e.g. an ACES `hospital_discharge` predicate on `//end`) can change.

## Implausible dates

Exports also carry dates that are not when anything happened, and the conversion keeps them by default:

- **future events**: scheduled appointments (a visit booked for next month is in the export as a visit), planned
    drug ends and other planned dates after the export date. A model trained on them sees the future: a
    prediction made on the export date would know which patients have a follow-up booked.
- **placeholders**: far-past dates for a missing date (such as 1900-01-01, or a birth year of 1900) and far-future
    ones (a visit or drug ending on 2099-12-31).
- **events before birth**: a wrong or placeholder birth date, or prenatal records filed under the child.

The [post-check](postcheck.md) counts them (checks `life` and `after_release`). These `omop_codes_metadata` options
drop them, with the `event_times` check of [meds_data_quality](https://github.com/rvandewater/meds_data_quality), in
the rewrite of the data shards the stage makes anyway (no extra pass). All are off by default, and every OMOP
version behaves the same.

| Option                           | Drops                                                                                                                                                           |
| -------------------------------- | --------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `event_time_min`                 | timed events before this ISO date or datetime (`before_min`)                                                                                                    |
| `event_time_max`                 | timed events after this ISO datetime, or after the end of this date; `dataset_version` takes the build's `dataset_version=` (the end of that day) (`after_max`) |
| `drop_events_before_birth`       | timed events earlier than the subject's `MEDS_BIRTH` time minus `birth_margin_days` (`before_birth`)                                                            |
| `birth_margin_days`              | (default 0) how many days before birth are still kept: e.g. `270` keeps prenatal records                                                                        |
| `report_placeholder_birth_years` | nothing: with one of the options above on, the persons born in these years (default `[1900]`) or before `event_time_min`'s year are counted                     |

Untimed (static) events, such as gender or race, and the `MEDS_BIRTH` and `MEDS_DEATH` events are never dropped, and
no person is dropped: a person with a placeholder birth year keeps their events, and is counted so that you can
decide (for example exclude them in your cohort definition). An event that breaks several rules is counted under the
first of `before_min`, `after_max`, `before_birth`. A visit column given to every event of a visit
([`visit_columns_on_all_events`](visits.md#provider-specialty)) still comes from the visit's start event when the
start event is dropped.

For most exports we recommend:

```bash
meds-extract-run spec=OMOP output_dir=/tmp/omop_meds_output do_download=false input_dir=/path/to/omop_input \
  dataset_version=2026-12-11 \
  "overrides=['++stage_cfg.event_time_min=1900-01-01','++stage_cfg.event_time_max=dataset_version','++stage_cfg.drop_events_before_birth=true']"
```

with `dataset_version=` the export date: `event_time_max: dataset_version` needs it to be a date (or datetime), and
stops with an error before the stage changes any data otherwise. Add `'++stage_cfg.birth_margin_days=270'` for maternal and
neonatal data.

The events are dropped before the stage writes `metadata/codes.parquet` and the
[note text](notes.md#note-text-note_text_output), so these list only the events left. The post-check's
`after_release` still counts the deaths after the export date, which are kept. The counts go to the log and, as
meds_data_quality records them, to a list under `meds_data_quality` in `metadata/dataset.json` (aggregates only;
shortened here):

```json
{
  "check": "event_times",
  "stage": "omop_codes_metadata",
  "action": "drop",
  "settings": {
    "event_time_min": "1900-01-01T00:00:00",
    "event_time_max": "2026-12-11T23:59:59.999999",
    "event_time_max_from": "dataset_version",
    "drop_events_before_birth": true,
    "birth_margin_days": 0,
    "report_placeholder_birth_years": [
      1900
    ],
    "group_by": "source_block"
  },
  "counts": {
    "by_group": {
      "visit_occurrence": {
        "after_max": 800
      },
      "...": {}
    },
    "by_reason": {
      "after_max": 900,
      "before_birth": 25,
      "before_min": 10
    },
    "events": 500000,
    "events_dropped": 935,
    "placeholder_birth_year_subjects": 20,
    "...": 0
  },
  "shards": 3,
  "meds_data_quality_version": "0.1.0"
}
```

`by_group` counts per OMOP table (from `source_block`). The counts of each shard are kept in the stage's folder
until the run ends, so a run interrupted and started again records the same totals. The shards are changed in place:
build again to get the dropped events back.

### An existing build

meds_data_quality's `event_times` pipeline applies the same check to a build without converting it again. It writes a
corrected copy and leaves the build as it is; the record is the same, with `stage: dq_filter_event_times`:

```bash
MEDS_transform-pipeline pkg://meds_data_quality.pipelines.event_times.yaml --overrides \
  input_dir=/tmp/omop_meds_output output_dir=/tmp/omop_meds_checked \
  ++stage_cfg.event_time_min=1900-01-01 ++stage_cfg.event_time_max=dataset_version \
  ++stage_cfg.drop_events_before_birth=true
```

A build made without a date as `dataset_version=` needs the export date itself, e.g.
`++stage_cfg.event_time_max=2026-12-11`. `event_times_report.yaml` only counts, and `event_times_sumeds.yaml` also
enriches the codes with suMEDS; see the
[meds_data_quality README](https://github.com/rvandewater/meds_data_quality#pipelines). The pipelines copy
`metadata/codes.parquet` unchanged, so the copy's code metadata can list codes whose events were all dropped.

## Related

- [Notes and leakage-safe note times](notes.md): last-edit timestamps.
- [Differences with meds_etl_omop](../reference/meds-etl-omop.md#prior-art-on-unknown-times): how meds_etl and FEMR
    handle unknown times.
- [Post-check](postcheck.md): counts events before birth and after the export date.
- THEMIS conventions on [dates](https://ohdsi.github.io/Themis/tag_dates.html) and
    [observation periods for EHR data](https://ohdsi.github.io/Themis/obs_periods_for_ehr.html).
