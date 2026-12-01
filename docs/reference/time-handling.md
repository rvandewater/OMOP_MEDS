# Time handling

The rules that give every MEDS event its `time`. The reasoning is in
[Date-only and midnight times](../convert/times.md).

## The rule

1. An event is timed by its `<x>_datetime` column, unless its time is unknown.
2. A time is unknown when `<x>_datetime` is empty, or exactly 00:00:00 when
    [`midnight_is_unknown_time`](../convert/times.md#midnight-times-midnight_is_unknown_time) says so (default: never).
3. An unknown time becomes the end of its `<x>_date` (23:59:59): the latest time it can have happened, so it never
    leaks into the rest of its day. This holds for point events and results, every interval end, era starts and ends,
    deaths and notes.
4. The starts of the intervals that anchor the others, visits, visit details and observation periods, become the
    start of their date (00:00) instead, so an admission stays before that day's events.
5. A visit or `visit_detail` end before its start is an unknown time too: it becomes the end of its end date
    (23:59:59). An end date before the start date puts the end at the start. See
    [Ends before their starts](../convert/times.md#ends-before-their-starts).
6. `MEDS_BIRTH` is unchanged, and static facts (gender, race, ethnicity) have no time (`null`), as MEDS requires.

OMOP requires an event's date but not its datetime
([conventions](https://ohdsi.github.io/CommonDataModel/dataModelConventions.html#time-span-of-available-data)), which
is why the date is the fallback. These rules are those of 0.7.0 (unreleased, on `main`); see the
[0.6.x rules](../convert/times.md#unknown-times).

## Per event

| Event                                         | `time` when known                                                                                                   | Unknown time                                                                                            |
| --------------------------------------------- | ------------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------------------------------------------------------- |
| `MEDS_BIRTH`                                  | `birth_datetime`                                                                                                    | `year_of_birth`-`month_of_birth`-`day_of_birth` 00:00; a missing month or day is 1, a missing year 1900 |
| `MEDS_DEATH`                                  | `death_datetime`                                                                                                    | `death_date` 23:59:59                                                                                   |
| `GENDER//`, `RACE//`, `ETHNICITY//`           | none (static)                                                                                                       |                                                                                                         |
| visit start                                   | `visit_start_datetime`                                                                                              | `visit_start_date` **00:00**                                                                            |
| visit end                                     | `visit_end_datetime`, unless before the start                                                                       | `visit_end_date` 23:59:59; the start if that is before it                                               |
| `visit_detail` start                          | `visit_detail_start_datetime`                                                                                       | `visit_detail_start_date` **00:00**                                                                     |
| `visit_detail` end                            | `visit_detail_end_datetime`, unless before the start                                                                | `visit_detail_end_date` 23:59:59; the start if that is before it                                        |
| condition, drug, device start and end         | `<x>_start_datetime` / `<x>_end_datetime`                                                                           | the date at 23:59:59                                                                                    |
| measurement, observation, procedure, specimen | `<x>_datetime`                                                                                                      | `<x>_date` 23:59:59                                                                                     |
| note                                          | `preferred_time`: `note_datetime`, or the last edit if later ([Notes](../convert/notes.md#leakage-safe-note-times)) | `note_date` 23:59:59, or the last edit if later                                                         |
| observation period start                      |                                                                                                                     | `observation_period_start_date` **00:00** (dates only)                                                  |
| observation period end                        |                                                                                                                     | `observation_period_end_date` 23:59:59 (dates only)                                                     |
| era start and end                             |                                                                                                                     | `<x>_era_start_date` / `_end_date` 23:59:59 (dates only)                                                |

## Consequences

- Events of the same code and value on the same date with unknown times become identical rows, which MEDS keeps once.
- An end without a date (e.g. a drug exposure whose `drug_exposure_end_date` is null) gives no end event: MEDS-Extract
    drops events without a time, except static ones.
- Input times have no time zone; they are kept as they are (`datetime[μs]`, naive). OMOP does not record a time zone,
    so a multi-site export should be in one local time.

## How it is implemented

- In the [event config](event-config.md): `time: $<x>_datetime ?? ($<x>_date @ 11:59:59 p.m.)`, or
    `$<x>_start_datetime ?? $<x>_start_date` for an anchoring start.
- In `omop_pre_meds`: midnights judged unknown are nulled before the event config reads them
    ([`OMOP_MEDS.unknown_times`](../api/OMOP_MEDS/unknown_times.md), `null_unknown_midnight` in
    `OMOP_MEDS.pre_meds_utils`).
- In `omop_pre_meds`: visit and `visit_detail` ends before their starts are corrected after the midnights are
    nulled (`correct_end_before_start` in `OMOP_MEDS.pre_meds_utils`).
- In `omop_pre_meds`: deaths and births in `OMOP_MEDS.pre_meds_utils.get_patient_link`, note times in
    `OMOP_MEDS.pre_meds_utils.build_preferred_event_datetime` (see the [API reference](../api/OMOP_MEDS/pre_meds_utils.md)).
- Reading: DATE columns written with a midnight time are read as dates by `omop_schema`; text times are parsed as
    `%Y-%m-%d %H:%M:%S%.f` or `%Y-%m-%d`.
