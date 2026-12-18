# Visits, visit_detail and care sites

## Visits

Each [`visit_occurrence`](https://ohdsi.github.io/CommonDataModel/cdm54.html#visit_occurrence) row becomes two
events, coded by the visit concept (standard `visit_concept_id`, else `visit_source_concept_id`):

| Event | Code                                 | Time                                                  | `text_value`         |
| ----- | ------------------------------------ | ----------------------------------------------------- | -------------------- |
| start | `Visit//IP//start` (inpatient visit) | `visit_start_datetime`, else `visit_start_date` 00:00 | the care site's name |
| end   | `Visit//IP//end`                     | `visit_end_datetime`, else `visit_end_date` 23:59:59  |                      |

A start with an unknown time is placed at the start of its date, so the admission stays before that day's events
(see [Date-only and midnight times](times.md#unknown-times)). An end before the start is an unknown end time, at the
end of its date, or at the start when its date is before the start's (see
[Ends before their starts](times.md#ends-before-their-starts)); the same holds for `visit_detail`. A site whose real
visit times are in other columns (check-in, check-out) can have them used instead, before these rules apply (see
[Start and end datetime columns](../reference/options.md#start-and-end-datetime-columns)).

Every event of a table with a `visit_occurrence_id` (conditions, drugs, procedures, devices, measurements,
observations, notes, visit details) carries it in the MEDS `visit_occurrence_id` column, so events can be grouped by
visit. See the Book of OHDSI on [visits](https://ohdsi.github.io/TheBookOfOhdsi/CommonDataModel.html#visitOccurrence)
and the [THEMIS visit conventions](https://ohdsi.github.io/Themis/visit_occurrence.html).

The start event also carries the person's previous visit, `preceding_visit_occurrence_id`, in the column of that name
(null when the source does not fill it). Which visit came before is known at admission, but the previous visit need
not be over: in exports with overlapping visits it can end after this one starts (see
[Joining events on their visit](#joining-events-on-their-visit)).

### Persons without visits

By default every person is converted, and the persons without a visit are counted in the log. An input without a
`visit_occurrence` table converts without visits (see [Missing tables](vocabulary.md#clinical-tables)). To keep only
persons with at least one visit, which needs the table:

```bash
meds-extract-run spec=OMOP ... "overrides=['++stage_cfg.join_on_visit=true']"
```

## visit_detail: ICU stays and transfers

[`visit_detail`](https://ohdsi.github.io/CommonDataModel/cdm54.html#visit_detail) segments of a visit (ICU stays,
ward transfers) become `VISIT_DETAIL//<vocabulary_id>//<concept_code>//start` and `//end` events, e.g.
`VISIT_DETAIL//Visit//OMOP4822460//start` for an ICU stay (concept 32037). The prefix keeps a segment apart from a
visit, as both use the same Visit concepts: a transfer to an inpatient unit is `VISIT_DETAIL//Visit//IP//start`, an
inpatient admission `Visit//IP//start`. The start event has the care site's `care_site_name` as `text_value`, as
visits do, and both carry the `visit_occurrence_id` of the visit they belong to. A segment without a concept is
`VISIT_DETAIL//OMOP_visit_detail//UNK//start`.

Every event of a table with a `visit_detail_id` (conditions, drugs, procedures, devices, measurements,
observations, notes and the segments themselves) carries it in the `visit_detail_id` column, so events can be grouped
by segment. It is null where the export leaves it empty, as many do (Synthea fills it). A site that does not want it
removes the `visit_detail_id` fields from its own copy of the spec (see
[Change an event](../tutorials/custom-config.md#change-an-event)).

## Admission source and discharge destination

Where a person was admitted from and discharged to (`admitted_from_concept_id` / `_source_value` and
`discharged_to_concept_id` / `_source_value`, named `admitting_source_*` and `discharge_to_*` in CDM 5.3) become
events of the visit, and of each `visit_detail` segment:

| Event              | Code                                                                 | Time                                            |
| ------------------ | -------------------------------------------------------------------- | ----------------------------------------------- |
| admitted from      | `ADMITTED_FROM//<vocabulary_id>//<code>`                             | the visit start (else its date, 23:59:59)       |
| discharged to      | `DISCHARGED_TO//<vocabulary_id>//<code>`                             | the visit **end** (else its end date, 23:59:59) |
| segment, from / to | `VISIT_DETAIL_ADMITTED_FROM//...`, `VISIT_DETAIL_DISCHARGED_TO//...` | the segment's start / end                       |

The code is the concept's `vocabulary_id//concept_code`, e.g. `ADMITTED_FROM//CMS Place of Service//23`, else the
free-text source value as `admitted_from_source_value//<text>` (`discharged_to_source_value//<text>`), else, for a
concept missing from the dataset's `concept` table, `concept_id//<id>`, else there is no event. The concepts are described in `codes.parquet` like other codes. The `VISIT_DETAIL_` prefix keeps a segment's
transfers apart from the visit's admission and discharge, as `VISIT_DETAIL//` does for the segments themselves.

- **The destination is known only at discharge**, so its event is at the visit's end, never at its start, where it
    would tell a prediction made during the stay how the stay ends (e.g. discharge to hospice). A visit without an end
    has no destination event.
- **Concept 0 gives no event** unless the row has a source value. The CDM fills concept 0 both when the source does
    not say and, by its conventions, when the person came from or went home, so concept 0 alone cannot be told apart
    from a missing value.
- The source is known at admission, but it is not an anchor like the visit start: with only a start date it is timed at
    the end of that date, as other events are (see [Date-only and midnight times](times.md#unknown-times)).

### Joining events on their visit

`visit_occurrence_id`, `visit_detail_id` and `preceding_visit_occurrence_id` are OMOP row IDs, not events, and an
event carries them from its first moment: a diagnosis made on the first morning of a stay has the stay's
`visit_occurrence_id`, and, through it, the stay's end and discharge destination, which happen later. Each event is
timed when it is known, but a join on these IDs is not. Nor do the IDs bound an event in time: exports link
events dated before their visit's start or after its end, often days after for notes. When building features or labels, join an event only to the
events of its visit (or segment) at or before the prediction time, not to the whole visit; in ACES, use predicates on
the events and their times rather than on the IDs.

## Provider specialty

OMOP keeps specialty only on the provider
([`provider.specialty_concept_id`](https://ohdsi.github.io/CommonDataModel/cdm54.html#provider), "the most common
specialty" of the provider); a care site
[cannot carry one](https://ohdsi.github.io/TheBookOfOhdsi/StandardizedVocabularies.html). With `visit_specialty`
(on by default), a visit's or segment's `provider_id` gives it its provider's specialty as
`<vocabulary_id>//<concept_code>`, e.g. `Medicare Specialty//11` (Internal Medicine), or, without a specialty
concept, as `specialty_source_value//<free text>`. It becomes:

- a `VISIT_SPECIALTY//<specialty>` (`VISIT_DETAIL_SPECIALTY//<specialty>`) event at the start of the visit (segment),
    with its `visit_occurrence_id`, described in `codes.parquet` like other codes. Visit codes themselves, and so
    task predicates on them, are unchanged;
- a `visit_specialty` [extension column](../getting-started/output.md) on the visit's (segment's) start event.

A visit without a provider, or whose provider has no specialty, has neither: there is no `UNK` specialty. A
duplicated provider row cannot multiply visits (the lookup keeps one row per provider), and a missing `provider`
table gives a warning and no specialty. Turn it off with `"overrides=['++stage_cfg.visit_specialty=false']"`.

A specialty text such as `UNKNOWN` or `''`, or a dummy provider (often ID 0) that visits without a provider point
to, would still become a specialty, and so a category that selecting events by specialty matches. A site pre-MEDS
config can declare these as [`placeholder_values` and `placeholder_ids`](../reference/options.md#placeholder-values-and-ids)
(none by default): a visit whose provider's specialty is a placeholder, or whose provider is a placeholder ID, then
has no specialty event or column, as a visit without one. The same settings null placeholder care site names and
leave out a dummy care site.

The events of conditions, drugs, procedures, measurements, observations, devices and notes name their own provider
too, often another one than the visit's. With `provider_specialty` (off by default), they carry its specialty, coded
the same way, in a `provider_specialty` [extension column](../getting-started/output.md); there is no event of it. The
provider is known when the event is recorded. The `provider` table, though, holds one specialty per provider, usually
the current one at the export, which can differ from the specialty at the time of an older event. Turn it on with
`"overrides=['++stage_cfg.provider_specialty=true']"`. It is off by default because it is a text column on the largest
tables: on EHRSHOT, about half of all events carry one, and MEDS-Extract's merge of the events takes noticeably longer
with it.

To give **every event of a visit** its specialty, not only the start event, add
`"overrides=['++stage_cfg.visit_specialty_on_all_events=true']"` (off by default). After extraction, each data shard
fills `visit_specialty` from its visits' start events (a segment's start event keeps its own); events without a
`visit_occurrence_id` stay null. The setting is recorded in `metadata/dataset.json`
(`omop_meds.visit_specialty_on_all_events`).

Other columns of the visit start event can be spread the same way with `visit_columns_on_all_events`, a list of
event columns (empty by default), e.g. a site's department of the visit, to select events by it:
`"overrides=['++stage_cfg.visit_columns_on_all_events=[visit_specialty,dept_specialty]']"`. Each column is filled
in the same pass from the visit's `visit_occurrence` start event, and events that have their own value keep it. Your
spec must put the column on the visit start event (the `visit` event of the `visit_occurrence` block; see
[extension columns from other tables](../tutorials/custom-config.md#extension-columns-from-other-tables-spec-joins)).
A listed column that no event has is skipped with a warning. `visit_specialty_on_all_events: true` adds
`visit_specialty` to the list, and the columns filled are recorded as `omop_meds.visit_columns_on_all_events`.

!!! warning "Which provider a visit names"

    The source decides: "the ETL document should clearly state how they were chosen (attending, admitting, etc.)"
    ([`visit_occurrence.provider_id`](https://ohdsi.github.io/CommonDataModel/cdm54.html#visit_occurrence)). If it
    is a provider known only later in the visit, such as the discharging attending, a specialty at the visit start
    says more than was known then. On STARR (EHRSHOT), the visit's provider appears among the visit's own events on
    its first day for 97.5% of visits (95.8% of inpatient stays of 2 days or more).

## Care sites

[`care_site`](https://ohdsi.github.io/CommonDataModel/cdm54.html#care_site) is not converted into events of its own.
Its `care_site_name` is added to the visit and `visit_detail` start events as `text_value`, joined on
`care_site_id`. Without a `care_site` table, the `care_site_id` is used as the text instead, with a warning; a
missing `care_site` never breaks the run. See also the
[THEMIS care site conventions](https://ohdsi.github.io/Themis/care_site.html).

!!! note "Care site names can identify a site"

    A care site name such as a ward or clinic name can identify the hospital. Check this before sharing a MEDS
    dataset outside your institution.

## Observation periods

[`observation_period`](https://ohdsi.github.io/CommonDataModel/cdm54.html#observation_period) rows become
`<vocabulary_id>//<concept_code>//start` and `//end` events coded by their `period_type_concept_id` (a
`Type Concept` concept, such as "EHR"), at the start and end dates. They mark the span in which
the source could record events ([conventions](https://ohdsi.github.io/CommonDataModel/dataModelConventions.html#time-span-of-available-data),
[THEMIS](https://ohdsi.github.io/Themis/obs_periods_for_ehr.html)), which is useful for censoring and for choosing
prediction times.
