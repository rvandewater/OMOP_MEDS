# Visits, visit_detail and care sites

## Visits

Each [`visit_occurrence`](https://ohdsi.github.io/CommonDataModel/cdm54.html#visit_occurrence) row becomes two
events, coded by the visit concept (standard `visit_concept_id`, else `visit_source_concept_id`):

| Event | Code                                 | Time                                                  | `text_value`         |
| ----- | ------------------------------------ | ----------------------------------------------------- | -------------------- |
| start | `Visit//IP//start` (inpatient visit) | `visit_start_datetime`, else `visit_start_date` 00:00 | the care site's name |
| end   | `Visit//IP//end`                     | `visit_end_datetime`, else `visit_end_date` 23:59:59  |                      |

A start with an unknown time is placed at the start of its date, so the admission stays before that day's events
(see [Date-only and midnight times](times.md#unknown-times)).

Every event of a table with a `visit_occurrence_id` (conditions, drugs, procedures, devices, measurements,
observations, notes, visit details) carries it in the MEDS `visit_occurrence_id` column, so events can be grouped by
visit. See the Book of OHDSI on [visits](https://ohdsi.github.io/TheBookOfOhdsi/CommonDataModel.html#visitOccurrence)
and the [THEMIS visit conventions](https://ohdsi.github.io/Themis/visit_occurrence.html).

### Persons without visits

`visit_occurrence` is required (see [Missing tables](vocabulary.md#clinical-tables)). By default every person is
converted, and the persons without a visit are counted in the log. To keep only persons with at least one visit:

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
