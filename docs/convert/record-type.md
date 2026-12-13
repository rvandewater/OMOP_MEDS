# Record type, condition status and billing times

Every OMOP clinical row says where it came from in its `*_type_concept_id` (EHR, EHR billing record, claim, lab,
EHR prescription, ...; the [Type Concept vocabulary](https://github.com/OHDSI/Vocabulary-v5.0/wiki/Vocab.-TYPE_CONCEPT)),
and a diagnosis may say when in the visit it was given in its `condition_status_concept_id` (admitting, primary,
discharge, ...). OMOP_MEDS keeps both as extension columns, and can move the rows known only at the end of their
visit to that end.

## Record type: `record_type`

Every OMOP clinical row says where it was recorded in its type concept, the CDM's
[`<x>_type_concept_id`](https://ohdsi.github.io/CommonDataModel/cdm54.html#condition_occurrence) field: EHR, EHR
billing record, claim, lab result, prescription, ...:

| OMOP table             | Type concept column            |
| ---------------------- | ------------------------------ |
| `condition_occurrence` | `condition_type_concept_id`    |
| `drug_exposure`        | `drug_type_concept_id`         |
| `procedure_occurrence` | `procedure_type_concept_id`    |
| `measurement`          | `measurement_type_concept_id`  |
| `observation`          | `observation_type_concept_id`  |
| `device_exposure`      | `device_type_concept_id`       |
| `specimen`             | `specimen_type_concept_id`     |
| `note`                 | `note_type_concept_id`         |
| `visit_occurrence`     | `visit_type_concept_id`        |
| `visit_detail`         | `visit_detail_type_concept_id` |
| `death`                | `death_type_concept_id`        |

With `record_type` (off by default), the events of these tables (`MEDS_DEATH` for `death`) carry that concept in the
`record_type` [extension column](../getting-started/output.md), as `<vocabulary_id>//<concept_code>`, e.g.
`Type Concept//OMOP4976894` (EHR billing record). It tells a dispensed drug from an administered or prescribed one,
and a billing diagnosis from a problem-list entry.

The concept is looked up in the dataset's own `concept` table, whatever its vocabulary or standard status: many
exports still use the deprecated per-domain type vocabularies (Condition Type, Drug Type, Meas Type, ...), which
are kept as they are. A type concept missing from the concept table is kept as `concept_id//<id>` (the MIMIC-IV
demo's concept table, for one, has no type concepts: its rows are `concept_id//32817`, EHR). Concept 0 gives null.
Turn it on with `"overrides=['++stage_cfg.record_type=true']"`. It is off by default because it is a text column
on almost every event: on EHRSHOT it is the largest optional column in memory, and MEDS-Extract's merge of the events
takes noticeably longer with it. Without it there is no `record_type` column. `billing_leak_guard` reads the type
concepts itself and works either way; the [post-check](postcheck.md) needs the column to verify the guard.

!!! note "Leakage"

    A record type is known when its row is, but it can reveal more than the row itself: "EHR billing record" on a
    diagnosis says that the visit has been billed, which happens at or after discharge. Such rows are often dated
    at the visit's start; see the [leak guard](#billing-and-discharge-times-billing_leak_guard) below.

## Condition status: `condition_status`

Condition events carry the diagnosis's `condition_status_concept_id` in the `condition_status` column, as
`<vocabulary_id>//<concept_code>` (the [Condition Status vocabulary](https://athena.ohdsi.org/search-terms/terms?domain=Condition+Status&standardConcept=Standard&page=1&pageSize=15&query=):
admission, primary, secondary, discharge, preliminary diagnosis, ...); without a known concept, as
`condition_status_source_value//<text>`, else as `concept_id//<id>`: the
[`code` lookup](../reference/options.md#pre-meds-table-configs) `condition_status_concept_id: code` of the pre-MEDS
`condition_occurrence` block, which `record_type` uses too. It is null for every other table.

A discharge-type status (discharge, primary discharge, secondary discharge, primary diagnosis) is settled at
discharge. If the source dates such a diagnosis at the visit's start, both the diagnosis and its status leak into
every prediction made during the stay, unless the leak guard below moves it to the visit's end.

## Billing and discharge times: `billing_leak_guard`

Billing and claim codes, and diagnoses settled at discharge, are assigned at or after discharge but many ETLs date
them at the visit's start. FEMR's Stanford pipeline moves its billing codes to the visit's end for this reason
(`move_billing_codes`). `billing_leak_guard` (on by default) does the same from OMOP's own fields. To keep the
source's times instead, e.g. to reproduce a build made before 0.7.0:

```bash
meds-extract-run spec=OMOP ... "overrides=['++stage_cfg.billing_leak_guard=false']"
```

A row is **known only at its visit's end** when its `*_type_concept_id` or its `condition_status_concept_id` is one
of the concept ids of `known_at_visit_end` in `configs/pre_MEDS/common.yaml`:

| Rule                          | Concepts (default)                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                                               |
| ----------------------------- | ------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------------ |
| `type_concept_id`             | EHR billing record (32821), EHR discharge record (32823), EHR discharge summary (32824), and every claim type: Claim (32810), Claim discharge record (32812), Dental (32816), Facility (32844–32846), Inpatient (32853–32855), Outpatient (32859–32861), Pharmacy (32869), Professional (32871–32873) and Vision claim (32886), with their header and detail concepts                                                                                                                                                                            |
| `type_concept_id` (retired)   | the per-domain type concepts that OHDSI retired in 2020 with the same meaning, which older exports still use: EHR billing diagnosis (Condition Type 32019); the claim header and detail positions of Condition Type and Procedure Type (e.g. Inpatient header - 1st position, 38000200; Outpatient detail - 1st position, 38000267), and Facility header (42865905); Inferred from claim (Procedure, Device, Meas and Observation Type); claim and EHR discharge status (Condition and Observation Type); Discharge summary (Note Type 44814637) |
| `condition_status_concept_id` | Discharge diagnosis (32896), Primary discharge diagnosis (32903), Secondary discharge diagnosis (32909), Primary diagnosis (32902)                                                                                                                                                                                                                                                                                                                                                                                                               |

`type_concept_id` stands for each table's own `*_type_concept_id`. The ids are those of the OMOP Type Concept and
Condition Status vocabularies (2020;
[Vocabulary-v5.0](https://github.com/OHDSI/Vocabulary-v5.0/blob/master/working/manual_changes/2020/2020-08-20.sql)).
Claim authorization, enrolment and cost records are left out, as they are not about the visit's care. The 2020
release deprecated the per-domain type vocabularies without mapping their concepts to the new ones, so the list
names the retired concepts of the same meaning too (188 ids; each with its name in `common.yaml`): EHR-derived
OMOP exports often still date billing diagnoses with Condition Type "EHR billing diagnosis"
(32019). An export with other local or retired types can extend the list: a
[site pre-MEDS config](../tutorials/custom-config.md#change-the-pre-meds-table-configs) may replace the
`known_at_visit_end` list. [`omop-meds-precheck`](precheck.md)'s `visit_end_moves` shows, per table, how many rows the
list catches.

In pre-MEDS, every time of such a row in a table other than the visits themselves (the start and end of a condition,
drug or device, a procedure, measurement, observation, specimen or note time) that is before the end of its visit is
set to that end (`visit_end_datetime`, else the end of `visit_end_date`, as the visit's end event has it: an unknown
midnight end is the end of its date, and an [end before its start](times.md#ends-before-their-starts) is corrected
first). A time
already at or after the visit's end is kept, so the move is to `max(time, visit end)`. Rows without a
`visit_occurrence_id`, or whose visit has no end ([unless left out](#visits-without-an-end-open_visit_known_at_end)) or is missing from `visit_occurrence`, keep their times. The
setting, and with it on, the rules applied, are recorded in `metadata/dataset.json` (`omop_meds.billing_leak_guard`,
`omop_meds.known_at_visit_end`).

### Visits without an end: `open_visit_known_at_end`

A visit with neither `visit_end_datetime` nor `visit_end_date` has no end to move its rows to. By default
(`open_visit_known_at_end=keep`) its rows known only at its end keep their times, often the visit's start, so a
billing code or discharge diagnosis is visible during the stay. A batch export may have a few such visits; when
converting patients whose stays are still ongoing (e.g. at run time, for live predictions), every open admission
has none. There, set `drop`: these rows are left out until the visit has an end.

```bash
meds-extract-run spec=OMOP ... "overrides=['++stage_cfg.open_visit_known_at_end=drop']"
```

The pre-MEDS step logs, per table, how many rows it leaves out, and `metadata/dataset.json` records them
(`omop_meds.open_visit_known_at_end_dropped`). It applies only with `billing_leak_guard` on, and only to visits in
`visit_occurrence`: rows whose `visit_occurrence_id` is missing from it are kept. An end that is a placeholder,
such as a far-future date, is not detected: rows of such a visit are moved to it. Counting the rows costs one more
pass over each table with rows known only at their visit's end, when some visit has no end.

### Copies without a visit

Some exports record a billing code twice: once with its visit and once without one (e.g. from an encounter's and a
hospital account's diagnosis lists). The row with the visit moves to the visit's end, but its copy would keep the
source's date and show the code before the visit ends. So the guard also **drops a row known only at its visit's end
that has no `visit_occurrence_id` when a row of the same table known only at its visit's end, with a visit, has
the same person, time and code** ([#122](https://github.com/rvandewater/OMOP_MEDS/issues/122); since the release after 0.7.0). FEMR up to June 2024, the versions behind
EHRSHOT and INSPECT, drops these copies too.

- *Time* is the time of the row's first event before the guard moves anything, as the event config times it: the
    start (`<x>_start_datetime`, else the end of `<x>_start_date`) of a condition, drug or device, the
    `<x>_datetime` (else the end of `<x>_date`) of a procedure, measurement, observation or specimen, and a note's
    `preferred_time`. A copy dated only by its date is not a copy of a row with a time on that date.
- *Code* is the row's code as the event config builds it from `preferred_vocabulary_name` and
    `preferred_concept_name` (the [chosen concept](../reference/codes.md)), not the concept ids: rows whose
    concepts give the same code are copies.
- Copies are looked for within one table (a diagnosis in `condition_occurrence` does not copy an observation), and
    in the whole table, also when it is [converted in batches](../reference/options.md#omop_pre_meds).

Rows known only at their visit's end without a visit that copy nothing are kept, and so are copies of a row with
another visit. The pre-MEDS step logs, per table, how many rows it drops. Turning the guard off keeps every copy.

The guard is on by default: a model that sees a billing code or a discharge diagnosis during the stay it belongs
to is evaluated on information it would not have had. Turning it off changes event times, and with them the content
of tasks built on them, so record it with your results (`dataset.json` does). [`omop-meds-precheck`](precheck.md)
counts, per table, the rows it moves (`visit_end_moves`). In the public MIMIC-IV OMOP demo, diagnoses from
`diagnoses_icd` are EHR billing records (32821), so all of them move to their visit's end.

!!! warning "What the guard cannot fix"

    It moves rows by their type and status, not by when they were really recorded: a billing code the source dates
    correctly is moved too, at most to its visit's end. It cannot move a row whose visit is unknown (it only drops
    such a row when it [copies one with a visit](#copies-without-a-visit)), and it does not touch the visit's own
    events.
