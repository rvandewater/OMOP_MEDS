# Lab results, drug details, qualifiers and modifiers

Besides its code, time and number, a [`measurement`](https://ohdsi.github.io/CommonDataModel/cdm54.html#measurement),
[`drug_exposure`](https://ohdsi.github.io/CommonDataModel/cdm54.html#drug_exposure),
[`observation`](https://ohdsi.github.io/CommonDataModel/cdm54.html#observation) or
[`procedure_occurrence`](https://ohdsi.github.io/CommonDataModel/cdm54.html#procedure_occurrence) row says more about
the result, the drug, the observation or the procedure; a [device exposure](#device-exposures)'s quantity goes on one
of its two events. OMOP_MEDS keeps the parts below; the CDM fields have the same names in CDM 5.3, 5.4 and 5.5. A field
the input leaves empty gives a null.

## Measurements

| Output                              | From                      | When                                                                                         |
| ----------------------------------- | ------------------------- | -------------------------------------------------------------------------------------------- |
| `text_value`                        | `value_source_value`      | the result has neither a number (`value_as_number`) nor a value concept (e.g. "see comment") |
| `value_operator` (string)           | `operator_concept_id`     | always: the operator concept as `<vocabulary_id>//<concept_code>`                            |
| `range_low`, `range_high` (float32) | `range_low`, `range_high` | always: the result's reference range                                                         |

- **Text results.** A categorical result keeps its value concept's name as `text_value`, as before. A result that has
    neither a number nor a value concept now keeps its verbatim value instead, so free-text results are no longer
    lost. A result with a number keeps no text (its `value_source_value` is usually the same number).
- **Operators.** A censored result such as `<0.01` is stored by OMOP as `value_as_number` 0.01 with the operator
    concept 4171756 (`<`); without `value_operator` it reads as exactly 0.01. The operator concepts are those of the
    `Meas Value Operator` domain (`<`, `<=`, `=`, `>=`, `>`), written as a
    [`code` lookup](../reference/options.md#pre-meds-table-configs): their `vocabulary_id//concept_code` from the
    input's own concept table, `concept_id//<id>` for a concept missing from it, null for concept 0. `=` means the same
    as no operator. `numeric_value` keeps the bound.
- **Reference ranges** are the site's normal range for the test, for abnormal flags or cross-site normalisation.

## Drug exposures

| Output                | Event     | From                                          |
| --------------------- | --------- | --------------------------------------------- |
| `route` (string)      | `//start` | `route_concept_id`, else `route_source_value` |
| `refills` (int64)     | `//start` | `refills`                                     |
| `days_supply` (int64) | `//start` | `days_supply`                                 |
| `text_value`          | `//end`   | `stop_reason`                                 |

- **Route** is the route concept as `<vocabulary_id>//<concept_code>` (e.g. `SNOMED//26643006`, oral), or, without
    one, `route_source_value//<text>`, the form of the [provider specialty](visits.md#provider-specialty) (a
    [`code` lookup](../reference/options.md#pre-meds-table-configs)). IV and oral
    forms of a drug often map to the same ingredient concept; the route tells them apart.
- **Refills, days supply and stop reason** are always extracted. Many exports leave them empty, and an export without
    the columns gets them as typed nulls, so they are null there. A site that does not want them, e.g. the free-text
    `stop_reason`, drops them from the `drug_exposure` events of its own spec; see
    [Change an event](../tutorials/custom-config.md#change-an-event).

## Observation qualifiers and procedure modifiers

| Output               | Event                                  | From                                                  |
| -------------------- | -------------------------------------- | ----------------------------------------------------- |
| `qualifier` (string) | `observation`                          | `qualifier_concept_id`, else `qualifier_source_value` |
| `modifier` (string)  | `procedure_occurrence` and its `//end` | `modifier_concept_id`, else `modifier_source_value`   |

Both are [`code` lookups](../reference/options.md#pre-meds-table-configs), like `route`: the concept as
`<vocabulary_id>//<concept_code>`, else `qualifier_source_value//<text>` or `modifier_source_value//<text>`, else
`concept_id//<id>` for a concept missing from the input's concept table; null for concept 0 without a source value.

- **Qualifiers** add to an observation, e.g. its severity or laterality.
- **Modifiers** change what a procedure code means, e.g. a CPT/HCPCS modifier such as `50` (bilateral procedure).
    Many are billing codes: on a billing row they are coded at or after discharge, and they move with the row when
    [`billing_leak_guard`](record-type.md#billing-and-discharge-times-billing_leak_guard) moves it to the visit's end.

Few exports fill them: at most 0.2% of observation and procedure rows in the datasets surveyed in
[#94](https://github.com/rvandewater/OMOP_MEDS/issues/94).

## Device exposures

A [`device_exposure`](https://ohdsi.github.io/CommonDataModel/cdm54.html#device_exposure) row gives a `//start` and,
with an end, an `//end` event. Its `quantity`, "the number of individual devices used in the exposure", is the
`numeric_value` of one of them only, so each exposure's quantity is counted once:

| Exposure                                     | `numeric_value` = `quantity` on |
| -------------------------------------------- | ------------------------------- |
| ends after it starts                         | `//end`                         |
| has no end, or ends at (or before) its start | `//start`                       |

The start and end are compared as their events are timed: the datetime, else the date at 23:59:59 (see
[Times](times.md)). An end date on the start's date without an end time is therefore after a timed start, and an
untimed start and end on the same date are one time.

## Temporal leakage

Each field sits on the event at whose time it is known:

- a result's text, operator and reference range are part of the result, known when it is;
- a drug's route, refills and days supply are known when it is ordered or dispensed: they are on the start event;
- why a drug was stopped is known only at the stop, so `stop_reason` is on the `//end` event only, never on the start;
- how many devices an exposure used is known only when it is over, so a device's `quantity` is on the `//end` event
    of an exposure that lasts; only an exposure without a later end has it on its start;
- an observation's qualifier is part of the observation, and a procedure's modifier describes the procedure as
    performed: both are known when their row is, and a modifier is on the procedure's `//end` event too, like
    `record_type`.

!!! note "Free text"

    `value_source_value` and `stop_reason` are free text from the source, and so is the source value a qualifier or
    modifier without a concept falls back to. Like other text values, check them before sharing a dataset: a comment
    field can hold names or other identifying text.
