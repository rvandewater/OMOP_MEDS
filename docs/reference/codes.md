# How codes are built

A MEDS code is a string. OMOP_MEDS builds it from the OMOP concept of each row, so that codes from different OMOP
sites that use the same [standard concepts](https://ohdsi.github.io/TheBookOfOhdsi/StandardizedVocabularies.html#standardConcepts)
are the same strings.

## `vocabulary_id//concept_code`

An event's code is `<vocabulary_id>//<concept_code>` of its concept, from the
[`concept`](https://ohdsi.github.io/CommonDataModel/cdm54.html#concept) table:

| OMOP row                     | Concept                          | MEDS code                 |
| ---------------------------- | -------------------------------- | ------------------------- |
| a hemoglobin `measurement`   | LOINC 718-7                      | `LOINC//718-7`            |
| `condition_occurrence` start | SNOMED 44054006, type 2 diabetes | `SNOMED//44054006//start` |
| `visit_occurrence` start     | Visit IP, inpatient visit        | `Visit//IP//start`        |

- The concept is the standard (mapped) concept, else the source concept, or the other way round with
    [`prefer_source`](../convert/concepts.md).
- Tables of intervals give two events, `//start` and `//end`: `visit_occurrence`, `visit_detail`,
    `condition_occurrence`, `drug_exposure`, `device_exposure`, `observation_period` and the three eras. Point
    events (`measurement`, `observation`, `procedure_occurrence`, `specimen`, `note`) have no suffix; a procedure
    with an end also gets a `//end` event (see [Procedure end](#procedure-end)).
- Codes end in the `concept_code`, never in the `concept_id`, so they can be matched against the vocabulary itself
    (e.g. by suMEDS). Up to 0.6, drug exposures and eras ended in the `concept_id`.
- Notes are coded by their note class (`note_class_concept_id`), else their note type.

## `VISIT_DETAIL//` prefix

[`visit_detail`](https://ohdsi.github.io/CommonDataModel/cdm54.html#visit_detail) uses the same Visit concepts as
`visit_occurrence`, so its codes carry a prefix: a transfer to an inpatient unit is `VISIT_DETAIL//Visit//IP//start`,
an inpatient admission `Visit//IP//start`. See [Visits](../convert/visits.md#visit_detail-icu-stays-and-transfers).

## Procedure end

CDM 5.4 added `procedure_end_date` and `procedure_end_datetime`. A procedure with an end also gets an end event: its
code with `//end` (e.g. `SNOMED//80146002//end`), at `procedure_end_datetime`, else at the end of
`procedure_end_date` (23:59:59). The procedure itself keeps its code without a `//start` suffix, as before, so
existing predicates still match it; match both with `^SNOMED//80146002(//end)?$`. A CDM 5.3 export, or one that
leaves the end empty, has no procedure ends. A site that does not want them removes the `procedure_end` block of
`procedure_occurrence` from its own copy of the spec (see
[Change an event](../tutorials/custom-config.md#change-an-event)).

## Admission, discharge and death cause prefixes

The admission source and discharge destination of visits (`ADMITTED_FROM//`, `DISCHARGED_TO//`) and of
`visit_detail` segments (`VISIT_DETAIL_ADMITTED_FROM//`, `VISIT_DETAIL_DISCHARGED_TO//`, see
[Visits](../convert/visits.md#admission-source-and-discharge-destination)), and the cause of death (`DEATH_CAUSE//`)
are coded by a concept that is not the row's own: its `vocabulary_id//concept_code` after the prefix, e.g.
`DEATH_CAUSE//SNOMED//233604007`. Without a concept (0 or null), the source value is the code, as
`<column>//<text>`, e.g. `DEATH_CAUSE//cause_source_value//I21.9`; a concept missing from the dataset's `concept`
table without a source value keeps its id, as `concept_id//<id>`; without either there is no event, not an `UNK`
one.

## Era prefixes: `CONDITION_ERA//`, `DRUG_ERA//`, `DOSE_ERA//`

The [eras](https://ohdsi.github.io/CommonDataModel/cdm54.html#condition_era) are spans the CDM derives by collapsing
the condition occurrences or drug exposures of one concept with a persistence window, not new clinical facts. They
use the same concepts as those rows, so their codes carry the era's table as a prefix:

| Table                  | Concept         | MEDS codes                                                       |
| ---------------------- | --------------- | ---------------------------------------------------------------- |
| `condition_occurrence` | SNOMED 44054006 | `SNOMED//44054006//start`, `SNOMED//44054006//end`               |
| `condition_era`        | SNOMED 44054006 | `CONDITION_ERA//SNOMED//44054006//start`, `...//end`             |
| `drug_exposure`        | RxNorm 6809     | `RxNorm//6809//start`, `RxNorm//6809//end`                       |
| `drug_era`, `dose_era` | RxNorm 6809     | `DRUG_ERA//RxNorm//6809//start`, `DOSE_ERA//RxNorm//6809//start` |

A predicate for a diagnosis or a drug exposure, such as `SNOMED//44054006//start`, therefore matches only the
recorded occurrences, not the start or end of an era. To also match eras, name their codes, e.g. with the regular
expression `^(CONDITION_ERA//)?SNOMED//44054006//start$`. A fallback code keeps the prefix too
(`CONDITION_ERA//OMOP_condition_era//UNK//start`).

!!! note "Before 0.7.0 eras had the codes of the rows they are derived from"

    Up to 0.6, a condition era started with the code of a diagnosis and a drug or dose era with that of a drug
    exposure, so predicates for diagnoses and drug exposures also counted era starts and ends
    ([#88](https://github.com/rvandewater/OMOP_MEDS/issues/88)). The events are the same; only their codes changed.

## Prefixes of the optional tables: `PAYER//`, `NOTE_NLP//`, `EPISODE//`

[Payer periods, NLP terms and episodes](../convert/optional-tables.md), converted only when their option is on, carry
their table as a prefix: `PAYER//SOP//1//start`, `NOTE_NLP//SNOMED//25064002`, `EPISODE//Episode//32531//start`. An
NLP-extracted SNOMED finding therefore never counts as a coded `observation` or diagnosis. A payer period without a
payer concept falls back to its source value, `PAYER//payer_source_value//<text>//start`.

## Fallbacks: `OMOP_<table>//` and `UNK`

| Situation                                            | Code                                       | Example                                                                                                   |
| ---------------------------------------------------- | ------------------------------------------ | --------------------------------------------------------------------------------------------------------- |
| no concept at all: every concept column 0 or null    | `OMOP_<table>//UNK`                        | `OMOP_observation//UNK`, `VISIT_DETAIL//OMOP_visit_detail//UNK//start`                                    |
| some concept IDs filled, none in the `concept` table | `OMOP_<table>//<first column>:<id>[,<id>]` | `OMOP_measurement//measurement_concept_id:60,61`, `OMOP_measurement//measurement_concept_id:2000000001,0` |

The fallback code names the table, so codes of different tables never collide, and its column and concept IDs, so
you can look the concept up later (e.g. in [Athena](https://athena.ohdsi.org)). It lists the IDs of all concept
columns in order, mapped before source, and writes an empty (null) column as `0`. The code is the same with
[`prefer_source`](../convert/concepts.md). In `codes.parquet` it keeps its `concept_id`, the first one that is not
0, and the [Athena fallback](../convert/code-metadata.md#athena-fallback) can describe it.

!!! note "Before 0.7.0 a missing concept could become `UNK`"

    A concept missing from the `concept` table was coded `OMOP_<table>//UNK` when the other concept column was 0 or
    null, so its ID was lost and all such rows shared one code. With `prefer_source=true` the fallback code listed
    only the first column. Both now give `OMOP_<table>//<first column>:<id>,<id>`
    ([#69](https://github.com/rvandewater/OMOP_MEDS/issues/69)).

Every part of a code is coalesced with `?? 'UNK'` in the [event config](event-config.md): MEDS-Extract ≥ 0.7 drops
an event whose code has a null part, so without the fallback such events would disappear.
The exception is the provider specialty (`VISIT_SPECIALTY//<specialty>`, `VISIT_DETAIL_SPECIALTY//<specialty>`): a
visit without one gets no specialty event at all (see [Provider specialty](../convert/visits.md#provider-specialty)).
So do the [admission, discharge and death cause codes](#admission-discharge-and-death-cause-prefixes).

## Person codes

| Code                                             | From                                                                                                                                                                  |
| ------------------------------------------------ | --------------------------------------------------------------------------------------------------------------------------------------------------------------------- |
| `MEDS_BIRTH`                                     | `birth_datetime`, else `year_of_birth`, `month_of_birth`, `day_of_birth` ([MEDS canonical code](https://github.com/Medical-Event-Data-Standard/meds#canonical-codes)) |
| `MEDS_DEATH`                                     | the [`death`](https://ohdsi.github.io/CommonDataModel/cdm54.html#death) table                                                                                         |
| `DEATH_CAUSE//<vocabulary_id>//<concept_code>`   | `death.cause_concept_id`, else `cause_source_value//<text>`, at the death time; none without either                                                                   |
| `GENDER//Male`, `GENDER//Female`, `GENDER//<id>` | `gender_concept_id` (8507 and 8532 named), per person falling back to `gender_source_concept_id`; static (no time)                                                    |
| `RACE//<race_concept_id>`                        | `person.race_concept_id`; static                                                                                                                                      |
| `ETHNICITY//<ethnicity_concept_id>`              | `person.ethnicity_concept_id`; static                                                                                                                                 |

Only `RACE//` and `ETHNICITY//` end in a `concept_id`.

!!! note "Gender comes from the standard concept"

    `GENDER//Male` (concept 8507), `GENDER//Female` (8532) or `GENDER//<concept_id>` comes from the standard
    [`person.gender_concept_id`](https://ohdsi.github.io/CommonDataModel/cdm54.html#person), which OMOP requires,
    and falls back per person to `gender_source_concept_id` when the standard concept is empty or 0. With
    `prefer_source=true` the order is reversed: the source concept first, the standard one when the source concept
    is empty or 0. Before 0.7.0 the source concept came first whenever the column existed, so exports that leave it
    0, such as the MIMIC-IV demo, got `GENDER//0` for everyone
    ([#67](https://github.com/rvandewater/OMOP_MEDS/issues/67)).

## Code metadata

`metadata/codes.parquet` lists every code in the data once, with its `occurrence_count` and the OMOP tables it comes
from (`tables`), and links it to the OMOP concept it was built from (`concept_id`). From the source database's own
vocabulary tables, each code gets:

- `description`: the `concept_name` in the `concept` table;
- `parent_codes`: the `vocabulary_id//concept_code` of every concept it "Maps to" in
    [`concept_relationship`](https://ohdsi.github.io/CommonDataModel/cdm54.html#concept_relationship). A standard
    concept maps to itself, so a prefixed code (e.g. `CONDITION_ERA//SNOMED//44054006//start`) lists the vocabulary
    code of its concept (`SNOMED//44054006`), while a code that already is that vocabulary code does not list itself;
- `vocabulary_id` and `concept_code` of the concept;
- `domain_id`, `concept_class_id` and `standard_concept` of the concept, as strings, to filter codes by domain, class
    or standardness. They are null for a code without a concept (e.g. `MEDS_BIRTH`) or whose concept is not in the
    `concept` table (the [Athena fallback](../convert/code-metadata.md#athena-fallback) fills those). They describe
    the vocabulary, not a subject, so they carry no temporal leakage.

The file validates against [`meds.CodeMetadataSchema`](https://github.com/Medical-Event-Data-Standard/meds#the-codemetadataschema-schema).
Concepts missing from the source's `concept` table keep their `concept_id` but get no description; the
[Athena fallback](../convert/code-metadata.md#athena-fallback) fills them, and
[suMEDS](../convert/code-metadata.md#sumeds-enrichment) adds vocabulary ancestors.
