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
    [`prefer_source`](../convert/concepts.md); see [How an event's code is chosen](#how-an-events-code-is-chosen)
    for the complete rule.
- Tables of intervals give two events, `//start` and `//end`: `visit_occurrence`, `visit_detail`,
    `condition_occurrence`, `drug_exposure`, `device_exposure`, `observation_period` and the three eras. Point
    events (`measurement`, `observation`, `procedure_occurrence`, `specimen`, `note`) have no suffix; a procedure
    with an end also gets a `//end` event (see [Procedure end](#procedure-end)).
- Codes end in the `concept_code`, never in the `concept_id`, so they can be matched against the vocabulary itself
    (e.g. by suMEDS). Up to 0.6, drug exposures, eras, specimens, device exposure starts and observation periods
    ended in the `concept_id` (see [Upgrading](upgrading.md#codes)).
- Notes are coded by their note class (`note_class_concept_id`), else their note type. Up to 0.6, by their note
    type.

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
the condition occurrences or drug exposures of one concept with a persistence window, not new clinical facts. They are
converted only with the options `condition_era`, `drug_era` and `dose_era`, off by default because
[they leak](../convert/optional-tables.md#condition_era-drug_era-dose_era-eras). They use the same concepts as those rows, so their codes carry the era's table as a prefix:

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

## How an event's code is chosen

Every row of an event table gets its code by the first of these steps that applies. The steps never compete: a
later step applies only to the rows the earlier ones left without a code, so **a source value never overrides a
concept**.

| Step | Applies to                                                                                                      | Code                                                    | Default |
| ---- | --------------------------------------------------------------------------------------------------------------- | ------------------------------------------------------- | ------- |
| 1    | rows whose standard (mapped) concept, `<x>_concept_id`, is in the `concept` table                               | `<vocabulary_id>//<concept_code>` of that concept       | on      |
| 2    | rows whose source concept, `<x>_source_concept_id`, is in the `concept` table                                   | `<vocabulary_id>//<concept_code>` of the source concept | on      |
| 3    | rows with a concept ID, but none in the `concept` table                                                         | `OMOP_<table>//<first column>:<id>[,<id>]`              | on      |
| 4    | rows with no concept at all whose source value is a code of a vocabulary declared for the table                 | that concept, or its one standard "Maps to" target      | off     |
| 5    | rows with no concept at all, step 4 aside, whose source value at least `source_value_min_count` such rows share | `OMOP_<table>_SOURCE//<text>`                           | off     |
| 6    | every other row                                                                                                 | `OMOP_<table>//UNK`                                     | on      |

- **Steps 1 and 2** swap with [`prefer_source`](../convert/concepts.md): the source concept first, the standard one
    when there is no source concept. Notes have no source concept column: they are coded by their note class, else
    their note type (`note_class_concept_id`, `note_type_concept_id`), and steps 4 to 6 apply when both are 0 or
    null. Tables with one concept column (`specimen`, the eras, `observation_period`) have no step 2.
- **"No concept at all"** (steps 4 to 6) means every concept column of the row (its `reference_cols`) is 0 or null.
    A concept ID that is missing from the `concept` table is a concept for this rule: step 3 keeps it, so it can
    still be looked up (see [Fallbacks](#fallbacks-omop_table-and-unk)).
- **Step 4** applies only to the tables declared in
    [`source_value_vocabularies`](#source-values-in-a-site-vocabulary-source_value_vocabularies), with or without
    step 5. The source value must equal the code of exactly one concept of the declared vocabularies; with
    `prefer_source` the concept itself is kept.
- **Step 5** needs [`source_value_fallback=true`](#source-values-omop_table_source); a value that step 4 matches is
    never coded as free text.
- Every code keeps its table's prefix and suffix, e.g. `VISIT_DETAIL//...//start` or `CONDITION_ERA//...//end`.

For example, with the (invented) site vocabulary `SITE_PROC` declared for procedures, `P1001` a `SITE_PROC` code that
"Maps to" the standard SNOMED concept 80146002, and `P2002` one without a mapping (all values invented):

| `procedure_concept_id`        | `procedure_source_concept_id` | `procedure_source_value` | Code                                                                                                                    | Step |
| ----------------------------- | ----------------------------- | ------------------------ | ----------------------------------------------------------------------------------------------------------------------- | ---- |
| SNOMED 80146002               | 0                             | `P1001`                  | `SNOMED//80146002`, unchanged                                                                                           | 1    |
| 0                             | CPT4 99213                    | `P1001`                  | `CPT4//99213`                                                                                                           | 2    |
| 2000000001 (not in `concept`) | 0                             | `P1001`                  | `OMOP_procedure_occurrence//procedure_concept_id:2000000001,0`                                                          | 3    |
| 0                             | 0                             | `P1001`                  | `SNOMED//80146002`; with `prefer_source=true`, `SITE_PROC//P1001`                                                       | 4    |
| 0                             | 0                             | `P2002`                  | `SITE_PROC//P2002`                                                                                                      | 4    |
| 0                             | 0                             | `knee scope`, in 40 rows | `OMOP_procedure_occurrence_SOURCE//knee scope` with `source_value_fallback=true`, else `OMOP_procedure_occurrence//UNK` | 5    |
| 0                             | 0                             | `knee scop`, in 2 rows   | `OMOP_procedure_occurrence//UNK` (fewer than 11 rows)                                                                   | 6    |
| 0                             | 0                             | `p1001`                  | not looked up (codes match exactly, case too): step 5 or `UNK`                                                          | 5, 6 |

## Fallbacks: `OMOP_<table>//` and `UNK`

| Situation                                                                                                              | Code                                       | Example                                                                                                   |
| ---------------------------------------------------------------------------------------------------------------------- | ------------------------------------------ | --------------------------------------------------------------------------------------------------------- |
| some concept IDs filled, none in the `concept` table                                                                   | `OMOP_<table>//<first column>:<id>[,<id>]` | `OMOP_measurement//measurement_concept_id:60,61`, `OMOP_measurement//measurement_concept_id:2000000001,0` |
| no concept at all, a source value, and [`source_value_fallback`](#source-values-omop_table_source) on (off by default) | `OMOP_<table>_SOURCE//<text>`              | `OMOP_procedure_occurrence_SOURCE//99213`, `VISIT_DETAIL//OMOP_visit_detail_SOURCE//MICU//start`          |
| no concept at all: every concept column 0 or null                                                                      | `OMOP_<table>//UNK`                        | `OMOP_observation//UNK`, `VISIT_DETAIL//OMOP_visit_detail//UNK//start`                                    |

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

## Source values in a site vocabulary: `source_value_vocabularies`

Some exports keep their site's own codes in the `concept` table, as vocabularies of their own (e.g. a local
procedure or specialty vocabulary), but leave the concept IDs of many rows 0, with the code only in the source value.
Declare such a vocabulary per table, and a row with no concept at all whose source value is a code of it gets that
concept (step 4 [above](#how-an-events-code-is-chosen)):

```bash
meds-extract-run spec=OMOP output_dir=$MEDS_DIR do_download=false input_dir=$OMOP_DIR \
	"overrides=['++stage_cfg.source_value_vocabularies={procedure_occurrence:[SITE_PROC],visit_detail:[SITE_SPEC]}']"
```

or, in [your copy of the spec](../tutorials/custom-config.md#set-stage-options-for-good):

```yaml
  - omop_pre_meds:
      source_value_vocabularies:
        procedure_occurrence: [SITE_PROC]
        visit_detail: [SITE_SPEC]
```

- **Exact and unambiguous.** The source value, cleaned up as [below](#source-values-omop_table_source) (trimmed,
    whitespace and `/` runs collapsed), must equal a `concept_code` exactly, case included, among the concepts of the
    declared vocabularies. A code that more than one of those concepts has (in two declared vocabularies, or twice
    in one) is ambiguous and not looked up. Nothing is looked up in vocabularies that are not declared: in real
    exports, short source values often equal codes of unrelated vocabularies by chance (condition source values that
    are also RxNorm codes, for instance).
- **"Maps to".** A concept found this way is treated like a source concept: without `prefer_source`, if it has
    exactly one valid "Maps to" target in `concept_relationship` and that target is a standard concept, the row gets
    the target (e.g. `SNOMED//80146002`); with none or several targets it keeps the declared code
    (`SITE_PROC//P2002`). With `prefer_source=true` it always keeps the declared code. Without a
    `concept_relationship` table there is no mapping, which the run logs once.
- **No minimum count.** The codes are vocabulary codes, not free text, so every match is used, like any concept.
    The concept's `concept_name` is its description in `codes.parquet`, and the code is linked to its `concept_id`.
- **Independent of `source_value_fallback`.** The lookup applies to the declared tables whether or not free-text
    source values are coded; with both, values the lookup matches are never coded as free text.
- **Checks.** A table name without a source value column in the version's pre-MEDS config (`source_value_cols`)
    stops the run with an error listing the tables that have one; a declared vocabulary that is not in the `concept`
    table gives a warning.

The [pre-check](../convert/precheck.md) shows, per table, which vocabularies the source values of rows without a
concept are codes of, and suggests a setting. The setting is recorded in `dataset.json`.

## Source values: `OMOP_<table>_SOURCE//`

A row with no concept at all, every concept column 0 or null, is `OMOP_<table>//UNK`, even when it has a
`<x>_source_value`, the code as the source system recorded it. In some exports that is a large share of a table: in
two Stanford STARR exports about half of all procedures, against at most 3% in the MIMIC-IV demo and Synthea
([#90](https://github.com/rvandewater/OMOP_MEDS/issues/90)). Where the values are codes of a vocabulary in the
`concept` table, [look them up](#source-values-in-a-site-vocabulary-source_value_vocabularies). Otherwise, with
`source_value_fallback` on, such a row is coded by its source value as free text (step 5
[above](#how-an-events-code-is-chosen)):

```bash
meds-extract-run spec=OMOP output_dir=$MEDS_DIR do_download=false input_dir=$OMOP_DIR \
	"overrides=['++stage_cfg.source_value_fallback=true']"
```

The source value is the column the table's pre-MEDS block names in `source_value_cols` (e.g. `procedure_source_value`,
`visit_detail_source_value`, `note_source_value`; see [Pre-MEDS table configs](options.md#pre-meds-table-configs)),
for every table with a `<x>_source_value` and concept-coded events: `condition_occurrence`, `device_exposure`,
`drug_exposure`, `measurement`, `note`, `observation`, `procedure_occurrence`, `specimen`, `visit_occurrence`,
`visit_detail` and, in CDM 5.4 and 5.5, `episode`. Codes keep their table's prefix and suffix, e.g.
`VISIT_DETAIL//OMOP_visit_detail_SOURCE//MICU//start`, and the two-part `<vocabulary>//<concept>` structure:

- the text is trimmed, and every run of whitespace (newlines and tabs too) becomes one space;
- every run of `/` becomes one `/`, and slashes at either end are removed, so the text never holds the `//` that
    separates the parts of a code: `A//B/` becomes `A/B`;
- a value that is empty after this is no value: the row stays `UNK`.

Two values that differ only in this way give the same code, and are counted together.

!!! warning "Source values are free text"

    Unlike concepts, source values are whatever the source system wrote: local codes, but also names, dates or
    identifiers (the MIMIC-IV demo's `visit_source_value` holds the subject ID and the visit date). They can have
    tens of thousands of distinct values, differ from site to site, and a site may consider them sensitive. The
    option is therefore off, and a value that fewer than `source_value_min_count` rows without a concept have, over
    the whole table (not per batch), stays `UNK`: 11 by default, the small-cell threshold of the
    [pre-check and post-check](../convert/postcheck.md#privacy-shareable-and-exact-reports). Set it to `1` to keep every
    value. Check your data use agreement before you share a dataset built with it.

In `codes.parquet` such a code has no `concept_id`; its description is its text and table, e.g. `99213 (source value of procedure_occurrence, no concept)`. suMEDS has no pack for the `OMOP_<table>_SOURCE` vocabularies, so it leaves
these codes alone. The shareable [post-check](../convert/postcheck.md#privacy-shareable-and-exact-reports) report never
names them, and shows their text as `<text>`. The [pre-check](../convert/precheck.md) reports, per table, how many rows
the option would code and how many values it would use, and recommends it when it would code more than 5% of a
table's rows. Whether it was on, and `source_value_min_count`, are recorded in `dataset.json`.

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
    code of its concept (`SNOMED//44054006`), while a code that already is that vocabulary code does not list itself.
    The last stage, `sumeds_enrich`, adds every code's ancestors in the source's own
    [`concept_ancestor`](https://ohdsi.github.io/CommonDataModel/cdm54.html#concept_ancestor) (proper ancestors of
    valid concepts), so a build has the instance's SNOMED, RxNorm, LOINC, ... hierarchy without an Athena download:
    the descendants of a concept (e.g. every kind of heart failure) are the codes that list it. A non-standard code
    (e.g. ICD10CM), in no hierarchy itself, gets the ancestors of the concept it "Maps to"; two concepts that are each
    other's ancestor are left out. See [suMEDS enrichment](../convert/code-metadata.md#sumeds-enrichment);
- `vocabulary_id` and `concept_code` of the concept;
- `domain_id`, `concept_class_id` and `standard_concept` of the concept, as strings, to filter codes by domain, class
    or standardness. They are null for a code without a concept (e.g. `MEDS_BIRTH`) or whose concept is not in the
    `concept` table (the [Athena fallback](../convert/code-metadata.md#athena-fallback) fills those). They describe
    the vocabulary, not a subject, so they carry no temporal leakage.

The file validates against [`meds.CodeMetadataSchema`](https://github.com/Medical-Event-Data-Standard/meds#the-codemetadataschema-schema).
Concepts missing from the source's `concept` table keep their `concept_id` but get no description; the
[Athena fallback](../convert/code-metadata.md#athena-fallback) fills them, and
[suMEDS](../convert/code-metadata.md#sumeds-enrichment) adds the ancestors.
