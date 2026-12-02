# Standard or source concepts

Most OMOP event tables carry two concepts per row
([conventions](https://ohdsi.github.io/CommonDataModel/dataModelConventions.html#source-values-source-concept-ids-and-standard-concept-ids)):

- the **standard** (mapped) concept, `<x>_concept_id`, which the ETL that built the OMOP data
    [mapped](https://ohdsi.github.io/TheBookOfOhdsi/StandardizedVocabularies.html#conceptMapping) the source code
    to: SNOMED for conditions, LOINC for measurements, RxNorm for drugs, and so on;
- the **source** concept, `<x>_source_concept_id`, the code as the source system recorded it, e.g. an ICD-10-CM
    diagnosis or a local lab code, when the source vocabulary is in OMOP.

## The default: standard concepts

By default, an event's code is its standard concept, e.g. `SNOMED//44054006`. Standard concepts are
[the same across sites](https://ohdsi.github.io/TheBookOfOhdsi/StandardizedVocabularies.html#standardConcepts), which
makes models and cohorts portable, and for large health systems they can be cleaner, especially if you are working
with a limited tokenizer on a large dataset. When a row has no standard concept (`<x>_concept_id` is 0 or not in
the `concept` table), its source concept is used instead.

## Prefer the source concepts

```bash
meds-extract-run spec=OMOP output_dir=$MEDS_DIR do_download=false input_dir=$OMOP_DIR \
	"overrides=['++stage_cfg.prefer_source=true']"
```

With `prefer_source`, an event's code is its source concept, e.g. `ICD10CM//E11.9`, and the standard concept only
when there is no source concept (0 or unknown). This keeps the granularity of the source codes, which mapping to
standard concepts can lose, at the price of codes that differ from site to site.

!!! warning "This changes every code"

    `prefer_source` has major implications for downstream analysis: the vocabulary of the codes changes, and so do
    task definitions that name codes. The ETL logs a warning, and records `prefer_source: true` in
    [`dataset.json`](provenance.md).

## Which tables it affects

`prefer_source` reorders a standard/source pair only: the tables whose config lists a `<x>_concept_id` followed by
its `<x>_source_concept_id` in `reference_cols` (`condition_occurrence`, `drug_exposure`, `procedure_occurrence`,
`device_exposure`, `measurement`, `observation`, `visit_occurrence`, `visit_detail`). It does not change:

- **notes**, coded by their note class with the note type as fallback (no source concept);
- **eras** (`condition_era`, `drug_era`, `dose_era`), which the CDM derives from standard concepts only;
- **`specimen`**, which has no source concept in the CDM;
- **`observation_period`**, coded by its type concept;
- **gender, race and ethnicity**; see [How codes are built](../reference/codes.md).

## Source values, as a last resort

The CDM's `<x>_source_value` columns hold the verbatim source code as text. The
[conventions](https://ohdsi.github.io/CommonDataModel/dataModelConventions.html#fields) keep them out of standard
analytics, and by default OMOP_MEDS builds no event code from them: a row with neither concept gets a fallback code
(`OMOP_<table>//UNK`). A source value never overrides a concept, but a row without any concept can be coded by it,
in two opt-in ways:

- where the export keeps its site codes as a vocabulary of the `concept` table, declare it per table in
    `source_value_vocabularies`: a source value that is exactly a code of it gets that concept (or its standard
    "Maps to" target); see
    [Source values in a site vocabulary](../reference/codes.md#source-values-in-a-site-vocabulary-source_value_vocabularies);
- with `source_value_fallback=true`, the other values become `OMOP_<table>_SOURCE//<text>`, when at least
    `source_value_min_count` (11) such rows of their table have them; see
    [Source values](../reference/codes.md#source-values-omop_table_source). These are free text and may be sensitive.

[How an event's code is chosen](../reference/codes.md#how-an-events-code-is-chosen) gives the complete rule. Some are kept as values in any case, e.g. `unit_source_value` as a unit when the unit concept is unknown.
To build other codes from a source value, see the [custom configs tutorial](../tutorials/custom-config.md).

## Further reading

- [THEMIS: one-to-many mappings](https://ohdsi.github.io/Themis/one_to_many_mapping.html) and
    [type concepts](https://ohdsi.github.io/Themis/type_concepts.html)
- The Book of OHDSI on [concepts](https://ohdsi.github.io/TheBookOfOhdsi/StandardizedVocabularies.html#concepts)
    and [non-standard concepts](https://ohdsi.github.io/TheBookOfOhdsi/StandardizedVocabularies.html#non-standard-concepts)
