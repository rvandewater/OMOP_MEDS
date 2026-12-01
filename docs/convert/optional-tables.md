# Payer periods, NLP terms and episodes

Three CDM tables are converted only when you turn them on, one `omop_pre_meds` option each. All are off by default,
each for its own reason, given in its section: payer periods and episodes can be recorded after the dates they carry
(a temporal-leakage risk), and NLP terms depend on the NLP system that produced them and repeat what the coded tables
already hold. Weigh these for your task before turning a table on. With all three off, these tables give no events,
as in builds before 0.7.0.

| Option              | Table                                                                                       | CDM           | MEDS events                                                   |
| ------------------- | ------------------------------------------------------------------------------------------- | ------------- | ------------------------------------------------------------- |
| `payer_plan_period` | [`payer_plan_period`](https://ohdsi.github.io/CommonDataModel/cdm54.html#payer_plan_period) | 5.3, 5.4, 5.5 | `PAYER//<vocabulary_id>//<concept_code>//start`, `...//end`   |
| `note_nlp`          | [`note_nlp`](https://ohdsi.github.io/CommonDataModel/cdm54.html#note_nlp)                   | 5.3, 5.4, 5.5 | `NOTE_NLP//<vocabulary_id>//<concept_code>`                   |
| `episode`           | [`episode`](https://ohdsi.github.io/CommonDataModel/cdm54.html#episode)                     | 5.4, 5.5      | `EPISODE//<vocabulary_id>//<concept_code>//start`, `...//end` |

```bash
meds-extract-run spec=OMOP output_dir=$MEDS_DIR do_download=false input_dir=$OMOP_DIR \
	"overrides=['++stage_cfg.payer_plan_period=true','++stage_cfg.note_nlp=true','++stage_cfg.episode=true']"
```

A table that is off, or that the input lacks, is written to the pre-MEDS output without rows and gives no events,
so the one spec fits every dataset. A present table that is off is logged
(`Not converting note_nlp, which is off by default`) and listed in `dataset.json` as `tables_present_not_converted`;
one that is on is listed as `tables_converted` (see [Provenance](provenance.md)). Each code is built from the
standard concept, else the source concept, like every other table's (see [How codes are built](../reference/codes.md));
the prefix keeps the codes apart from those of the tables the concepts also appear in.

## `payer_plan_period`: health plan enrolment

Each enrolment period gives two events: `PAYER//<vocabulary_id>//<concept_code>//start` at
`payer_plan_period_start_date` and `...//end` at `payer_plan_period_end_date`, both at 23:59:59 of their date. The
code comes from `payer_concept_id`, else `payer_source_concept_id`. A period with neither concept falls back to its
source value, as `PAYER//payer_source_value//<payer_source_value>//start`, and to `PAYER//UNK//start` without one.

!!! warning "Enrolment can be recorded retroactively"

    Eligibility can be granted after the fact (Medicaid, for example, can be backdated), so a period that starts on a
    date may have been entered into the source system only later. A model that sees `PAYER//...//start` at the period
    start may see information that was not yet known then. A period end can also reflect a later event, such as
    death or moving away.

The plan, sponsor and stop reason are not converted, and `family_source_value` (a household identifier) never is.

## `note_nlp`: concepts extracted from notes

Each term an NLP system extracted from a note gives one `NOTE_NLP//<vocabulary_id>//<concept_code>` event, from
`note_nlp_concept_id`, else `note_nlp_source_concept_id`. The event takes from its parent note (joined on
`note_id`):

- **its time: the note's [`preferred_time`](notes.md#leakage-safe-note-times)**, the same time as the note event,
    which a later last edit moves. `nlp_date` / `nlp_datetime` is when the NLP system ran, often years after the note,
    and is never used.
- its person (`note_nlp` has no `person_id`) and its `visit_occurrence_id`;
- `link_id`: the `note_id`, as on the note event.

A term whose note is not in the data (another person's, or no `note` table) gives no event.

- **Terms that do not exist are dropped.** The CDM sets `term_exists = 'N'` for a negated, hypothetical,
    conditional or ruled-out term, or one about someone other than the patient ("no fever", "mother had diabetes"),
    which must not become a positive event. A term with `term_exists` `Y` or empty is kept.
- `term_temporal` (e.g. past history) and `term_modifiers` are not converted, nor are the section and the NLP
    system.
- `snippet`, `lexical_variant` and `offset` are note text, or point into it: they are never read into the pre-MEDS
    or MEDS data.

`note_nlp` can be very large; it is batched like `note` (`pre_meds_chunked_tables`, see
[Large datasets](large-datasets.md#batching-large-tables)).

!!! note "Why it is off by default"

    Its times are safe: a term is never earlier than its note's last edit. It is off for what the terms are:

    - **They come from a site's NLP system, not from the record.** Which terms exist, and how many are wrong, depends
        on the system, its version and its settings, so the same notes give different events at different sites, or
        after the NLP is rerun. A model can learn the NLP system rather than the patient.
    - **They repeat the coded data.** A diagnosis in a note is often also a `condition_occurrence` row, so turning
        `note_nlp` on can count it twice, under a `NOTE_NLP//` code next to the coded one.
    - **Past history looks current.** `term_temporal` is not converted, so "history of stroke" in today's note
        becomes a `NOTE_NLP//...` stroke event at today's time. Only negated and not-about-the-patient terms are
        dropped (`term_exists = 'N'`).
    - **Size.** It can be larger than `note`.

## `episode`: oncology episodes (CDM 5.4+)

Each episode gives `EPISODE//<vocabulary_id>//<concept_code>//start` at its start and `...//end` at its end
(`episode_start_datetime`, else `episode_start_date` at 23:59:59; the same for the end). The code comes from
`episode_concept_id`, what the episode is (e.g. a treatment regimen, a first occurrence or a progression of a
disease), else `episode_source_concept_id`. Both events carry:

- `episode_object`, an [extension column](../getting-started/output.md): what the episode is about, the
    `vocabulary_id//concept_code` of `episode_object_concept_id` (e.g. a HemOnc regimen or the cancer condition), a
    [`code` lookup](../reference/options.md#pre-meds-table-configs): `concept_id//<id>` for a concept missing from the
    `concept` table, null for concept 0. It is a column rather than part of the code, so that the code stays one of the
    few episode kinds.
- the start event: `numeric_value`, the `episode_number` (e.g. the line of therapy).

!!! warning "Episodes are abstracted after the fact"

    Episodes are usually derived retrospectively, by registrars or algorithms reading the whole record: a disease
    progression is dated in the past but recorded later, and an episode's existence, boundaries and number can depend
    on later data. Treat its events as labels or retrospective features unless your source records them
    prospectively; treatment-regimen starts are the safest.

`episode_event` (which events belong to an episode) and `episode_parent_id` are not converted. CDM 5.3 has no
`episode` table: with `episode=true`, a 5.3 input still converts, without episode events.
