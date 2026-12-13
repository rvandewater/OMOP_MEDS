# Notes and leakage-safe note times

The [`note`](https://ohdsi.github.io/CommonDataModel/cdm54.html#note) table becomes one MEDS event per note:

| MEDS field            | From                                                                                                                    |
| --------------------- | ----------------------------------------------------------------------------------------------------------------------- |
| `code`                | the note class (`note_class_concept_id`), else the note type (`note_type_concept_id`), as `vocabulary_id//concept_code` |
| `time`                | `preferred_time`, below                                                                                                 |
| `text_value`          | `note_title`                                                                                                            |
| `link_id`             | `note_id`, to join the event back to the note text                                                                      |
| `visit_occurrence_id` | the note's visit                                                                                                        |

The note text (`note_text`) is **not** put into the MEDS events: join it back from your OMOP `note` table through
`link_id`, or have the ETL write it next to the data with [`note_text_output`](#note-text-note_text_output). Notes
hold the most identifying text of an EHR; never print or log them from real data.

## Leakage-safe note times

A note's `note_datetime` is usually when it was *started*, but its text can be edited for hours or days after. A
model that reads the note at `note_datetime` sees text written later: a temporal leak. OMOP has no last-edit field,
so exports that track it add an extension column. The `note` block of each `configs/pre_MEDS/omop_<version>.yaml`
resolves a `preferred_time` from up to two date/datetime pairs:

```yaml
datetime_resolver:
  primary_datetime_col: note_datetime # preferred; full timestamp
  primary_date_col: note_date # fallback; promoted to 23:59:59
  override_datetime_col: xtn_note_last_edit_datetime # optional XTN column
  override_date_col: xtn_note_last_edit_date # optional XTN column
```

1. `note_datetime` is used when present.
2. Else `note_date`, promoted to the end of that day (23:59:59), as for [every other event](times.md).
3. If the last edit (`xtn_note_last_edit_datetime`, else `xtn_note_last_edit_date` at 23:59:59) is **later**, it
    wins.
4. Columns that are not in the table are ignored, so exports without last-edit columns get steps 1 and 2.

A note whose `note_datetime` is a midnight judged unknown ([`midnight_is_unknown_time`](times.md#midnight-times-midnight_is_unknown_time))
has an unknown time: it is timed at 23:59:59 on its `note_date`, and its last edit overrides that only when it is
later.

For example:

| note_date  | note_datetime       | xtn_note_last_edit_date | xtn_note_last_edit_datetime | preferred_time      |
| ---------- | ------------------- | ----------------------- | --------------------------- | ------------------- |
| 2023-01-01 | 2023-01-01 08:00:00 | 2023-01-01              | 2023-01-01 08:05:00         | 2023-01-01 08:05:00 |
| 2023-01-02 | 2023-01-02 09:30:00 | 2023-01-02              | 2023-01-02 10:00:00         | 2023-01-02 10:00:00 |
| 2023-01-03 |                     |                         |                             | 2023-01-03 23:59:59 |

`omop_schema` keeps such extension columns although they are not in the CDM (see [Input files](input-formats.md#columns-and-types)).
If your export names them differently, change the `datetime_resolver` in your copy of the pre-MEDS config (see the
[custom configs tutorial](../tutorials/custom-config.md#change-the-pre-meds-table-configs)).
`OMOP_MEDS.pre_meds_utils.build_preferred_event_datetime` implements the rule; see the
[API reference](../api/OMOP_MEDS/pre_meds_utils.md).

## Note text (`note_text_output`)

By default the text never reaches the output, nor the pre-MEDS `note` table: `omop_pre_meds` keeps `note_text` only
when something reads it (`note_text_output`, the [note features](#note-features-experimental), or a site spec
whose `note` block reads `$note_text`), and logs `note_text not kept in pre-MEDS` otherwise. On a large export the
text is most of the pre-MEDS output.

With `note_text_output=true`, `omop_codes_metadata` writes, after the subject split, one file per data shard:

```text
OUTPUT_DIR/
  data/<split>/<shard>.parquet      # the events
  notes/<split>/<shard>.parquet     # the text of the note events of data/<split>/<shard>.parquet
```

```bash
meds-extract-run spec=OMOP output_dir=$MEDS_DIR do_download=false input_dir=$OMOP_DIR \
	"overrides=['++stage_cfg.note_text_output=true']"
```

Each row is one note event, in the order of its data shard: `subject_id`, `time` (the event's leakage-safe
`preferred_time`), `link_id` (`note_id`), `code`, `note_title` and `note_text`, from the pre-MEDS note table joined
on `link_id`. A subject's notes are in the same split and shard as their events, so a model reading them cannot mix
splits. `metadata/dataset.json` records `note_text_output`, the rows written (`note_texts_written`) and those
without text (`notes_without_text`). The text is read from the pre-MEDS table before it is cleaned up, so it needs
a whole run, not a rerun of `omop_codes_metadata` alone after a cleaned-up run.

!!! warning "notes/ holds identifying text"

    Protect the `notes/` folder like the OMOP export itself: do not share it with the de-identified events, and
    keep it out of version control and logs. The text is also on disk in the pre-MEDS `note` table during the run
    (until `cleanup_intermediates` removes it).

## Concepts extracted from notes (`note_nlp`)

With `note_nlp=true` (off by default), each term an NLP system extracted from a note becomes a
`NOTE_NLP//<vocabulary_id>//<concept_code>` event at its note's `preferred_time`, never at `nlp_date`, and with its
`note_id` as `link_id`. Negated terms (`term_exists = 'N'`) are dropped, and the snippets are never read. See
[NLP terms](optional-tables.md#note_nlp-concepts-extracted-from-notes).

## Note features (experimental)

`configs/pre_MEDS/common.yaml` has a commented-out `nlp_features` block that adds simple text statistics (word
count, character count, lexical diversity) of `note_text` to the pre-MEDS `note` table
(`OMOP_MEDS.pre_meds_utils.extract_nlp_features`). No event reads them in the shipped spec. The features replace the text in the pre-MEDS table, so they do not combine with `note_text_output`.

## Without notes

A dataset without a `note` table converts as usual: the pre-MEDS `note` table is written without rows, and the
MEDS data still has an (empty) `link_id` column. To drop note events from the spec altogether, also remove `link_id`
from `etl.raw_source_id_columns`, as the [tutorial](../tutorials/custom-config.md#drop-the-note-events) shows.
