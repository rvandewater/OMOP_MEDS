import logging
import shutil
import os
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq
from dftly import Parser
from meds import CodeMetadataSchema
from omegaconf import OmegaConf
from sumeds import EnrichmentConfig, enrich_metadata

from .pre_meds_utils import CONCEPT_ANCESTOR_FILE, CONCEPT_ATTRIBUTES

logger = logging.getLogger(__name__)

# polars writes strings as Arrow `large_string`, which `meds.CodeMetadataSchema` rejects for `code`,
# `description` and `parent_codes`; all string columns are written as `string`, as MEDS-Extract does.
ARROW_STRING_TYPES = {
    pa.large_string(): pa.string(),
    pa.list_(pa.large_string()): pa.list_(pa.string()),
    pa.large_list(pa.large_string()): pa.list_(pa.string()),
}
RESERVED_SPEC_KEYS = frozenset({"etl", "sources"})
CODES_METADATA_COLUMNS = [
    "code",
    "tables",
    "occurrence_count",
    "base_code",
    "vocabulary_id",
    "concept_id",
    "concept_code",
    *CONCEPT_ATTRIBUTES,
    "description",
    "parent_codes",
]


def finish_codes_metadata(
    MEDS_cohort_dir: Path,
    pre_MEDS_dir: Path,
    event_cfg_path: Path | None = None,
    code_ancestors: bool = True,
) -> Path | None:
    """Writes `metadata/codes.parquet`: every code in the MEDS data with its OMOP concept's metadata.

    Each code is linked to the OMOP concept it was built from (see `code_concept_links`) and gets that
    concept's `concept_name` as description and, as parent codes, the `vocabulary_id//concept_code` of
    every concept it "Maps to" in the source `concept_relationship` table (`extract_codes_metadata`).
    With `code_ancestors` and the source's `concept_ancestor` table in the pre-MEDS dir, the parent codes also
    hold the codes of all ancestors of the code's concept (`concept_ancestor_codes`).
    Each code is listed once, with its occurrence count over all tables and the sorted names of the OMOP tables
    it occurs in (`tables`, from `event_table`; null when the data names no table).

    Returns:
        The path of the written file, or None when the pre-MEDS concept metadata is missing.
    """
    codes_source = pre_MEDS_dir / "codes.parquet"
    codes_dest = MEDS_cohort_dir / "metadata/codes.parquet"
    if not codes_source.exists():
        logger.warning(f"codes.parquet not found in {pre_MEDS_dir}")
        return None
    if event_cfg_path is None:
        from . import EVENT_CFG

        event_cfg_path = EVENT_CFG

    logger.info(f"Writing code metadata from {codes_source} to {codes_dest}")
    data = pl.scan_parquet(MEDS_cohort_dir / "data/**/*.parquet")
    # Counted per (code, table) with the streaming engine, then per code: the in-memory engine would load the
    # code of every event (billions in a large dataset) before grouping; the pairs are few (codes x tables).
    collected = (
        data.select("code", event_table(data.collect_schema()))
        .group_by("code", "table_name")
        .agg(pl.len().alias("occurrence_count"))
        .collect(engine="streaming")
        .group_by("code")
        .agg(
            pl.col("occurrence_count").sum(),
            pl.col("table_name").drop_nulls().unique().sort().alias("tables"),
        )
        .with_columns(
            pl.when(pl.col("tables").list.len() > 0).then(pl.col("tables")),
            pl.col("code").str.replace(r"(//start|//end)$", "").alias("base_code"),
        )
    )
    links = code_concept_links(pre_MEDS_dir, OmegaConf.load(event_cfg_path))
    merged = collected.join(links, on="code", how="left").join(
        _concept_metadata(codes_source), on="concept_id", how="left"
    )
    ancestors = (
        concept_ancestor_codes(pre_MEDS_dir, merged["concept_id"])
        if code_ancestors
        else None
    )
    if ancestors is not None:
        merged = merged.join(ancestors, on="concept_id", how="left").with_columns(
            pl.concat_list(
                pl.col("parent_codes", "ancestor_codes").fill_null(
                    pl.lit([], pl.List(pl.String))
                )
            )
            .list.unique()
            .alias("parent_codes")
        )
    merged = (
        merged.with_columns(
            _drop_self_parent(pl.col("parent_codes")),
            pl.coalesce("description", source_value_description(pl.col("code"))),
        )
        .select(CODES_METADATA_COLUMNS)
        # Group-by and joins return rows in no fixed order; sorted, the same data writes the same file.
        .sort("code")
    )
    write_codes_metadata(merged, codes_dest)
    logger.info(
        f"Code metadata: {merged.height} codes, {merged['concept_id'].is_not_null().sum()} linked to a "
        f"concept, {merged['description'].is_not_null().sum()} described, "
        f"{merged['parent_codes'].is_not_null().sum()} with parent codes."
    )
    return codes_dest


#: A code `source_value_fallback` built from a source value: `[<PREFIX>//]OMOP_<table>_SOURCE//<text>[//start|//end]`.
#: The text never holds `//` (`OMOP_MEDS.pre_meds_utils.source_value_text`).
SOURCE_VALUE_CODE = r"(?:^|//)OMOP_([a-z_]+)_SOURCE//(.*?)(?://(?:start|end))?$"


def source_value_description(code: pl.Expr) -> pl.Expr:
    """The description of a code built from a source value: its text and table; null for any other code.

    Examples:
        >>> codes = pl.Series(["OMOP_procedure_occurrence_SOURCE//99213 left", "LOINC//718-7",
        ...                    "VISIT_DETAIL//OMOP_visit_detail_SOURCE//ICU 4//start"])
        >>> pl.select(source_value_description(pl.lit(codes))).to_series().to_list()
        ['99213 left (source value of procedure_occurrence, no concept)', None, 'ICU 4 (source value of visit_detail, no concept)']
    """
    parts = code.str.extract_groups(SOURCE_VALUE_CODE)
    table, text = parts.struct.field("1"), parts.struct.field("2")
    return (
        pl.when(table.is_not_null())
        .then(pl.format("{} (source value of {}, no concept)", text, table))
        .alias("description")
    )


def event_table(schema: pl.Schema | Mapping[str, Any]) -> pl.Expr:
    """The OMOP table each event comes from, as `table_name`: the first part of MEDS-Extract's `source_block`
    (`<table>/<event>`, the spec block that made the event), or the `table_name` column of builds before 0.7.0,
    which wrote it. Null without either.

    Examples:
        >>> df = pl.DataFrame({"source_block": ["person/birth", "death/death", "visit_occurrence/visit_end"]})
        >>> df.select(event_table(df.schema))["table_name"].to_list()
        ['person', 'death', 'visit_occurrence']
        >>> old = pl.DataFrame({"table_name": ["person_death"], "source_block": ["person_birth_death/age"]})
        >>> old.select(event_table(old.schema))["table_name"].to_list()
        ['person_death']
    """
    if "table_name" in schema:
        return pl.col("table_name")
    if "source_block" in schema:
        return pl.col("source_block").str.extract(r"^([^/]+)/", 1).alias("table_name")
    return pl.lit(None, pl.String).alias("table_name")


def fill_visit_columns(cohort_dir: Path, columns: list[str]) -> dict[str, int]:
    """Give every event of a visit the visit's values of `columns` (e.g. `visit_specialty`); returns, per column,
    how many events got one.

    Each value is taken from the visit's start event, the `visit_occurrence` event that carries it. A visit belongs
    to one subject, so each data shard holds all of its visits' events and is filled on its own, in one join and
    one rewrite in place (written to a temporary file, then swapped in), keeping its row order. Events that already
    have a value (e.g. visit_detail start events, with their segment's specialty) and events without a
    `visit_occurrence_id` are unchanged. Columns in no shard are skipped with a warning. `omop_codes_metadata`
    does this and `drop_empty_columns` in one parallel pass (`OMOP_MEDS.data_shards.finish_data_shards`).

    Examples:
        >>> import tempfile
        >>> from datetime import datetime
        >>> with tempfile.TemporaryDirectory() as d:
        ...     fp = Path(d, "data", "train", "0.parquet")
        ...     fp.parent.mkdir(parents=True)
        ...     pl.DataFrame({
        ...         "subject_id": [1, 1, 1, 1, 1],
        ...         "time": [datetime(2020, 1, 1, h) for h in range(5)],
        ...         "code": ["Visit//IP//start", "LOINC//1", "VISIT_DETAIL//Visit//IP//start", "LOINC//2", "X"],
        ...         "visit_occurrence_id": [7, 7, 7, 8, None],
        ...         "visit_specialty": ["Medicare Specialty//11", None, "NUCC//X", None, None],
        ...         "dept_specialty": ["Cardiology", None, None, None, None],
        ...         "source_block": ["visit_occurrence/visit", "measurement/measurement", "visit_detail/visit_detail",
        ...                          "measurement/measurement", "person/gender"],
        ...     }).write_parquet(fp)
        ...     n = fill_visit_columns(Path(d), ["visit_specialty", "dept_specialty", "absent"])
        ...     out = pl.read_parquet(fp)
        >>> n
        {'visit_specialty': 1, 'dept_specialty': 2}
        >>> out["visit_specialty"].to_list()
        ['Medicare Specialty//11', 'Medicare Specialty//11', 'NUCC//X', None, None]
        >>> out["dept_specialty"].to_list()
        ['Cardiology', 'Cardiology', 'Cardiology', None, None]
    """
    from .data_shards import finish_data_shards

    return finish_data_shards(cohort_dir, columns, [], max_workers=1)[0]


def drop_empty_columns(cohort_dir: Path, columns: list[str]) -> list[str]:
    """Leave `columns` out of every data shard when no event has a value in them; returns the columns left out.

    For the extension columns of `omop_pre_meds` options that are off (`OMOP_MEDS.stages.OPTION_COLUMNS`): the
    spec names them on every run, so MEDS-Extract writes them, all null, when their option is off. A column that
    has a value somewhere (e.g. a site's spec fills it another way) is kept, with a warning. Each shard is
    rewritten without them in place (to a temporary file, then swapped in), keeping its row order; only the
    columns' null counts in the Parquet footers are read to decide (a column only where they are missing).

    Examples:
        >>> import tempfile
        >>> with tempfile.TemporaryDirectory() as d:
        ...     fp = Path(d, "data", "train", "0.parquet")
        ...     fp.parent.mkdir(parents=True)
        ...     pl.DataFrame({"subject_id": [1, 2], "code": ["A", "B"], "provider_specialty": [None, None],
        ...                   "record_type": ["X", None]}, schema_overrides={"provider_specialty": pl.String}
        ...     ).write_parquet(fp)
        ...     left_out = drop_empty_columns(Path(d), ["provider_specialty", "record_type", "absent"])
        ...     columns = pl.read_parquet(fp).columns
        >>> left_out, columns
        (['provider_specialty'], ['subject_id', 'code', 'record_type'])
    """
    from .data_shards import finish_data_shards

    return finish_data_shards(cohort_dir, [], columns, max_workers=1)[1]


#: The folder, next to `data/`, that `note_text_output` writes the note text to, one file per data shard.
NOTES_DIR = "notes"
NOTE_TEXT_COLUMNS = ["subject_id", "time", "link_id", "code", "note_title", "note_text"]


def write_note_texts(cohort_dir: Path, pre_MEDS_dir: Path) -> dict[str, int]:
    """Write the text of every note event of `data/<split>/<shard>.parquet` to `notes/<split>/<shard>.parquet`
    (`NOTE_TEXT_COLUMNS`), so a subject's notes are in the split and shard of their events; returns the number of
    rows written (`note_texts_written`) and of those without text (`notes_without_text`).

    A note event is an event of the `note` table (`event_table`); its `time` is the event's leakage-safe time and
    `link_id` its `note_id`, by which `note_title` and `note_text` are joined from the pre-MEDS note table. The
    pre-MEDS table is read once, streaming, and split by the shard of its subject into a staging folder; each
    shard then joins only its own notes. Each data shard gets a file, empty without note events. A `notes/` of an
    earlier run is replaced. No text is logged.

    Examples:
        >>> import tempfile
        >>> from datetime import datetime
        >>> with tempfile.TemporaryDirectory() as d:
        ...     for split, subject in (("train", 1), ("held_out", 2)):
        ...         fp = Path(d, "data", split, "0.parquet")
        ...         fp.parent.mkdir(parents=True)
        ...         pl.DataFrame({
        ...             "subject_id": [subject, subject], "time": [datetime(2020, 1, 1), datetime(2020, 1, 2)],
        ...             "code": ["NOTE//X", "LOINC//1"], "link_id": [10 * subject, None],
        ...             "source_block": ["note/note", "measurement/measurement"],
        ...         }).write_parquet(fp)
        ...     pre = Path(d, "omop_pre_meds")
        ...     pre.mkdir()
        ...     pl.DataFrame({"note_id": [10, 20], "person_id": [1, 2], "note_title": ["T1", "T2"],
        ...                   "note_text": ["text one", None]}).write_parquet(pre / "note.parquet")
        ...     counts = write_note_texts(Path(d), pre)
        ...     train = pl.read_parquet(Path(d, "notes", "train", "0.parquet"))
        ...     held_out = pl.read_parquet(Path(d, "notes", "held_out", "0.parquet"))
        ...     staging_left = Path(d, "notes", ".staging").exists()
        >>> counts, staging_left
        ({'note_texts_written': 2, 'notes_without_text': 1}, False)
        >>> train.columns
        ['subject_id', 'time', 'link_id', 'code', 'note_title', 'note_text']
        >>> train.select("subject_id", "link_id", "note_title").rows(), held_out["subject_id"].to_list()
        ([(1, 10, 'T1')], [2])
    """
    note_fp = pre_MEDS_dir / "note.parquet"
    note_fps = (
        [note_fp]
        if note_fp.is_file()
        else sorted((pre_MEDS_dir / "note").glob("*.parquet"))
    )
    if not note_fps:
        raise FileNotFoundError(
            f"note_text_output: no pre-MEDS note table in {pre_MEDS_dir} to read the note text from (was it "
            "removed by cleanup_intermediates? rerun the whole ETL)."
        )
    notes = pl.scan_parquet(note_fps)
    if "note_text" not in notes.collect_schema():
        raise ValueError(
            f"note_text_output: the pre-MEDS note table in {pre_MEDS_dir} has no note_text column (a site "
            "pre-MEDS config without note_text in the note block's output_data_cols, or nlp_features, which "
            "replace the text by its features)."
        )
    shards = sorted((cohort_dir / "data").rglob("*.parquet"))
    out_dir = cohort_dir / NOTES_DIR
    shutil.rmtree(out_dir, ignore_errors=True)
    staging = out_dir / ".staging"

    def note_events(fp: Path) -> pl.LazyFrame:
        df = pl.scan_parquet(fp)
        return df.filter(event_table(df.collect_schema()) == "note").select(
            "subject_id", "time", "link_id", "code"
        )

    # The shard of each subject with notes: small next to the notes, so the text is read only once.
    subject_shards = pl.concat(
        [
            note_events(fp)
            .select(pl.col("subject_id").cast(pl.Int64))
            .unique()
            .with_columns(shard=pl.lit(i, pl.Int64))
            for i, fp in enumerate(shards)
        ]
    ).collect()
    text_schema = {"note_id": pl.Int64, "note_title": pl.String, "note_text": pl.String}
    notes.select(
        pl.col("person_id").cast(pl.Int64).alias("subject_id"),
        *(pl.col(c).cast(t) for c, t in text_schema.items()),
    ).join(subject_shards.lazy(), on="subject_id").drop("subject_id").sink_parquet(
        pl.PartitionBy(staging, key="shard", include_key=False), mkdir=True
    )
    counts = {"note_texts_written": 0, "notes_without_text": 0}
    for i, fp in enumerate(shards):
        part = staging / f"shard={i}"
        texts = (
            pl.scan_parquet(part / "*.parquet")
            if part.is_dir()
            else pl.LazyFrame(schema=text_schema)
        )
        events = note_events(fp)
        link_type = events.collect_schema()["link_id"]
        out = events.join(
            texts.unique("note_id").with_columns(pl.col("note_id").cast(link_type)),
            left_on="link_id",
            right_on="note_id",
            how="left",
            maintain_order="left",
        ).select(NOTE_TEXT_COLUMNS)
        out_fp = out_dir / fp.relative_to(cohort_dir / "data")
        out_fp.parent.mkdir(parents=True, exist_ok=True)
        out.sink_parquet(out_fp)
        n, without = (
            pl.scan_parquet(out_fp)
            .select(
                pl.len(),
                (pl.col("note_text").is_null() | (pl.col("note_text") == "")).sum(),
            )
            .collect()
            .row(0)
        )
        counts["note_texts_written"] += n
        counts["notes_without_text"] += without
    shutil.rmtree(staging, ignore_errors=True)
    return counts


def code_concept_links(pre_MEDS_dir: Path, event_cfg) -> pl.DataFrame:
    """Returns the OMOP concept each event code stands for, as `code`, `concept_id`: one row per code.

    The codes are rendered with the event config's own code templates on the pre-MEDS tables, and each is
    linked to the concept behind its concept component: the pre-MEDS `preferred_concept_id` for
    `preferred_concept_name` (the concept's `concept_code`, or `<column>:<ids>` in an
    `OMOP_<table>//...` code for a concept missing from the concept table), or a raw `*_concept_id`
    column. Matching the code string against `vocabulary_id//concept_code` instead would miss those
    fallback codes, the raw `concept_id` ones and prefixed ones (e.g. `DRUG_ERA//...`). A code that several
    tables emit (e.g. `measurement` and `observation`) is linked once; one that stands for several concepts gets the lowest `concept_id`,
    with a warning. Templates without a concept column (e.g. `GENDER//{$gender}`) and literal codes are
    not linked.

    Examples:
        >>> import tempfile
        >>> code = 'f"{$preferred_vocabulary_name}//{$preferred_concept_name}"'
        >>> event_cfg = {
        ...     "subject_id_col": "person_id",
        ...     "measurement": {"measurement": {"code": code, "time": "$measurement_datetime"}},
        ...     "observation": {"observation": {"code": code, "time": "$observation_datetime"}},
        ...     "drug_era": {"drug_era": {
        ...         "code": 'f"DRUG_ERA//{$preferred_vocabulary_name}//{$preferred_concept_name}//start"',
        ...         "time": "$drug_era_start_date"}},
        ...     "death": {"death": {"code": "MEDS_DEATH", "time": "$death_date"}},
        ... }
        >>> with tempfile.TemporaryDirectory() as d:
        ...     pl.DataFrame({
        ...         "preferred_vocabulary_name": ["LOINC", "OMOP_measurement"],
        ...         "preferred_concept_name": ["718-7", "measurement_concept_id:2000000001,0"],
        ...         "preferred_concept_id": [3000963, 2000000001],
        ...     }).write_parquet(Path(d) / "measurement.parquet")
        ...     pl.DataFrame({
        ...         "preferred_vocabulary_name": ["LOINC"],
        ...         "preferred_concept_name": ["718-7"],
        ...         "preferred_concept_id": [3000963],
        ...     }).write_parquet(Path(d) / "observation.parquet")
        ...     pl.DataFrame({
        ...         "preferred_vocabulary_name": ["RxNorm"],
        ...         "preferred_concept_name": ["161"],
        ...         "preferred_concept_id": [1125315],
        ...     }).write_parquet(Path(d) / "drug_era.parquet")
        ...     code_concept_links(Path(d), event_cfg).sort("code").rows()
        [('DRUG_ERA//RxNorm//161//start', 1125315), ('LOINC//718-7', 3000963), ('OMOP_measurement//measurement_concept_id:2000000001,0', 2000000001)]
    """
    links = []
    for table, events in event_cfg.items():
        # `etl:` and `sources:` are reserved MESSY keys, `_defaults` a MESSY setting: none is a table.
        if table in RESERVED_SPEC_KEYS or str(table).startswith("_"):
            continue
        if not hasattr(events, "items"):
            continue
        fp = pre_MEDS_dir / f"{table}.parquet"
        if not fp.exists():
            continue
        df = pl.scan_parquet(fp / "*.parquet" if fp.is_dir() else fp)
        columns = set(df.collect_schema().names())
        for event_name, event in events.items():
            if not hasattr(event, "get") or event.get("code") is None:
                continue
            code = Parser()(str(event["code"]))
            concept_col = _concept_column(code.referenced_columns, columns)
            if concept_col is None:
                continue
            needed = (code.referenced_columns | {concept_col}) - columns
            if needed:
                logger.warning(
                    f"Not linking {table}/{event_name} codes to concepts: pre-MEDS table lacks "
                    f"{sorted(needed)} (re-run pre-MEDS with do_overwrite=True)."
                )
                continue
            links.append(
                df.select(
                    code=code.polars_expr,
                    concept_id=pl.col(concept_col).cast(pl.Int64),
                )
                .drop_nulls(["code", "concept_id"])
                .unique()
            )
    schema = {"code": pl.String, "concept_id": pl.Int64}
    if not links:
        return pl.DataFrame(schema=schema)
    links = (
        pl.concat(links)
        .group_by("code")
        .agg(pl.col("concept_id").min(), pl.col("concept_id").n_unique().alias("n"))
        .collect(engine="streaming")
    )
    n_ambiguous = links.filter(pl.col("n") > 1).height
    if n_ambiguous:
        logger.warning(
            f"{n_ambiguous} codes stand for more than one concept (e.g. the same vocabulary_id and "
            "concept_code); they are linked to the lowest concept_id."
        )
    return links.select(list(schema))


def _concept_column(
    code_columns: set[str], columns: set[str] = frozenset()
) -> str | None:
    """The column holding the concept_id behind a code built from `code_columns`, if any: `preferred_concept_id`,
    the one `*_concept_id` the code uses, or the `<column>_concept_id` the table keeps next to its one code column
    (e.g. `visit_specialty_concept_id`)."""
    if "preferred_concept_name" in code_columns:
        return "preferred_concept_id"
    paired = [f"{c}_concept_id" for c in code_columns if f"{c}_concept_id" in columns]
    if len(code_columns) == 1 and paired:
        return paired[0]
    concept_ids = [c for c in code_columns if c.endswith("_concept_id")]
    return concept_ids[0] if len(concept_ids) == 1 else None


def concept_ancestor_codes(
    pre_MEDS_dir: Path, concept_ids: pl.Series
) -> pl.DataFrame | None:
    """The `vocabulary_id//concept_code` of every ancestor of each of `concept_ids`, as `concept_id`,
    `ancestor_codes`: from the source's `concept_ancestor` table, which `omop_pre_meds` copies to the pre-MEDS dir
    (`OMOP_MEDS.pre_meds_utils.write_concept_ancestor`). None, with an info log, without that file.

    Only proper ancestors (`min_levels_of_separation` > 0, never the concept itself) that are valid concepts of
    the `concept` table (no `invalid_reason`) are listed; a concept without any is left out. The hierarchy is that
    of the standard and classification concepts, so a non-standard (source) concept, e.g. an ICD10CM code, gets no
    ancestors of its own: its "Maps to" parent links it into the hierarchy. The hierarchy table is large (tens of
    millions of rows), so it is scanned, kept to the rows of `concept_ids` first, and only then joined to the
    concepts, with the streaming engine.

    Examples:
        >>> import tempfile
        >>> with tempfile.TemporaryDirectory() as d:
        ...     pl.DataFrame({
        ...         "concept_id": [1, 2, 3, 4], "vocabulary_id": ["SNOMED"] * 4,
        ...         "concept_code": ["c1", "c2", "c3", "c4"], "invalid_reason": [None, None, None, "D"],
        ...     }).write_parquet(Path(d, "concept.parquet"))
        ...     pl.DataFrame({
        ...         "ancestor_concept_id": [3, 2, 3, 4, 2, 3], "descendant_concept_id": [3, 1, 1, 1, 2, 2],
        ...         "min_levels_of_separation": [0, 1, 2, 1, 0, 1],
        ...     }).write_parquet(Path(d, CONCEPT_ANCESTOR_FILE))
        ...     concept_ancestor_codes(Path(d), pl.Series([1, 2, 3, None])).sort("concept_id").rows()
        [(1, ['SNOMED//c2', 'SNOMED//c3']), (2, ['SNOMED//c3'])]
    """
    fp = pre_MEDS_dir / CONCEPT_ANCESTOR_FILE
    if not fp.is_file():
        logger.info(
            f"No {CONCEPT_ANCESTOR_FILE} in {pre_MEDS_dir} (the input has no concept_ancestor table): the codes "
            "get no ancestors."
        )
        return None
    ids = concept_ids.drop_nulls().unique().cast(pl.Int64).implode()
    concept = pl.scan_parquet(pre_MEDS_dir / "concept.parquet")
    if "invalid_reason" in concept.collect_schema():
        concept = concept.filter(
            pl.col("invalid_reason").is_null() | (pl.col("invalid_reason") == "")
        )
    ancestor_keys = concept.select(
        ancestor_concept_id=pl.col("concept_id").cast(pl.Int64),
        ancestor_code=pl.concat_str("vocabulary_id", "concept_code", separator="//"),
    )
    hierarchy = pl.scan_parquet(fp)
    if "min_levels_of_separation" in hierarchy.collect_schema():
        hierarchy = hierarchy.filter(pl.col("min_levels_of_separation") > 0)
    ancestors = (
        hierarchy.select(
            concept_id=pl.col("descendant_concept_id").cast(pl.Int64),
            ancestor_concept_id=pl.col("ancestor_concept_id").cast(pl.Int64),
        )
        .filter(
            pl.col("concept_id").is_in(ids)
            & (pl.col("ancestor_concept_id") != pl.col("concept_id"))
        )
        .join(ancestor_keys, on="ancestor_concept_id")
        .group_by("concept_id")
        .agg(ancestor_codes=pl.col("ancestor_code").drop_nulls().unique().sort())
        .collect(engine="streaming")
    )
    logger.info(
        f"Gave {ancestors.height:,} concepts their ancestors from the source's concept_ancestor table "
        f"({ancestors['ancestor_codes'].list.len().sum():,} ancestor codes)."
    )
    return ancestors


def _concept_metadata(codes_source: Path) -> pl.DataFrame:
    """One row per concept_id from the pre-MEDS `codes.parquet` (older runs wrote one row per "Maps to")."""
    df = pl.scan_parquet(codes_source)
    columns = df.collect_schema().names()
    df = df.with_columns(
        pl.lit(None, dtype=pl.String).alias(c)
        for c in ("concept_code", *CONCEPT_ATTRIBUTES)
        if c not in columns
    )
    return (
        df.explode("parent_codes")
        .group_by("concept_id")
        .agg(
            pl.col("vocabulary_id", "concept_code", *CONCEPT_ATTRIBUTES).first(),
            pl.col("description").first(),
            pl.col("parent_codes").drop_nulls().unique().sort(),
        )
        .collect()
    )


def _drop_self_parent(parent_codes: pl.Expr) -> pl.Expr:
    """A standard concept "Maps to" itself; as a parent of its own `vocabulary_id//concept_code` code that
    is a self-reference, so it is dropped there. Empty lists become null."""
    parents = parent_codes.list.set_difference(pl.concat_list(pl.col("base_code")))
    return (
        pl.when(parents.list.len() > 0)
        .then(parents.list.sort())
        .otherwise(None)
        .alias("parent_codes")
    )


def write_codes_metadata(codes: pl.DataFrame, codes_fp: Path) -> None:
    """Atomically writes code metadata as valid `meds.CodeMetadataSchema` (`string`, `list<string>`)."""
    table = codes.to_arrow()
    table = table.cast(
        pa.schema(
            [
                pa.field(f.name, ARROW_STRING_TYPES.get(f.type, f.type))
                for f in table.schema
            ]
        )
    )
    CodeMetadataSchema.validate(table)
    _ensure_parent_dir(codes_fp)
    tmp_fp = codes_fp.with_suffix(".parquet.tmp")
    pq.write_table(table, tmp_fp)
    os.replace(tmp_fp, codes_fp)


def _ensure_parent_dir(path: Path) -> None:
    """Ensure parent directory exists for a file path."""
    path.parent.mkdir(parents=True, exist_ok=True)


def enrich_codes_metadata_with_athena(
    codes_fp: Path, pre_MEDS_dir: Path, athena_csv_dir: Path
) -> None:
    """Fills gaps in a finished `codes.parquet` from a local OHDSI Athena vocabulary download.

    A fallback for concepts the source database's `concept` / `concept_relationship` subset lacks; nothing
    the ETL already wrote is changed. Only codes linked to a concept are considered:

    * a null description gets the Athena `concept_name` of the code's concept, through suMEDS
      (`sumeds.enrich_metadata`, valid concepts only). suMEDS matches `VOCABULARY//CODE`, while OMOP codes
      often carry a `concept_id`, so it is given each concept's Athena `vocabulary_id//concept_code`
      rather than the code itself;
    * null parent codes get the `vocabulary_id//concept_code` of the concepts it "Maps to": the source
      relationships, else Athena's, with target codes from the source `concept` table, else Athena's;
    * a null `vocabulary_id` / `concept_code` is taken from Athena, as are the `CONCEPT_ATTRIBUTES` of a
      concept missing from the source `concept` table.
    """
    athena_csv_dir = Path(athena_csv_dir)
    codes = pl.from_arrow(pq.read_table(codes_fp))
    todo = codes.filter(
        pl.col("concept_id").is_not_null()
        & (pl.col("description").is_null() | pl.col("parent_codes").is_null())
    )
    ids = todo["concept_id"].unique().implode()

    maps_to = (
        pl.scan_parquet(pre_MEDS_dir / "concept_relationship.parquet")
        .filter(pl.col("relationship_id") == "Maps to")
        .select(
            pl.col("concept_id_1").cast(pl.Int64).alias("concept_id"),
            pl.col("concept_id_2").cast(pl.Int64).alias("target_id"),
        )
        .filter(pl.col("concept_id").is_in(ids))
        .collect()
    )
    without_source_maps = todo.filter(
        ~pl.col("concept_id").is_in(maps_to["concept_id"].implode())
    )
    athena_maps_to = (
        _scan_athena_csv(
            athena_csv_dir / "CONCEPT_RELATIONSHIP.csv",
            ["concept_id_1", "concept_id_2"],
        )
        .filter(
            (pl.col("relationship_id") == "Maps to")
            & pl.col("invalid_reason").is_null()
            & pl.col("concept_id_1").is_in(
                without_source_maps["concept_id"].unique().implode()
            )
        )
        .select(
            pl.col("concept_id_1").alias("concept_id"),
            pl.col("concept_id_2").alias("target_id"),
        )
        .collect(engine="streaming")
    )
    maps_to = pl.concat([maps_to, athena_maps_to])

    key_ids = pl.concat([todo["concept_id"], maps_to["target_id"]]).unique().implode()
    source_keys = (
        pl.scan_parquet(pre_MEDS_dir / "concept.parquet")
        .select(pl.col("concept_id").cast(pl.Int64), "vocabulary_id", "concept_code")
        .filter(pl.col("concept_id").is_in(key_ids))
        .collect()
    )
    athena_keys = (
        _scan_athena_csv(athena_csv_dir / "CONCEPT.csv", ["concept_id"])
        .select("concept_id", "vocabulary_id", "concept_code", *CONCEPT_ATTRIBUTES)
        .filter(
            pl.col("concept_id").is_in(key_ids)
            & ~pl.col("concept_id").is_in(source_keys["concept_id"].implode())
        )
        .collect(engine="streaming")
    )
    keys = pl.concat([source_keys, athena_keys], how="diagonal").with_columns(
        key=pl.concat_str("vocabulary_id", "concept_code", separator="//")
    )

    described = (
        enrich_metadata(
            keys.select(code=pl.col("key")).drop_nulls().unique().lazy(),
            EnrichmentConfig(csv_dir=athena_csv_dir, parent_codes=False),
        )
        .select(key=pl.col("code"), _description=pl.col("description"))
        .collect()
    )
    concept_keys = keys.join(described, on="key", how="left").select(
        "concept_id",
        "_description",
        _vocabulary_id=pl.col("vocabulary_id"),
        _concept_code=pl.col("concept_code"),
        **{f"_{c}": pl.col(c) for c in CONCEPT_ATTRIBUTES},
    )
    parents = (
        maps_to.join(keys.select(target_id="concept_id", key="key"), on="target_id")
        .group_by("concept_id")
        .agg(_parent_codes=pl.col("key").drop_nulls().unique())
    )
    filled = (
        codes.join(concept_keys, on="concept_id", how="left")
        .join(parents, on="concept_id", how="left")
        .with_columns(
            pl.coalesce(column, f"_{column}").alias(column)
            for column in (
                "description",
                "vocabulary_id",
                "concept_code",
                *CONCEPT_ATTRIBUTES,
                "parent_codes",
            )
        )
        .with_columns(_drop_self_parent(pl.col("parent_codes")))
        .select(codes.columns)
    )
    write_codes_metadata(filled, codes_fp)
    logger.info(
        "Athena fallback filled "
        f"{filled['description'].is_not_null().sum() - codes['description'].is_not_null().sum()} "
        "descriptions and "
        f"{filled['parent_codes'].is_not_null().sum() - codes['parent_codes'].is_not_null().sum()} "
        f"parent code lists of {codes.height} codes."
    )


def _scan_athena_csv(fp: Path, id_columns: list[str]) -> pl.LazyFrame:
    """Scans an Athena vocabulary file (tab-separated, unquoted) with its concept id columns as Int64."""
    if not fp.is_file():
        raise FileNotFoundError(f"Athena vocabulary file not found: {fp}")
    return pl.scan_csv(
        fp,
        separator="\t",
        quote_char=None,
        null_values=[""],
        infer_schema=False,
    ).with_columns(pl.col(id_columns).cast(pl.Int64))
