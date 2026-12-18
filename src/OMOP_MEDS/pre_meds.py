"""Performs pre-MEDS data wrangling for OMOP datasets."""

import json
import os
import shutil
from collections.abc import Callable, Collection, Iterable, Mapping
from datetime import datetime, timedelta
from typing import Any
from pathlib import Path

# A POLARS_MAX_THREADS the user set (e.g. as `omop-meds-precheck` recommends) is kept.
os.environ.setdefault(
    "POLARS_MAX_THREADS",
    str(
        max(4, len(os.sched_getaffinity(0)) - 2)
        if hasattr(os, "sched_getaffinity")  # Linux only
        else max(4, (os.cpu_count() or 8) - 2)  # macOS / Windows
    ),
)

os.environ["POLARS_STREAMING_CHUNK_SIZE"] = "100000"
import polars as pl
import polars.selectors as cs
import pyarrow.parquet as pq
import logging
from omegaconf import OmegaConf, DictConfig
from omop_schema.scan import scan_table, table_name_from_path

from . import dataset_info, premeds_cfg
from .omop_versions import (
    EXTENSION_COLUMNS,
    SUPPORTED_OMOP_VERSIONS,
    DATETIME_COLS_KEYS,
    MILESTONE_DATETIME_COLS_KEY,
    PLACEHOLDER_COLS_KEY,
    configured_columns,
    datetime_cols,
    milestone_datetime_cols,
    placeholder_settings,
    get_schema_loader,
    load_pre_meds_config,
    load_pre_meds_tables,
    normalize_omop_version,
    pre_meds_config_path,
)
from .pre_meds_utils import (
    ADMISSION_ID,
    SUBJECT_ID,
    get_table_path,
    join_concept,
    set_up_metadata,
    extract_nlp_features,
    build_preferred_event_datetime,
    note_nlp_with_parent_note,
    null_unknown_midnight,
    END_BEFORE_START_TABLES,
    correct_end_before_start,
    count_end_before_start,
    count_milestones_before_start,
    null_milestones_before_start,
    take_datetime_cols,
    datetime_sources,
    provider_specialty_lookup,
    SPECIALTY_COLUMNS,
    null_placeholders,
    count_placeholders,
    is_placeholder_id,
    VISIT_TABLES,
    add_record_type,
    move_to_visit_end,
    visit_ends,
    open_visits,
    open_visit_placement,
    last_event_times,
    billing_copy_keys,
    drop_billing_copies_from_files,
    SOURCE_VALUE,
    frequent_source_values,
    source_value_lookup,
    split_value_at_end,
    sink_parquet_atomic,
    VALUE_AT_END_TABLES,
)
from .unknown_times import (
    DECISIONS_FILE,
    decide,
    describe,
    midnight_mode,
    profile_midnights,
    write_decisions,
)
from .pre_meds_data_loader import ShardedTableDataLoader, rewrite_large_footers
from .query_time import MANIFEST_FILE, QueryTimes, resolve_query_times
from tqdm import tqdm

logger = logging.getLogger(__name__)

DATA_FILE_EXTENSIONS = premeds_cfg.raw_data_extensions
#: The tables pre-MEDS writes besides those of its table preprocessors (`set_up_metadata`).
METADATA_TABLES = (
    "person_birth_death",
    "concept",
    "concept_relationship",
    "concept_ancestor",
    "codes",
)
#: Event tables whose events carry the specialty of their own provider (`provider_specialty`), besides the
#: visit's (`visit_specialty`): the provider is known when the event is recorded.
PROVIDER_TABLES = (
    "condition_occurrence",
    "drug_exposure",
    "procedure_occurrence",
    "measurement",
    "observation",
    "device_exposure",
    "note",
)
#: The procedure end, which CDM 5.3 lacks: null there, so the shared event config gives no end event.
PROCEDURE_END_COLUMNS = {
    "procedure_end_date": pl.Date,
    "procedure_end_datetime": pl.Datetime("us"),
}
#: Tables converted only when the `omop_pre_meds` option of the same name is on (all off by default). The spec reads
#: them, so a table that is off, or that the input's CDM version lacks (episode before 5.4), is written without rows.
OPTIONAL_TABLES = ("payer_plan_period", "note_nlp", "episode")
#: The directory, in the pre-MEDS output, of the source values `source_value_fallback` may use, one file per table.
SOURCE_VALUES_DIR = ".source_values"
#: The note's text: the bulk of a note table and its most identifying column. No event of the packaged spec reads
#: it, so the pre-MEDS note table keeps it only when something does (`keeps_note_text`).
NOTE_TEXT = "note_text"


#: The visits without an end, the rows of them `open_visit_known_at_end` and `open_visit_stale_days` placed or left
#: out per table, and the query times used (`OPEN_VISITS_FILE` in the pre-MEDS dir), recorded in
#: `metadata/dataset.json` as `omop_meds.open_visits`.
OPEN_VISITS_FILE = "open_visits.json"
OPEN_VISIT_MODES = ("keep", "query_time", "drop")


def keeps_note_text(cfg: Mapping, nlp_config: Mapping | None) -> bool:
    """Whether the pre-MEDS note table keeps `note_text`: with `note_text_output` on (the post-stage writes it to
    `notes/`), with the `nlp_features` reading it, or when the spec's note block reads it (`required_tables`,
    the columns per table of the spec, as the `omop_pre_meds` stage passes them).

    Examples:
        >>> keeps_note_text({"required_tables": {"note": ["note_id", "note_title"]}}, None)
        False
        >>> keeps_note_text({"required_tables": {"note": ["note_id", "note_text"]}}, None)
        True
        >>> keeps_note_text({"note_text_output": True}, None)
        True
        >>> keeps_note_text({}, {"enabled": True, "text_column": "note_text"})
        True
    """
    required = cfg.get("required_tables") or {}
    spec_reads = isinstance(required, Mapping) and NOTE_TEXT in (
        required.get("note") or []
    )
    nlp_reads = bool(
        nlp_config
        and nlp_config.get("enabled", False)
        and nlp_config.get("text_column") == NOTE_TEXT
    )
    return bool(cfg.get("note_text_output", False)) or spec_reads or nlp_reads


def optional_tables_off(options: Mapping, omop_version: str) -> set[str]:
    """The `OPTIONAL_TABLES` that are not converted: their option is off, or CDM `omop_version` lacks them.

    Examples:
        >>> sorted(optional_tables_off({"note_nlp": True, "episode": True}, "5.3"))
        ['episode', 'payer_plan_period']
        >>> optional_tables_off({t: True for t in OPTIONAL_TABLES}, "5.4")
        set()
    """
    cdm = set(get_schema_loader(omop_version).get_table_names())
    return {t for t in OPTIONAL_TABLES if not options.get(t, False) or t not in cdm}


#: Files of the MIMIC-IV OMOP demo carry this prefix (`2b_concept.csv`).
DEMO_FILE_PREFIX = "2b_"


def _is_person_table(path: Path) -> bool:
    """Whether `path` is an OMOP person table: a `person` directory, or a `person` file of a table type."""
    if path.name == "person":
        return path.is_dir()
    return any(path.name == f"person{ext[1:]}" for ext in DATA_FILE_EXTENSIONS)


def find_omop_root(input_dir: Path) -> Path:
    """The directory under `input_dir` that holds the OMOP tables: `input_dir` itself, or the one directory below
    it with a `person` table (e.g. the `1_omop_data_csv` folder of the MIMIC-IV OMOP demo download).

    Examples:
        >>> import tempfile
        >>> with tempfile.TemporaryDirectory() as d:
        ...     d = Path(d)
        ...     (d / "person.csv").touch()
        ...     find_omop_root(d) == d
        True

        The demo download also holds Achilles summaries (`2_achilles_json/person.json`), which are no table:

        >>> with tempfile.TemporaryDirectory() as d:
        ...     d = Path(d)
        ...     for sub in ("demo/1_omop_data_csv", "demo/2_achilles_json"):
        ...         (d / sub).mkdir(parents=True)
        ...     (d / "demo/1_omop_data_csv/person.csv").touch()
        ...     (d / "demo/2_achilles_json/person.json").touch()
        ...     find_omop_root(d).relative_to(d).as_posix()
        'demo/1_omop_data_csv'
        >>> with tempfile.TemporaryDirectory() as d:
        ...     find_omop_root(Path(d))
        Traceback (most recent call last):
            ...
        FileNotFoundError: No OMOP person table in ...
    """
    if any(_is_person_table(p) for p in input_dir.glob("person*")):
        return input_dir
    candidates = sorted(
        {p.parent for p in input_dir.rglob("person*") if _is_person_table(p)}
    )
    if len(candidates) == 1:
        logger.info(f"Reading the OMOP tables in {candidates[0]}")
        return candidates[0]
    if not candidates:
        raise FileNotFoundError(
            f"No OMOP person table in {input_dir} or the directories below it."
        )
    raise FileNotFoundError(
        f"More than one directory under {input_dir} has an OMOP person table: "
        f"{[str(c) for c in candidates]}. Point input_dir at one of them."
    )


def unprefixed_view(omop_dir: Path, view_dir: Path) -> Path:
    """`omop_dir`, or, if some of its tables carry the MIMIC-IV OMOP demo's `2b_` prefix, a directory of links
    to its entries under their unprefixed names (`concept.csv` -> `2b_concept.csv`).

    The raw data is never renamed or modified.

    Examples:
        >>> import tempfile
        >>> with tempfile.TemporaryDirectory() as d:
        ...     d = Path(d)
        ...     (d / "raw").mkdir()
        ...     for name in ("person.csv", "2b_concept.csv"):
        ...         _ = (d / "raw" / name).write_text(name)
        ...     view = unprefixed_view(d / "raw", d / "view")
        ...     sorted(p.name for p in view.iterdir()), (view / "concept.csv").read_text()
        (['concept.csv', 'person.csv'], '2b_concept.csv')
        >>> with tempfile.TemporaryDirectory() as d:
        ...     (Path(d) / "person.csv").touch()
        ...     unprefixed_view(Path(d), Path(d) / "view") == Path(d)
        True
    """
    entries = sorted(omop_dir.iterdir())
    if not any(p.name.startswith(DEMO_FILE_PREFIX) for p in entries):
        return omop_dir
    view_dir.mkdir(parents=True, exist_ok=True)
    for old in view_dir.iterdir():
        old.unlink()
    names = {p.name for p in entries}
    for entry in entries:
        name = entry.name
        if name.startswith(DEMO_FILE_PREFIX):
            name = name[len(DEMO_FILE_PREFIX) :]
            if name in names:
                continue
        os.symlink(entry.resolve(), view_dir / name)
    logger.info(
        f"Reading the {DEMO_FILE_PREFIX}-prefixed tables of {omop_dir} under their OMOP names."
    )
    return view_dir


def migrate_legacy_batched_outputs(pre_MEDS_dir: Path) -> list[str]:
    """Rename batched pre-MEDS tables from the old `<table>.parquet/` layout to `<table>/`.

    A table written in several batches is a directory of parts. Older versions named it `<table>.parquet/`,
    which MEDS-Extract >= 0.7 does not read: it expects a sub-sharded `<table>/*.parquet` directory or a bare
    `<table>.parquet` file. Renaming keeps a completed (`.done`) pre-MEDS output from an older version usable.

    Returns:
        The names of the renamed tables.

    Examples:
        >>> import tempfile
        >>> with tempfile.TemporaryDirectory() as d:
        ...     legacy = Path(d) / "measurement.parquet"
        ...     legacy.mkdir()
        ...     _ = (legacy / "part_00001.parquet").write_bytes(b"")
        ...     _ = (Path(d) / "person.parquet").write_bytes(b"")
        ...     renamed = migrate_legacy_batched_outputs(Path(d))
        ...     renamed, sorted(p.name for p in Path(d).iterdir()), (Path(d) / "measurement").is_dir()
        (['measurement'], ['measurement', 'person.parquet'], True)
    """
    renamed = []
    for legacy_dir in sorted(pre_MEDS_dir.glob("*.parquet")):
        target = legacy_dir.with_suffix("")
        if legacy_dir.is_dir() and not target.exists():
            legacy_dir.replace(target)
            logger.info(f"Renamed legacy batched output {legacy_dir} to {target}")
            renamed.append(target.name)
    return renamed


def check_configured_columns(
    table: str,
    block: Mapping,
    input_columns: Collection[str],
    omop_version: str,
    config_name: str,
) -> None:
    """Warn of the columns the table block `block` of the pre-MEDS config `config_name` reads that the input
    `table` lacks: CDM columns are added to its pre-MEDS table as nulls (`to_canonical_columns`), any other
    column is left out. A CDM column may be missing from an export of another CDM version, or an incomplete one;
    any other column may be misspelled. Extension columns some exports add (`EXTENSION_COLUMNS`) may be missing.
    Input columns are first renamed by the block's `column_renames`.

    Raises:
        ValueError: If the input has none of the `reference_cols` or none of the `datetime_resolver` columns:
            no event of the table would get its concept, or its time.

    Examples:
        >>> block = {"reference_cols": ["note_type_concept_id"], "output_data_cols": ["note_date", "note_titel"]}
        >>> check_configured_columns("note", block, ["note_type_concept_id"], "5.3", "omop_5.3.yaml")
        >>> check_configured_columns("note", block, ["note_date"], "5.3", "omop_5.3.yaml")
        Traceback (most recent call last):
            ...
        ValueError: The input note table has none of the reference_cols ['note_type_concept_id'] that omop_5.3.yaml configures for OMOP 5.3, so no note event would get its concept. ...
    """
    renames = block.get("column_renames") or {}
    input_columns = {renames.get(c, c) for c in input_columns}
    groups = configured_columns(block)
    missing = [c for cols in groups.values() for c in cols if c not in input_columns]
    for key, what in (("reference_cols", "concept"), ("datetime_resolver", "time")):
        if groups[key] and set(groups[key]) <= set(missing):
            raise ValueError(
                f"The input {table} table has none of the {key} {groups[key]} that {config_name} configures "
                f"for OMOP {omop_version}, so no {table} event would get its {what}. Check the column names, "
                "and that omop_version (OMOP_VERSION) is the export's CDM version."
            )
    cdm = {
        renames.get(c, c)
        for c in get_schema_loader(omop_version).get_polars_schema(table)
    }
    in_cdm = sorted({c for c in missing if c in cdm})
    unknown = sorted(set(missing) - cdm - EXTENSION_COLUMNS.get(table, set()))
    if not (in_cdm or unknown):
        return
    message = f"The input {table} table lacks columns that {config_name} configures for OMOP {omop_version}."
    if in_cdm:
        message += (
            f" CDM {omop_version} column(s) {in_cdm} are added to its pre-MEDS table as nulls: the export may be "
            "of another CDM version, or incomplete."
        )
    if unknown:
        message += (
            f" {unknown} are not CDM {omop_version} fields of {table} and are left out of its pre-MEDS table: "
            "they may be misspelled."
        )
    logger.warning(message)


def to_canonical_columns(
    df: pl.LazyFrame,
    columns: Collection[str],
    renames: Mapping[str, str],
    cdm_schema: Mapping[str, pl.DataType],
) -> pl.LazyFrame:
    """Rename the columns of `df` by `renames` (an older CDM version's names to the CDM 5.4 ones) and add each of
    the configured `columns` that `df` lacks but the CDM table `cdm_schema` has as a null of its CDM type, so
    that every CDM version gives the event config the same columns. Other missing columns stay missing.

    Examples:
        >>> df = pl.LazyFrame({"admitting_source_value": ["ER"]})
        >>> cdm = {"admitting_source_value": pl.String, "visit_end_date": pl.Date}
        >>> renames = {"admitting_source_value": "admitted_from_source_value"}
        >>> columns = ["admitted_from_source_value", "visit_end_date", "xtn_ward"]
        >>> dict(to_canonical_columns(df, columns, renames, cdm).collect_schema())
        {'admitted_from_source_value': String, 'visit_end_date': Date}
    """
    names = set(df.collect_schema().names())
    df = df.rename(
        {old: new for old, new in renames.items() if old in names and new not in names}
    )
    names = set(df.collect_schema().names())
    cdm = {renames.get(c, c): dtype for c, dtype in cdm_schema.items()}
    return df.with_columns(
        pl.lit(None, cdm[c]).alias(c)
        for c in dict.fromkeys(columns)
        if c not in names and c in cdm
    )


def decide_unknown_midnights(
    OMOP_input_dir: Path,
    pre_MEDS_dir: Path,
    table_fps: list[Path],
    data_loader: ShardedTableDataLoader,
) -> dict[str, dict]:
    """`midnight_is_unknown_time: auto`: profile each table's midnights and decide which are unknown times.

    One streaming pass over each table's `*_datetime` and `*_type_concept_id` columns (batch by batch for
    batched tables). Every decision is logged and written to `unknown_times.DECISIONS_FILE`, from which it is
    recorded in `metadata/dataset.json`. Returns the rules per table.
    """
    profiles = {}
    for fp in table_fps:
        table = table_name_from_path(fp)
        batches = [
            profile_midnights(df) for df in data_loader.iter_table_batches(table, fp)
        ]
        if batches:
            profiles[table] = (
                pl.concat(batches)
                .group_by("column", "type_concept_id")
                .agg(pl.exclude("column", "type_concept_id").sum())
            )
    type_ids = {t for p in profiles.values() for t in p["type_concept_id"].drop_nulls()}
    type_names = {}
    if type_ids and (concept_fp := get_table_path(OMOP_input_dir, "concept")):
        concept = data_loader.load_table(concept_fp)
        if concept is not None:
            type_names = dict(
                concept.filter(
                    pl.col("concept_id").cast(pl.Int64).is_in(list(type_ids))
                )
                .select(pl.col("concept_id").cast(pl.Int64), "concept_name")
                .collect()
                .iter_rows()
            )
    rules, decisions = {}, []
    for table, profile in profiles.items():
        rules[table], table_decisions = decide(table, profile, type_names)
        decisions += table_decisions
    logger.info("midnight_is_unknown_time=auto decided:")
    for decision in decisions:
        logger.info(f"  {describe(decision)}")
    write_decisions(pre_MEDS_dir, decisions)
    return rules


def write_frequent_source_values(
    batches: Iterable[pl.LazyFrame],
    reference_cols: list[str],
    source_value_cols: list[str],
    min_count: int,
    fp: Path,
    table: str,
    lookup_fp: Path | None = None,
) -> None:
    """Write to `fp` the source values that at least `min_count` rows of `table` without a concept have
    (`frequent_source_values`, over all its `batches`), and log how many rows and values fall back. Values that
    are codes of the table's declared vocabularies (the lookup at `lookup_fp`) get their concept instead, so they
    are left out. Only counts are logged, never a value."""
    counts = frequent_source_values(
        batches, reference_cols, source_value_cols, min_count
    )
    if lookup_fp is not None and lookup_fp.is_file():
        counts = counts.join(
            pl.read_parquet(lookup_fp, columns=[SOURCE_VALUE]),
            on=SOURCE_VALUE,
            how="anti",
        )
    fp.parent.mkdir(parents=True, exist_ok=True)
    counts.select(SOURCE_VALUE).write_parquet(fp)
    logger.info(
        f"{table}: {counts['rows'].sum():,} rows without a concept are coded by one of {counts.height:,} source "
        f"values that at least {min_count} such rows have; rarer ones stay UNK."
    )


def write_reference_source_values(
    source_values: pl.DataFrame, fp: Path, table: str
) -> None:
    """Write to `fp` the source values of `table` a reference build kept (`OMOP_MEDS.reference`), in place of
    `write_frequent_source_values`. Only their count is logged, never a value."""
    values = source_values.filter(pl.col("table") == table).select(SOURCE_VALUE)
    fp.parent.mkdir(parents=True, exist_ok=True)
    values.write_parquet(fp)
    logger.info(
        f"{table}: rows without a concept are coded by one of the {values.height:,} source values the reference "
        "kept; others stay UNK."
    )


def source_value_vocabularies(
    option: Mapping | None, preprocessors: Mapping, omop_version: str
) -> dict[str, list[str]]:
    """The `source_value_vocabularies` option as `{table: [vocabulary_id, ...]}`, checked against the tables whose
    pre-MEDS block has `source_value_cols`. A single vocabulary may be given as a string.

    Raises:
        ValueError: If a table has no `source_value_cols` in the OMOP version's pre-MEDS config.

    Examples:
        >>> tables = {"procedure_occurrence": {"source_value_cols": ["procedure_source_value"]}, "drug_era": {}}
        >>> source_value_vocabularies({"procedure_occurrence": "SITE_PROC"}, tables, "5.4")
        {'procedure_occurrence': ['SITE_PROC']}
        >>> source_value_vocabularies({"drug_era": ["RxNorm"]}, tables, "5.4")
        Traceback (most recent call last):
            ...
        ValueError: source_value_vocabularies names ['drug_era'], which have no source value to look up in the OMOP 5.4 pre-MEDS config; tables with one: ['procedure_occurrence']. ...
    """
    declared = {
        str(t): [str(v)] if isinstance(v, str) else [str(x) for x in v or []]
        for t, v in (option or {}).items()
    }
    known = sorted(t for t, b in preprocessors.items() if b.get("source_value_cols"))
    if unknown := sorted(set(declared) - set(known)):
        raise ValueError(
            f"source_value_vocabularies names {unknown}, which have no source value to look up in the OMOP "
            f"{omop_version} pre-MEDS config; tables with one: {known}. Use the OMOP table names, e.g. "
            "\"overrides=['++stage_cfg.source_value_vocabularies={procedure_occurrence:[SITE_PROC]}']\"."
        )
    return {t: v for t, v in declared.items() if v}


def write_source_value_lookups(
    vocabularies: Mapping[str, list[str]],
    concept_df: pl.LazyFrame,
    concept_relationship_df: pl.LazyFrame | None,
    prefer_source: bool,
    fp: Callable[[str], Path],
) -> None:
    """Write each declared table's `source_value_lookup` to `fp(table)`, and log, per table, how many codes it
    has and how many map to a standard concept; warn of a declared vocabulary the concept table lacks."""
    wanted = sorted({v for vs in vocabularies.values() for v in vs})
    present = set(
        concept_df.select(pl.col("vocabulary_id").cast(pl.String))
        .filter(pl.col("vocabulary_id").is_in(wanted))
        .unique()
        .collect(engine="streaming")["vocabulary_id"]
    )
    for table, vocabs in vocabularies.items():
        if missing := [v for v in vocabs if v not in present]:
            logger.warning(
                f"source_value_vocabularies: the concept table has no concept of {missing} (declared for {table}): "
                "no source value is looked up there. Check the vocabulary_id spelling."
            )
        lookup = source_value_lookup(
            concept_df, concept_relationship_df, vocabs, prefer_source
        )
        fp(table).parent.mkdir(parents=True, exist_ok=True)
        lookup.write_parquet(fp(table))
        logger.info(
            f"{table}: a row without any concept whose source value is one of {lookup.height:,} unambiguous codes "
            f"of {vocabs} gets that concept ({int(lookup['mapped'].sum()):,} of them via 'Maps to' to a standard "
            "concept)."
        )


def main(cfg: DictConfig) -> None:
    """Converts the raw OMOP tables in `cfg.raw_input_dir` into pre-MEDS tables in `cfg.pre_MEDS_dir`.

    `cfg` holds the options of the `omop_pre_meds` stage (`OMOP_MEDS.stages.pre_meds_config`). The OMOP tables
    may also be in the one directory below `raw_input_dir` with a person table, and carry the MIMIC-IV OMOP
    demo's `2b_` prefix. Every table in `cfg.required_tables` is written, empty if the input has no rows for
    it, so that a MESSY spec listing it finds it. With `cfg.reference_dataset`, the reference build's options,
    `midnight_is_unknown_time: auto` decisions and kept source values are applied (`OMOP_MEDS.reference`).
    """
    reference = None
    if cfg.get("reference_dataset"):
        from .reference import load_reference, reference_options
        from .stages import PRE_MEDS_DEFAULTS

        reference = load_reference(cfg.reference_dataset)
        logger.info(
            f"Building with the settings of the reference build {reference.dataset.get('dataset_name')} "
            f"{reference.dataset.get('dataset_version')}."
        )
        options = {k: cfg[k] for k in PRE_MEDS_DEFAULTS if k in cfg}
        cfg = OmegaConf.merge(
            cfg, reference_options(options, reference, PRE_MEDS_DEFAULTS)
        )

    omop_version = normalize_omop_version(
        cfg.get("omop_version") or dataset_info.omop_version
    )
    logger.info(f"Expecting OMOP version: {omop_version}")
    # Loaded afresh on every run: the setup below pops each table's `datetime_resolver`, and a config shared
    # across runs would then make a second run in this process build notes without `preferred_time`, the
    # last-edit timestamp that prevents temporal leakage.
    site_config = cfg.get("pre_meds_config")
    preprocessors, common = load_pre_meds_config(omop_version, site_config)
    logger.info(f"Loaded table preprocessors from {pre_meds_config_path(omop_version)}")
    if site_config:
        logger.info(f"Layered the site pre-MEDS config {site_config} over them.")
    functions = {}
    schema_loader = get_schema_loader(omop_version)
    nlp_config = common.get("nlp_features", None)
    keep_note_text = keeps_note_text(cfg, nlp_config)
    if not keep_note_text:
        logger.info(
            f"{NOTE_TEXT} not kept in pre-MEDS (no NLP features, no note text output, spec doesn't read it)."
        )
    elif cfg.get("note_text_output", False):
        logger.warning(
            "note_text_output=true: the note text is kept in the pre-MEDS note table and written to notes/ in the "
            "output: identifying text, to protect like the OMOP export."
        )
    # Texts that mean "no value" and provider/care site IDs that mean "no row" (a site's dummy rows): nulled, so
    # that they give no event or category. Unset (nothing nulled) unless a site config sets them.
    placeholder_values, placeholder_ids = placeholder_settings(common)
    if placeholder_values or placeholder_ids:
        logger.info(
            f"Placeholders (site config): values {placeholder_values} (trimmed, case-sensitive) and IDs "
            f"{placeholder_ids} mean no value; see the counts nulled per table below."
        )

    if cfg.prefer_source:
        logger.warning(
            "Preferring source values over mapped values when available (e.g., Epic over LOINC)."
            " This has major implications for downstream analysis."
        )
    # The CDM's general conventions fill an unknown time of day with 00:00:00; such times can be nulled so that each
    # event falls back to its date at the end (or, for visit starts, the start) of the day. Off by default; `auto`
    # decides per column and type concept from the data (see `unknown_times`), True nulls every midnight.
    midnight_is_unknown_time = midnight_mode(cfg["midnight_is_unknown_time"])
    if midnight_is_unknown_time is False:
        logger.info(
            "midnight_is_unknown_time=false (default): times of exactly 00:00:00 are kept. If the source fills unknown "
            "times with midnight, as the OMOP CDM's general conventions do, those events leak into the rest of their "
            "day; omop-meds-precheck shows whether it does and recommends a setting."
        )
    off_tables = optional_tables_off(cfg, omop_version)
    # A row without any concept is coded by its source value, when that is frequent enough (#90). Off by default.
    source_value_fallback = bool(cfg["source_value_fallback"])
    source_value_min_count = int(cfg["source_value_min_count"])
    # Source values that are codes of a vocabulary the site declares for the table get that concept (#90).
    lookup_vocabularies = source_value_vocabularies(
        cfg.get("source_value_vocabularies"), preprocessors, omop_version
    )
    if source_value_fallback:
        logger.info(
            "source_value_fallback=true: rows without any concept are coded by their source value, "
            f"OMOP_<table>_SOURCE//<text>, if at least {source_value_min_count} such rows of their table have it."
        )
    # With a reference, the source values it kept, instead of those frequent enough in this input.
    reference_source_values = None
    if reference is not None and source_value_fallback and source_value_min_count > 1:
        reference_source_values = reference.source_values()
        if reference_source_values is None:
            message = (
                "reference_dataset: the reference recorded no kept source values (omop_meds.source_values_file, "
                "written from the release after 0.7.1)"
            )
            if cfg.get("reference_strict", False):
                raise ValueError(f"{message} (reference_strict=true).")
            logger.warning(f"{message}: they are counted on this input instead.")
        else:
            logger.info(
                f"source_value_fallback: coding by the {reference_source_values.height:,} source values the "
                "reference kept, not by their counts in this input."
            )
    # Per table, the rules of `auto` mode; None nulls every midnight (True), and False keeps them all.
    midnight_rules: dict[str, dict] | None = None
    # Each event's provenance, its `*_type_concept_id`, as the `record_type` column (on by default).
    record_type = bool(cfg["record_type"])
    MEDS_input_dir = Path(cfg.pre_MEDS_dir)
    MEDS_input_dir.mkdir(parents=True, exist_ok=True)
    migrate_legacy_batched_outputs(MEDS_input_dir)
    limit = cfg["limit_subjects"]
    limit_seed = cfg.get("limit_subjects_seed", 0)
    if limit > 0:
        if limit_seed is None:
            logger.info(
                f"Limiting to the first {limit} persons of the person table (limit_subjects_seed=null), "
                "for debugging purposes."
            )
        else:
            logger.info(
                f"Limiting to a random sample of {limit} persons, seeded by limit_subjects_seed={limit_seed}, "
                "for debugging purposes."
            )
    done_fp = MEDS_input_dir / ".done"
    if done_fp.is_file() and not cfg.do_overwrite:
        logger.info(
            f"Pre-MEDS transformation already complete as {done_fp} exists and "
            f"do_overwrite={cfg.do_overwrite}. Returning."
        )
        return
    elif cfg.do_overwrite:
        logger.info(
            f"do_overwrite=True, removing existing pre-MEDS directory at {MEDS_input_dir}"
        )
        shutil.rmtree(MEDS_input_dir, ignore_errors=True)
        MEDS_input_dir.mkdir(parents=True, exist_ok=True)
    else:
        if any(MEDS_input_dir.iterdir()):
            logger.warning(
                f"Partial run found at {MEDS_input_dir}; will not overwrite existing files"
            )
    OMOP_input_dir = unprefixed_view(
        find_omop_root(Path(cfg.raw_input_dir)), MEDS_input_dir / ".omop_input"
    )
    rewritten_dir = MEDS_input_dir / ".omop_input_rewritten"
    if cfg.get("pre_meds_rewrite_large_footers", True):
        OMOP_input_dir = rewrite_large_footers(
            OMOP_input_dir,
            rewritten_dir,
            set(schema_loader.get_table_names()) - set(cfg["tables_to_ignore"]),
        )
    all_fps = []
    # Every table of the OMOP version, in the order of its CDM specification.
    for table in schema_loader.get_table_names():
        table_path = get_table_path(OMOP_input_dir, table)
        if table_path is None:
            logger.warning(f"No files found for {table}")
            continue
        all_fps.append(table_path)

    def source_value_lookup_fp(table_name: str) -> Path:
        """Where the source value lookup of a table declared in `source_value_vocabularies` is written."""
        return MEDS_input_dir / SOURCE_VALUES_DIR / f"{table_name}_lookup.parquet"

    def lookup_fp(table_name: str) -> Path | None:
        """The source value lookup of `table_name`, if it is declared in `source_value_vocabularies`."""
        return (
            source_value_lookup_fp(table_name)
            if table_name in lookup_vocabularies
            else None
        )

    def source_values_fp(table_name: str) -> Path | None:
        """Where the frequent source values of `table_name` are written before it is converted
        (`write_frequent_source_values`); None when every value may be used."""
        if source_value_min_count <= 1:
            return None
        return MEDS_input_dir / SOURCE_VALUES_DIR / f"{table_name}.parquet"

    # Per table, the CDM datetimes its block's `start_datetime_cols` and `end_datetime_cols` replace, and by what.
    table_datetime_cols: dict[str, dict[str, list[str]]] = {}
    # Per table, its CDM start datetime and its block's `milestone_datetime_cols`, which must not precede the start.
    table_milestones: dict[str, tuple[str, list[str]]] = {}
    # Per table, its block's `placeholder_cols`: columns whose `placeholder_values` are nulled.
    table_placeholder_cols: dict[str, list[str]] = {}

    def add_preprocessor(
        table_name,
        preprocessor_cfg,
    ):
        logger.info(f"  Adding preprocessor for {table_name}:\n{preprocessor_cfg}")
        renames = dict(preprocessor_cfg.pop("column_renames", None) or {})
        columns = [
            c for group in configured_columns(preprocessor_cfg).values() for c in group
        ]
        datetime_resolver_cfg = preprocessor_cfg.pop("datetime_resolver", None)
        cdm_schema = schema_loader.get_polars_schema(table_name)
        table_datetime_cols[table_name] = datetime_cols(
            table_name,
            preprocessor_cfg,
            [renames.get(c, c) for c in cdm_schema],
        )
        milestones = milestone_datetime_cols(
            table_name, preprocessor_cfg, [renames.get(c, c) for c in cdm_schema]
        )
        placeholder_cols = [
            str(c) for c in preprocessor_cfg.get(PLACEHOLDER_COLS_KEY) or []
        ]
        for key in (
            *DATETIME_COLS_KEYS.values(),
            MILESTONE_DATETIME_COLS_KEY,
            PLACEHOLDER_COLS_KEY,
        ):
            preprocessor_cfg.pop(key, None)
        if table_name == "note" and not keep_note_text:
            # Most of the note table's size, and its most identifying text: left on disk only while needed.
            preprocessor_cfg["output_data_cols"] = [
                c
                for c in preprocessor_cfg.get("output_data_cols") or []
                if c != NOTE_TEXT
            ]
        if placeholder_cols:
            # Listing a column is enough: a site spec selects on it, so it is kept.
            output_data_cols = list(preprocessor_cfg.get("output_data_cols") or [])
            preprocessor_cfg["output_data_cols"] = output_data_cols + [
                c for c in placeholder_cols if c not in output_data_cols
            ]
            if placeholder_values:
                table_placeholder_cols[table_name] = placeholder_cols
            else:
                logger.warning(
                    f"{table_name}: `{PLACEHOLDER_COLS_KEY}` lists {placeholder_cols}, but the site config sets no "
                    "`placeholder_values`: nothing is nulled."
                )
        if milestones:
            table_milestones[table_name] = milestones
            # Listing a milestone is enough: the site spec reads it, so it is kept.
            output_data_cols = list(preprocessor_cfg.get("output_data_cols") or [])
            preprocessor_cfg["output_data_cols"] = output_data_cols + [
                c for c in milestones[1] if c not in output_data_cols
            ]
        if table_datetime_cols[table_name]:
            # Kept for a site spec to read: where each custom-timed event's time came from (`datetime_sources`).
            preprocessor_cfg["output_data_cols"] = [
                *(preprocessor_cfg.get("output_data_cols") or []),
                *datetime_source_cols(table_name),
            ]
        functions[table_name] = join_concept(
            table_name=table_name,
            **preprocessor_cfg,
            prefer_source=cfg.prefer_source,
            source_value_fallback=source_value_fallback,
            source_values_fp=source_values_fp(table_name),
            source_value_lookup_fp=lookup_fp(table_name),
        )
        if milestones:
            # Inside the start columns and the end-before-start correction, so that it compares with the final start.
            functions[table_name] = wrap_with_null_milestones_before_start(
                functions[table_name], table_name
            )
        if table_name in END_BEFORE_START_TABLES:
            # Inside the midnight nulling below, so that it compares with the start as its event is timed.
            functions[table_name] = wrap_with_correct_end_before_start(
                functions[table_name], table_name
            )
        if table_datetime_cols[table_name]:
            # Between the midnight nulling and the end-before-start correction, so that both apply to the times used.
            functions[table_name] = wrap_with_datetime_cols(
                functions[table_name], table_name
            )
        if midnight_is_unknown_time is not False:
            # Before the datetime resolver, so that a note at midnight falls back to the end of its date, and its
            # last edit overrides that only when later.
            functions[table_name] = wrap_with_null_unknown_midnight(
                functions[table_name], table_name
            )
        if datetime_resolver_cfg is not None:
            functions[table_name] = wrap_with_datetime_resolver(
                functions[table_name], datetime_resolver_cfg
            )
        base_fn = functions[table_name]

        def canonical_fn(
            df: pl.LazyFrame, concept_df: pl.LazyFrame, person_df: pl.LazyFrame
        ) -> pl.LazyFrame:
            df = to_canonical_columns(df, columns, renames, cdm_schema)
            if listed := table_placeholder_cols.get(table_name):
                count_placeholder_values(table_name, df, listed)
                df = null_placeholders(df, listed, placeholder_values)
            return base_fn(df, concept_df, person_df)

        functions[table_name] = canonical_fn

    def null_midnights(df: pl.LazyFrame, table_name: str) -> pl.LazyFrame:
        if midnight_is_unknown_time is False:
            return df
        # Read when the table is processed, after the `auto` profile below has filled `midnight_rules`.
        rules = None if midnight_rules is None else midnight_rules.get(table_name, {})
        return null_unknown_midnight(df, rules)

    def wrap_with_null_unknown_midnight(base_fn, table_name: str):
        def fn(
            df: pl.LazyFrame, concept_df: pl.LazyFrame, person_df: pl.LazyFrame
        ) -> pl.LazyFrame:
            return base_fn(null_midnights(df, table_name), concept_df, person_df)

        return fn

    def datetime_source_cols(table_name: str) -> list[str]:
        targets = list(table_datetime_cols[table_name])
        if prefix := END_BEFORE_START_TABLES.get(table_name):
            targets += [f"{prefix}_start_datetime", f"{prefix}_end_datetime"]
        return [f"{t}_source" for t in dict.fromkeys(targets)]

    def wrap_with_datetime_cols(base_fn, table_name: str):
        def fn(
            df: pl.LazyFrame, concept_df: pl.LazyFrame, person_df: pl.LazyFrame
        ) -> pl.LazyFrame:
            df = take_datetime_cols(df, table_datetime_cols[table_name])
            # Right before the end-before-start correction, so the end's source tells what it did.
            df = datetime_sources(
                df,
                table_datetime_cols[table_name],
                END_BEFORE_START_TABLES.get(table_name),
            )
            return base_fn(df, concept_df, person_df)

        return fn

    # Per table, the rows whose end preceded their start: (end time before the start, end date before it).
    end_before_start_counts: dict[str, tuple[int, int]] = {}

    def wrap_with_correct_end_before_start(base_fn, table_name: str):
        prefix = END_BEFORE_START_TABLES[table_name]

        def fn(
            df: pl.LazyFrame, concept_df: pl.LazyFrame, person_df: pl.LazyFrame
        ) -> pl.LazyFrame:
            if limit > 0:
                # Only the sampled persons' rows are converted (`join_concept` keeps them): count and correct
                # those, not the whole table.
                df = df.with_columns(pl.col(SUBJECT_ID).cast(pl.Int64)).join(
                    person_df.select(SUBJECT_ID), on=SUBJECT_ID, how="semi"
                )
            n_time, n_date = count_end_before_start(df, prefix)
            done_time, done_date = end_before_start_counts.get(table_name, (0, 0))
            end_before_start_counts[table_name] = (
                done_time + n_time,
                done_date + n_date,
            )
            return base_fn(correct_end_before_start(df, prefix), concept_df, person_df)

        return fn

    def log_end_before_start(table_name: str) -> None:
        n_time, n_date = end_before_start_counts.pop(table_name, (0, 0))
        if n_time:
            logger.warning(
                f"{table_name}: {n_time:,} rows end at a time before their start; that end time is treated as "
                f"unknown, so the end falls back to the end of its date (23:59:59)."
            )
        if n_date:
            logger.warning(
                f"{table_name}: {n_date:,} rows end on a date before their start date; their end is placed at "
                f"their start."
            )

    # Per table and listed milestone, the rows whose milestone preceded their start.
    milestones_before_start_counts: dict[str, dict[str, int]] = {}

    def wrap_with_null_milestones_before_start(base_fn, table_name: str):
        start, milestones = table_milestones[table_name]
        start_of_day = table_name in VISIT_TABLES

        def fn(
            df: pl.LazyFrame, concept_df: pl.LazyFrame, person_df: pl.LazyFrame
        ) -> pl.LazyFrame:
            counts = milestones_before_start_counts.setdefault(table_name, {})
            for c, n in count_milestones_before_start(
                df, start, milestones, start_of_day
            ).items():
                counts[c] = counts.get(c, 0) + n
            return base_fn(
                null_milestones_before_start(df, start, milestones, start_of_day),
                concept_df,
                person_df,
            )

        return fn

    # Per table (or lookup) and column, the placeholders nulled (`placeholder_values`, `placeholder_ids`).
    placeholder_counts: dict[str, dict[str, int]] = {}

    def count_placeholder_values(
        table_name: str,
        df: pl.LazyFrame,
        columns: Iterable[str],
        id_column: str | None = None,
    ) -> None:
        counts = placeholder_counts.setdefault(table_name, {})
        for c, n in count_placeholders(
            df, columns, placeholder_values, id_column, placeholder_ids
        ).items():
            counts[c] = counts.get(c, 0) + n

    def log_placeholders(table_name: str, id_column: str | None = None) -> None:
        for c, n in placeholder_counts.pop(table_name, {}).items():
            if c == id_column:
                logger.info(
                    f"{table_name}: {n:,} rows have a placeholder {c} (placeholder_ids) and are left out."
                )
            else:
                logger.info(
                    f"{table_name}: {n:,} values of {c} are placeholders (placeholder_values), nulled."
                )

    def log_milestones_before_start(table_name: str) -> None:
        for c, n in milestones_before_start_counts.pop(table_name, {}).items():
            if n:
                logger.warning(
                    f"{table_name}: {n:,} rows have a {c} before their start; it is treated as unknown (nulled), so "
                    "it gives no event."
                )
            else:
                logger.info(f"{table_name}: no row has a {c} before its start.")

    def wrap_with_datetime_resolver(
        base_fn,
        resolver_cfg: DictConfig,
    ):
        """Wraps a join_concept function with build_preferred_event_datetime.

        The resolver expression is applied *after* join_concept so the full
        table schema (including any concept-joined columns) is available.
        """
        resolver_kwargs = OmegaConf.to_container(resolver_cfg, resolve=True)

        def fn(
            df: pl.LazyFrame, concept_df: pl.LazyFrame, person_df: pl.LazyFrame
        ) -> pl.LazyFrame:
            df = base_fn(df, concept_df, person_df)
            time_expr = build_preferred_event_datetime(
                df.collect_schema(), **resolver_kwargs
            )
            return df.with_columns(time_expr)

        return fn

    pl.Config.set_streaming_chunk_size(50_000)  # default is ~200k–1M; tune downward
    site_tables = (
        set(OmegaConf.load(Path(site_config).expanduser())) if site_config else set()
    )
    for table_name, preprocessor_cfg in preprocessors.items():
        # Checked against the columns as read: parquet shards are read with every CDM column.
        in_fp = get_table_path(OMOP_input_dir, table_name)
        if in_fp and (as_read := scan_table(in_fp, None)) is not None:
            check_configured_columns(
                table_name,
                preprocessor_cfg,
                set(as_read.collect_schema().names()),
                omop_version,
                Path(site_config).name
                if table_name in site_tables
                else pre_meds_config_path(omop_version).name,
            )
        # Always register the preprocessor function so it's available later
        add_preprocessor(table_name, preprocessor_cfg)

        # Determine output file path and whether we should skip or remove it
        output_file = (
            MEDS_input_dir / f"{table_name}.parquet"
            if (MEDS_input_dir / f"{table_name}.parquet").is_file()
            else MEDS_input_dir / table_name
        )

        if output_file.exists():
            if not cfg.do_overwrite:
                logger.info(
                    f"{str(output_file.resolve())} already exists and do_overwrite=False, so skipping {table_name}."
                )
                continue
            else:
                logger.info(
                    f"{str(output_file.resolve())} already exists but do_overwrite=True, so removing and re-processing {table_name}."
                )
                if output_file.is_file():
                    output_file.unlink()
                elif output_file.is_dir():
                    shutil.rmtree(output_file)

        # Compose two functions
        def composed_fn(
            df: pl.LazyFrame, concept_df: pl.LazyFrame, person_df: pl.LazyFrame
        ) -> pl.LazyFrame:
            df = base_fn(df, concept_df, person_df)
            return nlp_fn(df, person_df)

        # If NLP features are configured, wrap the function
        if nlp_config and nlp_config.get("enabled", False):
            base_fn = functions[table_name]
            nlp_fn = extract_nlp_features(
                table_name=table_name,
                text_column=nlp_config["text_column"],
                features=nlp_config.get("features"),
                prefix=nlp_config.get("prefix", ""),
                output_data_cols=nlp_config.get("output_data_cols", []),
            )
            functions[table_name] = composed_fn

    def parent_notes() -> pl.LazyFrame | None:
        """The pre-MEDS note table, written before note_nlp (which follows note in every CDM), if there is one."""
        if (fp := MEDS_input_dir / "note.parquet").is_file():
            return pl.scan_parquet(fp)
        if (MEDS_input_dir / "note").is_dir():
            return pl.scan_parquet(MEDS_input_dir / "note" / "*.parquet")
        return None

    def with_parent_note(fn):
        def wrapped(
            df: pl.LazyFrame, concept_df: pl.LazyFrame, person_df: pl.LazyFrame
        ) -> pl.LazyFrame:
            return fn(
                note_nlp_with_parent_note(df, parent_notes()), concept_df, person_df
            )

        return wrapped

    if "note_nlp" in functions:
        # Before the table block applies: note_nlp gets its person_id, visit and time from its note.
        functions["note_nlp"] = with_parent_note(functions["note_nlp"])

    # Every input column is read: the `output_data_cols` of each table block decide which reach the pre-MEDS
    # output. Extension columns are read on purpose: the notes' last-edit times (`xtn_note_last_edit_*`), which
    # keep notes from leaking into earlier predictions, and the columns of spec joins and site configs.
    chunked_tables = list(cfg["pre_meds_chunked_tables"])
    data_loader = ShardedTableDataLoader(
        schema_loader=schema_loader,
        chunked_tables=chunked_tables,
        batching_row_threshold=int(cfg["pre_meds_batching_row_threshold"]),
        batch_mode=str(cfg["pre_meds_batch_mode"]),
        batch_size_shards=int(cfg["pre_meds_batch_size_shards"]),
        batch_input_rows=int(cfg["pre_meds_batch_input_rows"]),
    )

    if reference_source_values is not None:
        # Every table's list, also of the tables this input lacks, so that this build records the reference's.
        for table in reference_source_values["table"].unique().sort():
            write_reference_source_values(
                reference_source_values, source_values_fp(table), table
            )

    # Decisions of an earlier `auto` run describe that run's tables only.
    (MEDS_input_dir / DECISIONS_FILE).unlink(missing_ok=True)
    if midnight_is_unknown_time == "auto" and reference is not None:
        # The reference's decisions, verbatim: profiling this input would judge a subset's few rows on their own.
        from .reference import describe_reference_rules, rules_from_decisions

        midnight_rules = rules_from_decisions(reference.midnight_decisions)
        write_decisions(MEDS_input_dir, reference.midnight_decisions)
        logger.info(
            "midnight_is_unknown_time=auto, with the reference's decisions (a type concept it did not judge takes "
            "its column's decision; a column it did not judge keeps its midnights):"
        )
        for line in describe_reference_rules(midnight_rules):
            logger.info(f"  {line}")
    elif midnight_is_unknown_time == "auto":
        midnight_rules = decide_unknown_midnights(
            OMOP_input_dir,
            MEDS_input_dir,
            [
                fp
                for fp in all_fps
                if table_name_from_path(fp) in {*functions, "death"} - off_tables
            ],
            data_loader,
        )

    concept_df, patient_df = set_up_metadata(
        MEDS_input_dir=MEDS_input_dir,
        do_overwrite=cfg.do_overwrite,
        OMOP_input_dir=OMOP_input_dir,
        limit=limit,
        limit_seed=limit_seed,
        schema_loader=schema_loader,
        join_on_visit=cfg.join_on_visit,
        null_midnights=lambda df: null_midnights(df, "death"),
        prefer_source=cfg.prefer_source,
    )
    if lookup_vocabularies:
        relationship = None
        if get_table_path(OMOP_input_dir, "concept_relationship") is None:
            logger.info(
                "No concept_relationship table: source values looked up in source_value_vocabularies keep their "
                "own concept, without 'Maps to' to a standard one."
            )
        elif not cfg.prefer_source:
            relationship = pl.scan_parquet(
                MEDS_input_dir / "concept_relationship.parquet"
            )
        write_source_value_lookups(
            lookup_vocabularies,
            concept_df,
            relationship,
            bool(cfg.prefer_source),
            source_value_lookup_fp,
        )

    def without_placeholders(table: str, df: pl.LazyFrame) -> pl.LazyFrame:
        """A provider or care_site table (a lookup, or as written for the spec) without the rows whose ID is one
        of `placeholder_ids` (a site's dummy row), and with its text values that are `placeholder_values` nulled:
        events joined to it get no value. Counted and logged. As is when neither is set."""
        if not (placeholder_values or placeholder_ids):
            return df
        id_column = f"{table}_id"
        # Its text columns, not IDs, which a CSV input has as strings too.
        text = [
            c
            for c, t in df.collect_schema().items()
            if t == pl.String and not c.endswith("_id")
        ]
        count_placeholder_values(table, df, text, id_column)
        log_placeholders(table, id_column)
        if placeholder_ids:
            df = df.filter(~is_placeholder_id(id_column, placeholder_ids))
        return null_placeholders(df, text, placeholder_values)

    # Cache care_site lookup once per run; False means unavailable and skip subsequent attempts.
    care_site_lookup: pl.LazyFrame | bool | None = None

    # Tables whose events carry the care site's name as `text_value`, and the provider's specialty.
    care_site_tables = VISIT_TABLES

    def maybe_join_care_site(table_df: pl.LazyFrame) -> pl.LazyFrame:
        """
        Joins care_site_name from care_site table to a visit or visit_detail table if care_site_id is present and care_site table is available. Caches the care_site lookup for efficiency.
        """
        nonlocal care_site_lookup

        if care_site_lookup is False:
            return table_df.with_columns(care_site_name=pl.col("care_site_id"))

        if care_site_lookup is None:
            care_site_in_fp = get_table_path(OMOP_input_dir, "care_site")
            if not care_site_in_fp:
                logger.warning(
                    "No care_site table found in the input directory. Skipping join with care_site."
                )
                care_site_lookup = False
                return table_df.with_columns(care_site_name=pl.col("care_site_id"))

            loaded = data_loader.load_table(care_site_in_fp)
            if loaded is None:
                logger.warning(
                    "Could not read care_site table from input directory. Skipping join with care_site."
                )
                care_site_lookup = False
                return table_df.with_columns(care_site_name=pl.col("care_site_id"))

            care_site_lookup = without_placeholders(
                "care_site", loaded.select(["care_site_id", "care_site_name"])
            )

        return table_df.join(care_site_lookup, on="care_site_id", how="left")

    # The provider specialty lookup, built once; False when the provider table is unavailable.
    specialty_lookup: pl.LazyFrame | bool | None = None

    def maybe_join_specialty(
        table_df: pl.LazyFrame, columns: Mapping[str, str], on: bool
    ) -> pl.LazyFrame:
        """Adds the specialty of the table's `provider_id` (`provider_specialty_lookup`), its `SPECIALTY_COLUMNS`
        renamed by `columns`; they are null when `on` is false, or without a provider table or `provider_id`."""
        nonlocal specialty_lookup
        if on and specialty_lookup is None:
            provider_fp = get_table_path(OMOP_input_dir, "provider")
            provider_df = data_loader.load_table(provider_fp) if provider_fp else None
            if provider_df is None:
                logger.warning(
                    "No provider table found in the input directory: no event gets a provider specialty."
                )
                specialty_lookup = False
            else:
                # One row per provider, joined to every batch of the large event tables: read it once.
                if placeholder_values or placeholder_ids:
                    count_placeholder_values(
                        "provider",
                        provider_df,
                        ["specialty_source_value"],
                        "provider_id",
                    )
                    log_placeholders("provider", "provider_id")
                specialty_lookup = (
                    provider_specialty_lookup(
                        provider_df, concept_df, placeholder_values, placeholder_ids
                    )
                    .collect()
                    .lazy()
                )
        if (
            not on
            or specialty_lookup is False
            or "provider_id" not in table_df.collect_schema()
        ):
            return table_df.with_columns(
                pl.lit(None, SPECIALTY_COLUMNS[c]).alias(new)
                for c, new in columns.items()
            )
        return table_df.with_columns(pl.col("provider_id").cast(pl.Int64)).join(
            specialty_lookup.select(
                "provider_id", *(pl.col(c).alias(new) for c, new in columns.items())
            ),
            on="provider_id",
            how="left",
        )

    # Rows known only at their visit's end (billing and claim records, discharge diagnoses) are moved there with
    # `billing_leak_guard`; on by default. The visits' ends are read once, lazily, when first needed.
    leak_guard_rules = (
        OmegaConf.to_container(common.get("known_at_visit_end") or {})
        if cfg["billing_leak_guard"]
        else {}
    )
    if not leak_guard_rules:
        logger.warning(
            "billing_leak_guard is off: billing and claim records and discharge diagnoses keep their times, often "
            "the visit's start, though they are coded at or after discharge; omop-meds-precheck counts the rows "
            "the guard would move."
        )
    visit_end_lookup: pl.LazyFrame | bool | None = None
    # Such rows of a visit without an end (an admission still ongoing at export) cannot be moved to it: kept at
    # their time by default (`keep`), placed at the time their table was queried from the source database
    # (`query_time`), or left out (`drop`); see `open_visit_known_at_end`. With `open_visit_stale_days`, a visit
    # without an end that started long before the query time is a data error: its end is its last event.
    open_visit_mode = str(cfg.get("open_visit_known_at_end", "keep")).lower()
    if open_visit_mode not in OPEN_VISIT_MODES:
        raise ValueError(
            f"open_visit_known_at_end must be one of {OPEN_VISIT_MODES}, not {open_visit_mode!r}."
        )
    stale_days = cfg.get("open_visit_stale_days")
    stale_days = None if stale_days in (None, "") else int(stale_days)
    if stale_days is not None and stale_days < 0:
        raise ValueError(
            f"open_visit_stale_days must be a number of days >= 0 or null, not {stale_days}."
        )
    handles_open_visits = open_visit_mode != "keep" or stale_days is not None
    if handles_open_visits and not leak_guard_rules:
        logger.warning(
            f"open_visit_known_at_end={open_visit_mode} and open_visit_stale_days={stale_days} apply only with "
            "billing_leak_guard on: no row of a visit without an end is moved or left out."
        )
        handles_open_visits = False
    query_times: QueryTimes | None = None
    if handles_open_visits and (
        open_visit_mode == "query_time" or stale_days is not None
    ):
        query_times = resolve_query_times(
            cfg.get("query_time"),
            dict.fromkeys(
                [Path(cfg.raw_input_dir), find_omop_root(Path(cfg.raw_input_dir))]
            ),
            cfg.get("dataset_version"),
        )
        if query_times is None:
            needs = (
                "open_visit_known_at_end=query_time"
                if open_visit_mode == "query_time"
                else "open_visit_stale_days"
            )
            raise ValueError(
                f"{needs} needs the time the input was queried from its source database: set the omop_pre_meds "
                f"option query_time (an ISO datetime in the data's local time, or now), export with a {MANIFEST_FILE} "
                "(tables.<table>.queried_until), or name the build by its export date (dataset_version=YYYY-MM-DD)."
            )
    # Visits without an end whose rows `open_visit_known_at_end` places (not stale), and the substitute ends of
    # the stale ones (`visit_occurrence_id`, `_visit_end`): read once, with the visits' ends.
    open_visit_ids: pl.Series | None = None
    stale_visit_ends: pl.DataFrame | None = None
    open_visits_fp = MEDS_input_dir / OPEN_VISITS_FILE
    # A partial run's earlier tables are not converted again: their counts stay.
    open_visit_record: dict[str, Any] = (
        json.loads(open_visits_fp.read_text())
        if handles_open_visits and open_visits_fp.is_file()
        else {}
    )
    open_visit_rows: dict[str, dict[str, int]] = open_visit_record.setdefault(
        "rows", {}
    )
    if not handles_open_visits:
        open_visits_fp.unlink(missing_ok=True)

    def stale_last_events(stale: pl.DataFrame, end_dtype: pl.DataType) -> pl.DataFrame:
        """The substitute end of each stale visit without an end: the latest of its start and its last event in
        the converted tables with a visit (`last_event_times`), at most the visit table's query time. One
        streaming pass over those tables' visit and date columns, only when some visit is stale."""
        ids = stale.get_column(ADMISSION_ID)
        parts = [
            stale.select(ADMISSION_ID, pl.col("_visit_start").alias("_last_event"))
        ]
        for fp in all_fps:
            table = table_name_from_path(fp)
            if (
                table not in functions
                or table in off_tables
                or table == "visit_occurrence"
            ):
                continue
            for batch in data_loader.iter_table_batches(table, fp):
                last = last_event_times(
                    take_datetime_cols(
                        null_midnights(batch, table), table_datetime_cols.get(table, {})
                    ),
                    ids,
                )
                if last is None:
                    break
                parts.append(last.collect(engine="streaming"))
        cap, _ = query_times.for_table("visit_occurrence")
        return (
            pl.concat(parts)
            .group_by(ADMISSION_ID)
            .agg(pl.col("_last_event").max())
            .drop_nulls("_last_event")
            .select(
                ADMISSION_ID,
                pl.min_horizontal("_last_event", pl.lit(cap))
                .cast(end_dtype)
                .alias("_visit_end"),
            )
        )

    def read_open_visits(
        corrected_visits: pl.LazyFrame, end_dtype: pl.DataType
    ) -> None:
        """Split the visits without an end into the stale ones (`stale_visit_ends`) and the rest
        (`open_visit_ids`)."""
        nonlocal open_visit_ids, stale_visit_ends
        # One small frame of the visits without an end, read once.
        open_df = open_visits(corrected_visits).collect(engine="streaming")
        n_stale = 0
        if stale_days is not None:
            cutoff = query_times.for_table("visit_occurrence")[0] - timedelta(
                days=stale_days
            )
            open_visit_record.setdefault("query_times", {}).update(
                query_times.record(["visit_occurrence"])
            )
            is_stale = (pl.col("_visit_start") < cutoff).fill_null(False)
            stale = open_df.filter(is_stale)
            open_df = open_df.filter(~is_stale)
            n_stale = stale.height
            if n_stale:
                stale_visit_ends = stale_last_events(stale, end_dtype)
            logger.info(
                f"open_visit_stale_days={stale_days}: {n_stale:,} visits without an end started before {cutoff} "
                "and are taken as missing their end: the rows known only at their end are moved to the visit's "
                "last event."
            )
        open_visit_ids = open_df.get_column(ADMISSION_ID)
        open_visit_record["visits"] = {
            "without_end": open_df.height + n_stale,
            "stale": n_stale,
        }
        if open_visit_mode != "keep":
            where = (
                "placed at the time their table was queried"
                if open_visit_mode == "query_time"
                else "left out"
            )
            logger.info(
                f"open_visit_known_at_end={open_visit_mode}: {open_df.height:,} visits have no end; the rows known "
                f"only at their end are {where}."
            )

    def maybe_move_to_visit_end(
        table: str, table_df: pl.LazyFrame
    ) -> tuple[pl.LazyFrame, pl.LazyFrame | None]:
        """`move_to_visit_end` with the visits' ends, if `billing_leak_guard` is on and there is a visit table, and
        the copy keys of the rows it can move, taken before it moves them (`billing_copy_keys`; None if the guard
        moves nothing in the table): a row without a visit with one of these keys is dropped once the table is
        written (`drop_billing_copies_from_files`). The rows it would move but whose visit has no end
        (`open_visit_placement`) go to their visit's last event if it is stale (`open_visit_stale_days`), else to
        their table's query time (`open_visit_known_at_end=query_time`), are left out (`drop`) or keep their time
        (`keep`), counted in `open_visit_rows`."""
        nonlocal visit_end_lookup
        if not leak_guard_rules or visit_end_lookup is False:
            return table_df, None
        if visit_end_lookup is None:
            visit_fp = get_table_path(OMOP_input_dir, "visit_occurrence")
            visit_df = data_loader.load_table(visit_fp) if visit_fp else None
            if visit_df is None:
                logger.warning(
                    "billing_leak_guard: no visit_occurrence table, so no row is moved to its visit's end."
                )
                visit_end_lookup = False
                return table_df, None
            # The visits' ends as their end events have them: unknown midnights nulled, the site's
            # `start_datetime_cols` and `end_datetime_cols` taken, and an end before the start corrected, as for the
            # visit_occurrence rows themselves.
            corrected_visits = correct_end_before_start(
                take_datetime_cols(
                    null_midnights(visit_df, "visit_occurrence"),
                    table_datetime_cols.get("visit_occurrence", {}),
                ),
                END_BEFORE_START_TABLES["visit_occurrence"],
            )
            visit_end_lookup = visit_ends(corrected_visits)
            if handles_open_visits:
                read_open_visits(
                    corrected_visits, visit_end_lookup.collect_schema()["_visit_end"]
                )
        copy_keys = billing_copy_keys(table_df, leak_guard_rules)
        ends = visit_end_lookup
        has_open = open_visit_ids is not None and len(open_visit_ids) > 0
        placement = (
            open_visit_placement(
                table_df.collect_schema(),
                open_visit_ids if open_visit_mode != "keep" else None,
                None
                if stale_visit_ends is None
                else stale_visit_ends.get_column(ADMISSION_ID),
                leak_guard_rules,
            )
            if (has_open and open_visit_mode != "keep") or stale_visit_ends is not None
            else None
        )
        if placement is not None:
            # One more streaming pass, only when some visit has no end.
            n_open, n_stale = (
                table_df.select(
                    (placement == "open").sum().alias("open"),
                    (placement == "stale_last_event").sum().alias("stale"),
                )
                .collect(engine="streaming")
                .row(0)
            )
            counts = open_visit_rows.setdefault(table, {})
            if n_stale:
                counts["stale_last_event"] = counts.get("stale_last_event", 0) + int(
                    n_stale
                )
                ends = pl.concat(
                    [ends, stale_visit_ends.lazy()], how="vertical_relaxed"
                )
            if n_open:
                counts[open_visit_mode] = counts.get(open_visit_mode, 0) + int(n_open)
                if open_visit_mode == "drop":
                    table_df = table_df.filter((placement != "open").fill_null(True))
                else:
                    qt, _ = query_times.for_table(table)
                    ends = pl.concat(
                        [
                            ends,
                            pl.LazyFrame({ADMISSION_ID: open_visit_ids}).with_columns(
                                pl.lit(qt)
                                .cast(ends.collect_schema()["_visit_end"])
                                .alias("_visit_end")
                            ),
                        ],
                        how="vertical_relaxed",
                    )
                    open_visit_record.setdefault("query_times", {}).update(
                        query_times.record([table])
                    )
            if not counts:
                open_visit_rows.pop(table)
        return (
            move_to_visit_end(table_df, ends, leak_guard_rules),
            copy_keys,
        )

    def log_open_visit_rows(table: str) -> None:
        if not handles_open_visits:
            return
        for where, n in open_visit_rows.get(table, {}).items():
            what = {
                "query_time": "placed at the time the table was queried",
                "drop": "left out",
                "stale_last_event": "moved to the last event of their stale visit",
            }[where]
            logger.info(
                f"{table}: {n:,} rows known only at their visit's end whose visit has no end {what}."
            )
        open_visits_fp.write_text(json.dumps(open_visit_record))

    def join_event_context(
        table: str, table_df: pl.LazyFrame
    ) -> tuple[pl.LazyFrame, pl.LazyFrame | None]:
        """Context the spec reads beyond the table's own columns. Every table gets `record_type`. A visit or
        visit_detail table gets its care site's name and its provider's specialty (`visit_specialty`), the other
        `PROVIDER_TABLES` the specialty of the event's own provider (`provider_specialty`). With
        `billing_leak_guard`, the rows of the other tables known only at their visit's end are moved there, and the
        copy keys of those with a visit are returned too (else None; see `maybe_move_to_visit_end`). A device
        exposure's quantity goes to its start or its end (`split_value_at_end`). A CDM 5.3 procedure has a null end.
        `person` gets each person's birth time and gender as the persons kept have them (`get_patient_link`), for
        the spec's MEDS_BIRTH and GENDER events."""
        copy_keys = None
        table_df = add_record_type(table_df, concept_df if record_type else None)
        if table == "person":
            # One row per person: a person with several death rows repeats in the persons kept.
            table_df = table_df.join(
                patient_df.select(SUBJECT_ID, "date_of_birth", "gender").unique(
                    SUBJECT_ID
                ),
                on=SUBJECT_ID,
                how="left",
            )
        if table in care_site_tables:
            table_df = maybe_join_specialty(
                maybe_join_care_site(table_df),
                {c: c for c in SPECIALTY_COLUMNS},
                cfg["visit_specialty"],
            )
        else:
            if table in PROVIDER_TABLES:
                table_df = maybe_join_specialty(
                    table_df,
                    {"visit_specialty": "provider_specialty"},
                    cfg["provider_specialty"],
                )
            table_df, copy_keys = maybe_move_to_visit_end(table, table_df)
        if table in VALUE_AT_END_TABLES:
            # After the leak guard, which can move the start and end.
            table_df = split_value_at_end(table_df, *VALUE_AT_END_TABLES[table])
        schema = table_df.collect_schema()
        if "visit_detail_id" in schema:
            table_df = table_df.with_columns(pl.col("visit_detail_id").cast(pl.Int64))
        if table == "procedure_occurrence":
            table_df = table_df.with_columns(
                pl.lit(None, dtype).alias(c)
                for c, dtype in PROCEDURE_END_COLUMNS.items()
                if c not in schema
            )
        return table_df, copy_keys

    def drop_visitless_copies(
        table: str, parts: list[Path], linked_keys: list[Path], work_dir: Path
    ) -> list[Path]:
        """With `billing_leak_guard`, drops from the written `parts` of `table` each row known only at its visit's
        end that has no visit and copies such a row with a visit (same person, time of its first event and code;
        `drop_billing_copies_from_files`): its original is moved to the visit's end, and the copy would stay before
        it. FEMR up to June 2024, behind EHRSHOT and INSPECT, drops these copies too. Returns the parts left with
        rows; the others are deleted."""
        if not linked_keys:
            return parts
        dropped = drop_billing_copies_from_files(
            parts, linked_keys, leak_guard_rules, work_dir, row_group_size=128_000
        )
        if dropped:
            logger.info(
                f"billing_leak_guard: dropped {dropped:,} rows of {table} without a visit that copy a row with a "
                "visit (same person, time and code), which is moved to its visit's end."
            )
        kept = []
        for fp in parts:
            if pq.ParquetFile(fp).metadata.num_rows:
                kept.append(fp)
            else:
                fp.unlink()
        return kept

    def write_dropping_visitless_copies(
        table: str, df: pl.LazyFrame, copy_keys: pl.LazyFrame, out_fp: Path
    ) -> int:
        """`sink_parquet_atomic(df, out_fp, skip_empty=True)`, without the rows `drop_visitless_copies` drops: the
        table and its copy keys are written in one pass, the copies dropped before `out_fp` is published."""
        work_dir = out_fp.parent / f".{table}_billing_copies"
        shutil.rmtree(work_dir, ignore_errors=True)
        work_dir.mkdir(parents=True)
        # Staged under the output's name, outside the Parquet globs until it is complete and published.
        staged, keys_fp = work_dir / out_fp.name, work_dir / "keys.parquet"
        pl.collect_all(
            [
                df.sink_parquet(staged, row_group_size=128_000, lazy=True),
                copy_keys.sink_parquet(keys_fp, lazy=True),
            ]
        )
        rows = 0
        if pq.ParquetFile(staged).metadata.num_rows:
            for fp in drop_visitless_copies(table, [staged], [keys_fp], work_dir):
                rows = pq.ParquetFile(fp).metadata.num_rows
                fp.replace(out_fp)
        shutil.rmtree(work_dir, ignore_errors=True)
        return rows

    def write_through(table: str, columns: list[str], keys: list[list[str]]) -> None:
        """Write a table the spec reads but no preprocessor produces, typically a join target (provider,
        care_site), as read: projected to `columns` (all if empty). Without input rows, a CDM table is written
        empty; `keys` (the spec's join keys on it) are checked for repeats."""
        fp = get_table_path(OMOP_input_dir, table)
        df = data_loader.load_table(fp) if fp else None
        if df is None:
            if table not in schema_loader.get_table_names():
                raise ValueError(
                    f"The MESSY spec reads the table {table}, which pre-MEDS does not produce and the input "
                    f"in {OMOP_input_dir} lacks."
                )
            cdm = schema_loader.get_polars_schema(table)
            df = pl.LazyFrame(schema={c: cdm.get(c, pl.String) for c in columns or cdm})
            logger.warning(f"The input has no {table} table: writing it without rows.")
        # Joined on the event tables' IDs, which are Int64.
        ids = {c for k in keys for c in k if c.endswith("_id")}
        df = df.select(columns or cs.all()).with_columns(
            pl.col(c).cast(pl.Int64) for c in ids
        )
        if table in ("provider", "care_site"):
            df = without_placeholders(table, df)
        out_fp = MEDS_input_dir / f"{table}.parquet"
        sink_parquet_atomic(df, out_fp)
        logger.info(f"Wrote {table} as read, for the spec: columns {columns or 'all'}.")
        for key in keys:
            repeats = pl.scan_parquet(out_fp).select(
                pl.len() - pl.struct(key).n_unique()
            )
            if n := repeats.collect().item():
                logger.warning(
                    f"The join key {key} of {table} is not unique ({n:,} repeated rows): an event joined on a "
                    f"repeated key is extracted once per distinct joined value."
                )

    # Main loop that processes all tables with defined preprocessors, skipping those without and logging appropriately.
    # Uses batched loading and processing for large tables to avoid memory issues.

    # Special tables are processed separately beforehand
    special_tables = ["person", "death", "concept"]
    for in_fp in all_fps:
        tbl_prefix = table_name_from_path(in_fp)
        out_fp = MEDS_input_dir / f"{tbl_prefix}.parquet"
        # A table written in several batches becomes a directory of parts named after the table: the
        # sub-sharded `<table>/*.parquet` layout MEDS-Extract reads (it does not read `<table>.parquet/`).
        out_dir = MEDS_input_dir / tbl_prefix

        if tbl_prefix in off_tables:
            logger.info(
                f"Not converting {tbl_prefix}, which is off by default: turn it on with the omop_pre_meds "
                f"option {tbl_prefix}=true."
            )
            continue
        if tbl_prefix not in functions:
            if tbl_prefix in special_tables:
                logger.info(
                    f"Skipping {tbl_prefix} as it has already been processed separately."
                )
            elif tbl_prefix in cfg["tables_to_ignore"]:
                logger.warning(
                    f"{tbl_prefix} will not be processed; this is seen as expected."
                )
            else:
                logger.warning(
                    f"No function needed for {tbl_prefix}. "
                    f"this could be unexpected if {tbl_prefix} is in your OMOP source file and configuration."
                )
            continue

        if out_fp.exists() or out_dir.exists():
            logger.info(f"Done with {tbl_prefix}. Continuing")
            continue

        out_fp.parent.mkdir(parents=True, exist_ok=True)

        logger.info(f"Starting processing of {tbl_prefix}...")
        st = datetime.now()
        source_value_cols = list(
            preprocessors[tbl_prefix].get("source_value_cols") or []
        )
        if (
            source_value_fallback
            and source_value_cols
            and (values_fp := source_values_fp(tbl_prefix)) is not None
            # With a reference, its lists are written above.
            and reference_source_values is None
        ):
            write_frequent_source_values(
                data_loader.iter_table_batches(tbl_prefix, in_fp),
                list(preprocessors[tbl_prefix].get("reference_cols") or []),
                source_value_cols,
                source_value_min_count,
                values_fp,
                tbl_prefix,
                lookup_fp(tbl_prefix),
            )
        fn = functions[tbl_prefix]
        use_batched_loading = data_loader.should_batch(tbl_prefix, in_fp)
        if use_batched_loading:
            # Batched loading since Polars has trouble with ±2B rows in lazy mode, even with streaming.
            # This is a common issue for e.g., measurement and observation tables in large datasets.

            estimated_rows = data_loader.estimate_rows(in_fp)
            logger.info(
                f"Using batched loading for {tbl_prefix} (estimated rows={estimated_rows})"
            )

            temp_out_dir = out_fp.parent / f".{tbl_prefix}_parts"
            if temp_out_dir.exists():
                shutil.rmtree(temp_out_dir, ignore_errors=True)
            temp_out_dir.mkdir(parents=True, exist_ok=True)

            written_parts: list[Path] = []
            # The copy keys of each batch (`drop_visitless_copies`), outside the parts' directory.
            keys_dir = out_fp.parent / f".{tbl_prefix}_billing_copies"
            shutil.rmtree(keys_dir, ignore_errors=True)
            linked_keys: list[Path] = []
            batch_iter = data_loader.iter_table_batches(tbl_prefix, in_fp)
            estimated_batches = data_loader.estimate_batches(in_fp)

            for batch_idx, df in enumerate(
                tqdm(
                    batch_iter,
                    desc=f"{tbl_prefix} batches",
                    unit="batch",
                    mininterval=5.0,
                    leave=False,
                    total=estimated_batches,
                ),
                start=1,
            ):
                processed_df, copy_keys = join_event_context(
                    tbl_prefix, fn(df, concept_df, patient_df)
                )

                processed_df = processed_df.with_columns(table_name=pl.lit(tbl_prefix))
                part_fp = temp_out_dir / f"part_{batch_idx:05d}.parquet"
                sinks = [
                    processed_df.sink_parquet(
                        part_fp, row_group_size=128_000, lazy=True
                    )
                ]
                if copy_keys is not None:
                    # In the same pass as the part: the keys are taken before the leak guard moves the rows.
                    keys_dir.mkdir(parents=True, exist_ok=True)
                    linked_keys.append(keys_dir / f"part_{batch_idx:05d}.parquet")
                    sinks.append(copy_keys.sink_parquet(linked_keys[-1], lazy=True))
                pl.collect_all(sinks)
                # A zero-row parquet file still has a footer, so check rows, not bytes: an all-empty table is
                # then skipped like in the non-batched path below instead of being written as empty parts.
                if part_fp.exists() and pq.ParquetFile(part_fp).metadata.num_rows > 0:
                    written_parts.append(part_fp)
                elif part_fp.exists():
                    part_fp.unlink()

            # Before the parts are published: a copy and its original may be in different batches.
            written_parts = drop_visitless_copies(
                tbl_prefix, written_parts, linked_keys, keys_dir
            )
            shutil.rmtree(keys_dir, ignore_errors=True)

            if not written_parts:
                logger.warning(
                    f"Skipping {tbl_prefix} as all processed batches were empty after preprocessing."
                )
                shutil.rmtree(temp_out_dir, ignore_errors=True)
                continue

            if len(written_parts) == 1:
                written_parts[0].replace(out_fp)
                shutil.rmtree(temp_out_dir, ignore_errors=True)
                logger.info(
                    f"Processed and wrote to {str(out_fp.resolve())} in {datetime.now() - st}"
                )
            else:
                temp_out_dir.replace(out_dir)
                logger.info(
                    f"Processed and wrote {len(written_parts)} parts to {str(out_dir.resolve())} in {datetime.now() - st}"
                )
        else:
            # Singular execution for smaller tables that Polars can handle
            df = data_loader.load_table(in_fp)
            if df is None:
                logger.warning(
                    f"Skipping {tbl_prefix} because no readable files were found."
                )
                continue

            processed_df, copy_keys = join_event_context(
                tbl_prefix, fn(df, concept_df, patient_df)
            )
            processed_df = processed_df.with_columns(table_name=pl.lit(tbl_prefix))
            if copy_keys is None:
                rows = sink_parquet_atomic(
                    processed_df, out_fp, row_group_size=128_000, skip_empty=True
                )
            else:
                rows = write_dropping_visitless_copies(
                    tbl_prefix, processed_df, copy_keys, out_fp
                )
            if not rows:
                logger.warning(
                    f"Skipping {tbl_prefix} as it is empty after preprocessing (potentially due to filtering subjects)."
                )
                continue

            logger.info(
                f"Processed and wrote {rows:,} rows to "
                f"{str(out_fp.resolve())} in {datetime.now() - st}"
            )
        log_end_before_start(tbl_prefix)
        log_milestones_before_start(tbl_prefix)
        log_placeholders(tbl_prefix)
        log_open_visit_rows(tbl_prefix)

    required = cfg.get("required_tables") or []
    for table in required:
        if (MEDS_input_dir / f"{table}.parquet").exists() or (
            MEDS_input_dir / table
        ).is_dir():
            continue
        fn, table_schema = functions.get(table), schema_loader
        if fn is None and table not in schema_loader.get_table_names():
            # A table of a later CDM version (episode in 5.3), in that version's pre-MEDS layout: the one spec
            # that reads it fits every version.
            later = [
                v for v in SUPPORTED_OMOP_VERSIONS if table in load_pre_meds_tables(v)
            ]
            if later:
                block = load_pre_meds_tables(later[0])[table]
                block.pop("datetime_resolver", None)
                fn = join_concept(
                    table,
                    **block,
                    prefer_source=cfg.prefer_source,
                    source_value_fallback=source_value_fallback,
                    source_values_fp=source_values_fp(table),
                    source_value_lookup_fp=lookup_fp(table),
                )
                table_schema = get_schema_loader(later[0])
        if fn is None:
            columns = list(required[table]) if isinstance(required, Mapping) else []
            keys = (cfg.get("join_keys") or {}).get(table, [])
            write_through(table, columns, [list(k) for k in keys])
            continue
        # The same steps as for a table with rows, on no rows, give the table its full pre-MEDS schema.
        empty = pl.LazyFrame(schema=table_schema.get_polars_schema(table))
        processed_df, _ = join_event_context(table, fn(empty, concept_df, patient_df))
        sink_parquet_atomic(
            processed_df.with_columns(table_name=pl.lit(table)),
            MEDS_input_dir / f"{table}.parquet",
        )
        logger.info(f"Wrote {table} without rows, as the input has none or it is off.")

    if handles_open_visits:
        open_visits_fp.write_text(json.dumps(open_visit_record))
    # The rewrites of tables with large footers are not read after pre-MEDS.
    shutil.rmtree(rewritten_dir, ignore_errors=True)
    logger.info(
        f"Done! All dataframes processed and written to {str(MEDS_input_dir.resolve())}"
    )
    done_fp.write_text(f"completed_at={datetime.now().isoformat()}\n", encoding="utf-8")

    return
