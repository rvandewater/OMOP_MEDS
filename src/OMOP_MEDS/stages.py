"""The OMOP-specific steps of the ETL, as MEDS-Extract extension stages.

The registered spec `OMOP` (`configs/event_configs.yaml`) runs the whole ETL with one command,
`meds-extract-run spec=OMOP output_dir=OUT do_download=false input_dir=OMOP_DIR`:

1. `omop_pre_meds` (a pre-stage) reads the raw OMOP CDM tables in `input_dir` and writes the pre-MEDS tables
   (concepts joined, times resolved) into `OUT/omop_pre_meds`, where MEDS-Extract reads them instead of the
   raw tables;
2. MEDS-Extract's canonical stages extract the MEDS events;
3. `omop_codes_metadata` (a post-stage) writes `metadata/codes.parquet`: every code with its OMOP concept's
   description and "Maps to" parents, from the source database's own vocabulary tables;
4. `sumeds_enrich` (registered by suMEDS) adds vocabulary titles and ancestors, and records the enrichment in
   `metadata/dataset.json`.

Every stage process of a pipeline imports this module, so its top-level imports stay light: the pre-MEDS and
code metadata code is imported when a stage runs.
"""

from __future__ import annotations

import json
import logging
import os
from collections.abc import Iterable
from hashlib import sha256
from pathlib import Path
from typing import Any

from MEDS_transforms.stages import Stage
from omegaconf import DictConfig, OmegaConf

from .disclosure import MIN_CELL

logger = logging.getLogger(__name__)

PRE_MEDS_STAGE = "omop_pre_meds"
CODES_METADATA_STAGE = "omop_codes_metadata"
#: The extension columns that exist only for an `omop_pre_meds` option: with the option off they hold no value, and
#: `omop_codes_metadata` leaves them out of the data (`OMOP_MEDS.data_shards.finish_data_shards`).
OPTION_COLUMNS: dict[str, tuple[str, ...]] = {
    "record_type": ("record_type",),
    "visit_specialty": ("visit_specialty",),
    "provider_specialty": ("provider_specialty",),
    "episode": ("episode_object",),
}
#: Written by `omop_pre_meds` into its output dir: the OMOP_MEDS version and the options that built the pre-MEDS
#: tables, which `omop_codes_metadata` records in `metadata/dataset.json`.
SETTINGS_FILE = "omop_meds_settings.json"
#: The vocabulary tables the ETL reads: without `concept_relationship`, codes have no "Maps to" parents.
VOCABULARY_TABLES = ("concept", "concept_relationship")
#: The `cdm_source` fields recorded in `metadata/dataset.json`: names, versions and dates of the source and its
#: CDM. `source_release_date` is the source's data cut-off, which tells censoring from the absence of an outcome.
#: The free text (`source_description`) and references (`source_documentation_reference`, `cdm_etl_reference`,
#: often site-internal URLs) are left out.
CDM_SOURCE_FIELDS = (
    "cdm_source_name",
    "cdm_source_abbreviation",
    "cdm_holder",
    "source_release_date",
    "cdm_release_date",
    "cdm_version",
    "cdm_release_identifier",
    "vocabulary_version",
)
#: The `metadata` table columns recorded in `metadata/dataset.json` (as `cdm_metadata`), of at most
#: `CDM_METADATA_MAX_ROWS` rows, each value cut to `CDM_METADATA_MAX_CHARS` characters: the table is a site's free
#: name/value notes about the dataset (e.g. date shifting), of unbounded size. Concept IDs are left out.
CDM_METADATA_FIELDS = ("name", "value_as_string", "value_as_number", "metadata_date")
CDM_METADATA_MAX_ROWS = 20
CDM_METADATA_MAX_CHARS = 500
SPLIT_STAGE = "split_and_shard_subjects"

#: Options of `omop_pre_meds`. Set them in the spec (`- omop_pre_meds: {prefer_source: true}`) or for one run
#: with `"overrides=['++stage_cfg.prefer_source=true']"`.
PRE_MEDS_DEFAULTS: dict[str, Any] = {
    # The OMOP CDM version of the input (5.3, 5.4 or 5.5); null reads the OMOP_VERSION environment variable,
    # else 5.3.
    "omop_version": None,
    # Use the source concept rather than the mapped (standard) concept of tables that have both.
    "prefer_source": False,
    # Whether a `*_datetime` of exactly 00:00:00 is an unknown time, as the CDM's general conventions fill it: the
    # event is then timed at the end of its date (23:59:59), a visit start at its start (00:00). false (default)
    # keeps every midnight; true treats every midnight as unknown; auto does so only for the columns and type
    # concepts whose midnights are far more common than other whole hours, and records each decision in
    # metadata/dataset.json (see `OMOP_MEDS.unknown_times`). `omop-meds-precheck` recommends a value.
    "midnight_is_unknown_time": False,
    # Give visits and visit details their provider's specialty (from the provider table): a
    # `VISIT_SPECIALTY//...` / `VISIT_DETAIL_SPECIALTY//...` event at their start and a `visit_specialty` column on
    # their start event.
    "visit_specialty": True,
    # Give the events of conditions, drugs, procedures, measurements, observations, devices and notes the specialty
    # of their own provider (`provider_id`, coded like `visit_specialty`) in a `provider_specialty` column. The
    # provider is known when the event is recorded, so this does not leak. Off by default: a text column on the
    # largest tables, it costs a lot of memory and time in MEDS-Extract's merge for a narrow use.
    "provider_specialty": False,
    # Give every event its row's provenance, the concept of its `*_type_concept_id` (EHR, EHR billing record,
    # claim, lab, ...), in the `record_type` column. It reveals, e.g., that a bill exists for a diagnosis. Off by
    # default: a text column on almost every event, it costs a lot of memory and time in MEDS-Extract's merge.
    # `billing_leak_guard` reads the type concepts itself and works either way; the post-check needs the column
    # to verify the guard (`billing_guard`, `record_type_timing`).
    "record_type": False,
    # Move the rows known only at their visit's end (billing and claim records, diagnoses settled at discharge;
    # `known_at_visit_end` in configs/pre_MEDS/common.yaml) to max(event time, visit end): they are coded at or
    # after discharge but often dated at the visit's start, a leak into every prediction during the stay. On by
    # default; `omop-meds-precheck` counts the rows it moves.
    "billing_leak_guard": True,
    # With billing_leak_guard, what to do with a row it would move whose visit has no end (an admission still
    # ongoing at export, or a missing end): `keep` (default) leaves it at its time, often the visit's start, which
    # then leaks during the stay; `query_time` (recommended) places it at the time its table was queried from the
    # source database (`query_time`, else the input's _manifest.json, else a dataset_version that is a date), when
    # it was known at the latest; `drop` leaves it out. Counted per table in the log and in metadata/dataset.json
    # (`open_visits`). A placeholder end (e.g. a far-future date) is not detected.
    "open_visit_known_at_end": "keep",
    # When the input was queried from its source database, as an ISO datetime in the data's local time (an offset
    # is dropped), or `now`; null takes it from the export's _manifest.json (`tables.<table>.queried_until`), else
    # from dataset_version if it is a date (the end of that day). Read by `open_visit_known_at_end=query_time` and
    # `open_visit_stale_days`.
    "query_time": None,
    # With billing_leak_guard, a visit without an end that started more than this many days before the query time
    # is taken as missing its end (a data error, not an ongoing stay): its rows known only at its end move to its
    # last event, as to a closed visit's end. null (default): off, every visit without an end follows
    # `open_visit_known_at_end`.
    "open_visit_stale_days": None,
    # Code a row with no concept at all (every concept column 0 or null) by its source value (the table block's
    # `source_value_cols`, e.g. procedure_source_value) as `OMOP_<table>_SOURCE//<text>`, instead of
    # `OMOP_<table>//UNK`. Off by default: source values are free text, of high cardinality, and a site may consider
    # them sensitive. `omop-meds-precheck` reports the rows it would code.
    "source_value_fallback": False,
    # With source_value_fallback, a source value that fewer rows without a concept have, over the whole table,
    # stays UNK: the small-cell threshold of `OMOP_MEDS.disclosure`.
    "source_value_min_count": MIN_CELL,
    # `{table: [vocabulary_id, ...]}`: a row with no concept at all whose source value is exactly the concept_code of
    # one concept of these vocabularies (in the dataset's concept table) gets that concept, or, unless
    # prefer_source, its one standard "Maps to" target. Applies with or without source_value_fallback, before it. E.g.
    # "overrides=['++stage_cfg.source_value_vocabularies={procedure_occurrence:[SITE_PROC]}']".
    # `omop-meds-precheck` suggests vocabularies.
    "source_value_vocabularies": {},
    # Keep only persons with at least one visit.
    "join_on_visit": False,
    # Convert only N persons (0: all), for debugging: a uniform random sample that `limit_subjects_seed` determines
    # (the same input, N and seed give the same persons; see `OMOP_MEDS.pre_meds_utils.limit_persons`).
    "limit_subjects": 0,
    # The seed of the `limit_subjects` sample; null keeps the first N rows of `person` in file order instead.
    "limit_subjects_seed": 0,
    # A site's pre-MEDS config (a YAML path), layered over the packaged one: each table block it has replaces
    # the packaged block, as do the shared settings it has (see `OMOP_MEDS.omop_versions.load_pre_meds_config`).
    "pre_meds_config": None,
    # Tables that are not converted, without a warning.
    "tables_to_ignore": [
        "fact_relationship",
        "location",
        "care_site",
        "provider",
        "cost",
        "metadata",
        "cdm_source",
        "concept_class",
        "cohort_definition",
        "attribute_definition",
        "vocabulary",
        "concept_ancestor",
        "concept_relationship",
        "pack_content",
        "concept_metadata",
        "concept_relationship_metadata",
    ],
    # Tables converted only when on (see `OMOP_MEDS.pre_meds.OPTIONAL_TABLES`); a table that is off is written
    # without rows. Health plan enrolment as `PAYER//...//start|end` events; enrolment can be recorded
    # retroactively, so a period may enter the data after its start.
    "payer_plan_period": False,
    # NLP-extracted note concepts as `NOTE_NLP//...` events, timed at their note's leakage-safe `preferred_time`
    # (never at nlp_date, when the NLP ran); terms with term_exists = 'N' are dropped. Off because the terms depend
    # on the site's NLP system, repeat coded data and keep past history (term_temporal) at the note's time.
    "note_nlp": False,
    # Oncology episodes (CDM 5.4+) as `EPISODE//...//start|end` events. Abstracted after the fact: boundaries and
    # numbers can depend on later data.
    "episode": False,
    # Write the note text next to the MEDS data, as `notes/<split>/<shard>.parquet`: one row per note event of the
    # data shard of the same name (subject_id, time, link_id, code, note_title, note_text), so a subject's notes are
    # in the split of their events. Off: the text is not even kept in the pre-MEDS note table (unless the
    # `nlp_features` or a site spec read it). The notes/ folder holds identifying text: protect it like the export.
    "note_text_output": False,
    # The metadata/dataset.json of an earlier build, to build with its settings (see `OMOP_MEDS.reference`): its
    # recorded options (an option left at its default takes the reference's value; another value than both is kept
    # with a warning, or is an error for midnight_is_unknown_time, source_value_fallback and
    # source_value_min_count), its midnight_is_unknown_time=auto decisions verbatim and its kept source values,
    # instead of deriving them from this input. Its path is not recorded, only the hash of the file.
    "reference_dataset": None,
    # With reference_dataset, stop when the input's vocabulary_version, the configs' config_sha256 or the OMOP_MEDS
    # version differ from the reference's, or the reference recorded no kept source values; else warn.
    "reference_strict": False,
    # Batched pre-MEDS processing of very large tables (docs: convert/large-datasets.md).
    "pre_meds_chunked_tables": ["measurement", "observation", "note", "note_nlp"],
    "pre_meds_batching_row_threshold": 10_000_000,
    "pre_meds_batch_mode": "auto",
    "pre_meds_batch_size_shards": 1,
    "pre_meds_batch_input_rows": 10_000_000,
    # Rewrite a single-file table whose Parquet footer is above 64 MB with larger row groups, in a child process,
    # before reading it (docs: convert/large-datasets.md).
    "pre_meds_rewrite_large_footers": True,
}

#: Options of `omop_codes_metadata`.
CODES_METADATA_DEFAULTS: dict[str, Any] = {
    # A local OHDSI Athena vocabulary download (the directory with CONCEPT.csv and CONCEPT_RELATIONSHIP.csv),
    # to fill descriptions and parents of concepts missing from the source's own concept tables.
    "athena_csv_dir": None,
    # Also give every event of a visit the visit's provider specialty in the `visit_specialty` column (filled from
    # the visit's start event; see `visit_specialty` of `omop_pre_meds`). Off: only visit and visit_detail start
    # events carry it.
    "visit_specialty_on_all_events": False,
    # Event columns (e.g. a site spec's department on the visit start event) to give every event of a visit, filled
    # the same way from the visit's start event; `visit_specialty_on_all_events` adds `visit_specialty`.
    "visit_columns_on_all_events": [],
    # Drop events with implausible times in the same rewrite of the data shards, with meds_data_quality's
    # `event_times` check, and record the counts in metadata/dataset.json under `meds_data_quality` (docs:
    # convert/times.md#implausible-dates). All off. Untimed, MEDS_BIRTH and MEDS_DEATH events are never dropped,
    # nor are subjects. Timed events before this ISO date or datetime (e.g. 1900-01-01):
    "event_time_min": None,
    # Timed events after this ISO datetime, or after the end of this date; `dataset_version` takes the build's
    # `dataset_version=`, which must then be a date (the export date):
    "event_time_max": None,
    # Timed events earlier than the subject's MEDS_BIRTH minus `birth_margin_days` (e.g. 270 keeps prenatal
    # records):
    "drop_events_before_birth": False,
    "birth_margin_days": 0,
    # With a rule above on, count (never drop) the subjects born in these years, or before event_time_min's year.
    "report_placeholder_birth_years": [1900],
}
#: The `omop_codes_metadata` options of meds_data_quality's `event_times` check
#: (`meds_data_quality.event_times.resolve_window`).
EVENT_TIME_OPTIONS = (
    "event_time_min",
    "event_time_max",
    "drop_events_before_birth",
    "birth_margin_days",
    "report_placeholder_birth_years",
)


def pre_meds_config(
    raw_input_dir: Path | str, pre_MEDS_dir: Path | str, **options: Any
) -> DictConfig:
    """The configuration `pre_meds.main` reads: the `omop_pre_meds` defaults, `options` and the two dirs.

    Examples:
        >>> cfg = pre_meds_config("/raw", "/out/omop_pre_meds", limit_subjects=5)
        >>> cfg.raw_input_dir, cfg.pre_MEDS_dir, cfg.limit_subjects, cfg.prefer_source, cfg.do_overwrite
        ('/raw', '/out/omop_pre_meds', 5, False, False)
        >>> pre_meds_config("/raw", "/out", typo=1)
        Traceback (most recent call last):
            ...
        ValueError: Unknown pre-MEDS option(s) ['typo']; known: ...
    """
    known = {
        *PRE_MEDS_DEFAULTS,
        "do_overwrite",
        "required_tables",
        "join_keys",
        "dataset_version",
    }
    if unknown := sorted(set(options) - known):
        raise ValueError(
            f"Unknown pre-MEDS option(s) {unknown}; known: {sorted(known)}"
        )
    cfg = {
        "do_overwrite": False,
        "required_tables": [],
        "join_keys": {},
        **PRE_MEDS_DEFAULTS,
        **options,
    }
    cfg["raw_input_dir"] = str(raw_input_dir)
    cfg["pre_MEDS_dir"] = str(pre_MEDS_dir)
    return OmegaConf.create(cfg)


def _pre_meds(cfg: DictConfig) -> None:
    """Convert the raw OMOP CDM tables in `input_dir` into pre-MEDS tables in the stage's output dir.

    It joins every event table to its concepts (`preferred_vocabulary_name`, `preferred_concept_name`,
    `preferred_concept_id`), resolves note times, links persons to their death and birth, and writes the
    vocabulary tables the code metadata stage reads (`concept`, `concept_relationship`, `codes`). Every table
    the spec extracts is written: a table the input lacks, or that has no rows, is written empty, so the one
    registered spec fits every OMOP dataset. See `PRE_MEDS_DEFAULTS` for the options.
    """
    if cfg.worker != 0:
        return
    from MEDS_extract.config import MessyConfig

    from .pre_meds import main as pre_meds_main

    stage_cfg = cfg.stage_cfg
    out_dir = Path(stage_cfg.output_dir)
    options = {k: stage_cfg.get(k, v) for k, v in PRE_MEDS_DEFAULTS.items()}
    for key in ("tables_to_ignore", "pre_meds_chunked_tables"):
        options[key] = list(options[key])
    spec = MessyConfig.load(cfg.MESSY_config_fp)
    if options["reference_dataset"]:
        options = _apply_reference(cfg, out_dir, options, spec)
    _check_extension_columns(spec, _stage_options(cfg, "finalize_MEDS_metadata") or {})
    # The spec's join targets (`_table: joins:`) without a preprocessor, such as provider, are written as read.
    join_keys: dict[str, list[list[str]]] = {}
    for table in spec.event_tables:
        for join in table.joins:
            join_keys.setdefault(join.input_prefix, []).append(list(join.right_on))
    pre_meds_main(
        pre_meds_config(
            cfg.input_dir,
            out_dir,
            do_overwrite=bool(cfg.get("do_overwrite", False)),
            required_tables=spec.needed_source_columns(),
            join_keys=join_keys,
            # The build's version: a date is the export date, a query time of last resort.
            dataset_version=OmegaConf.select(
                cfg, "etl_metadata.dataset_version", default=None
            ),
            **options,
        )
    )
    _write_settings(cfg, out_dir, options, spec)


def _apply_reference(
    cfg: DictConfig, out_dir: Path, options: dict[str, Any], spec: Any
) -> dict[str, Any]:
    """The run's options with the reference build's (`OMOP_MEDS.reference.reference_options`), after comparing
    the input's vocabulary version, the configs and the OMOP_MEDS version with the reference's (`check_reference`)
    before any work."""
    from . import __version__, dataset_info
    from .omop_versions import normalize_omop_version
    from .reference import check_reference, load_reference, reference_options

    reference = load_reference(options["reference_dataset"])
    options = reference_options(options, reference, PRE_MEDS_DEFAULTS)
    omop_version = normalize_omop_version(
        options["omop_version"] or dataset_info.omop_version
    )
    run = {
        "omop_meds_version": __version__,
        "vocabulary_version": _input_provenance(
            Path(cfg.input_dir), out_dir, omop_version, ()
        ).get("vocabulary_version"),
        **_custom_config(
            Path(spec.source_fp), omop_version, options["pre_meds_config"]
        ),
    }
    check_reference(reference, run, bool(options["reference_strict"]))
    return options


def _check_extension_columns(spec: Any, finalize_options: dict) -> None:
    """Fail before any work if an extension column category of the run's `finalize_MEDS_metadata` stage (as
    `etl.raw_source_id_columns`) names a column no event block of `spec` emits: MEDS-Extract would reject it
    only in that stage, after the whole extraction."""
    from MEDS_extract.config import MessyConfig
    from MEDS_extract.finalize_MEDS_metadata.finalize_MEDS_metadata import (
        EXTENSION_COLUMN_FIELDS,
    )

    def emitters(messy: Any) -> dict[str, str]:
        """The first table of `messy` whose events emit each column."""
        return {
            c: t.input_prefix
            for t in reversed(list(messy.event_tables))
            for e in t.events
            for c in e.columns
        }

    emitted = emitters(spec)
    for field in EXTENSION_COLUMN_FIELDS:
        for col in finalize_options.get(field) or []:
            if col not in emitted:
                packaged = emitters(MessyConfig.load("OMOP")).get(col)
                hint = (
                    f" (the {packaged} table does in the packaged spec: was it removed?)"
                    if packaged
                    else ""
                )
                raise ValueError(
                    f"`{col}` is listed in etl.{field} but no event block emits it{hint}: remove it from "
                    f"etl.{field}."
                )


def _stage_options(cfg: DictConfig, name: str) -> dict | None:
    """The options the pipeline gives its stage `name`, or None if it does not run it."""
    for entry in cfg.get("stages") or []:
        if entry == name:
            return {}
        if not isinstance(entry, str) and name in entry:
            return dict(entry[name] or {})
    return None


def _write_settings(
    cfg: DictConfig, out_dir: Path, options: dict[str, Any], spec: Any
) -> None:
    """Write `SETTINGS_FILE`: what of this run is not implied by the OMOP_MEDS version.

    That is the options but batching, the site config path (`pre_meds_*`) and the reference's path (only its
    hash and version, as `reference`), with the resolved OMOP
    version and `tables_to_ignore` as its difference from the default; the input's tables and source and
    vocabulary versions (`_input_provenance`); the tables of the spec written as read; the registered spec
    (`_registered_spec`); the split settings; and a hash of the configs used (`_custom_config`).
    Empty values other than options are left out, and no paths are recorded.
    """
    from . import __version__, dataset_info
    from .omop_versions import (
        load_pre_meds_config,
        load_pre_meds_tables,
        normalize_omop_version,
    )
    from .pre_meds import METADATA_TABLES, optional_tables_off
    from .reference import load_reference
    from .unknown_times import read_decisions

    omop_version = normalize_omop_version(
        options["omop_version"] or dataset_info.omop_version
    )
    ignored = set(options["tables_to_ignore"])
    default = set(PRE_MEDS_DEFAULTS["tables_to_ignore"])
    # An optional table that is off is written without rows: it is not converted.
    read = spec.needed_source_columns().keys() - optional_tables_off(
        options, omop_version
    )
    settings = {
        "omop_meds_version": __version__,
        **options,
        "omop_version": omop_version,
        "tables_to_ignore_added": sorted(ignored - default),
        "tables_to_ignore_removed": sorted(default - ignored),
        **_input_provenance(Path(cfg.input_dir), out_dir, omop_version, read),
        "tables_passed_through": sorted(
            read - load_pre_meds_tables(omop_version).keys() - set(METADATA_TABLES)
        ),
        **_registered_spec(spec.spec_ref),
        **_custom_config(
            Path(spec.source_fp), omop_version, options["pre_meds_config"]
        ),
        "splits": _split_settings(cfg),
        "reference": load_reference(options["reference_dataset"]).provenance()
        if options["reference_dataset"]
        else {},
        "midnight_decisions": read_decisions(out_dir) or [],
        "datetime_cols": _datetime_cols(omop_version, options["pre_meds_config"]),
        **_placeholders(omop_version, options["pre_meds_config"]),
        # The rules the guard applied, which a site config may change.
        "known_at_visit_end": OmegaConf.to_container(
            load_pre_meds_config(omop_version, options["pre_meds_config"])[1].get(
                "known_at_visit_end"
            )
            or {}
        )
        if options["billing_leak_guard"]
        else {},
        "open_visits": _open_visits(out_dir),
    }
    settings = {
        k: v
        for k, v in settings.items()
        if not k.startswith("pre_meds_")
        and k not in ("tables_to_ignore", "reference_dataset")
        # Every option is recorded, an empty one too; other empty values are left out.
        and (k in PRE_MEDS_DEFAULTS or v not in ([], {}))
    }
    out_dir.mkdir(parents=True, exist_ok=True)
    (out_dir / SETTINGS_FILE).write_text(
        json.dumps(settings, default=lambda v: OmegaConf.to_container(v, resolve=True))
    )


def _open_visits(out_dir: Path) -> dict:
    """The visits without an end, the rows of them placed or left out per table and the query times used, as
    `omop_pre_meds` wrote them ({} with `open_visit_known_at_end=keep` and no `open_visit_stale_days`)."""
    from .pre_meds import OPEN_VISITS_FILE

    fp = out_dir / OPEN_VISITS_FILE
    return json.loads(fp.read_text()) if fp.is_file() else {}


def _registered_spec(spec_ref: str) -> dict[str, str]:
    """The `MEDS_extract.pipelines` entry point that registers the spec `spec_ref` (the `pkg://` reference a
    stage gets), and the name and version of the distribution that provides it; {} for a spec given by path.

    Examples:
        >>> from OMOP_MEDS import __version__
        >>> spec = _registered_spec("pkg://OMOP_MEDS.configs.event_configs.yaml")
        >>> spec["spec_name"], spec["spec_distribution"], spec["spec_distribution_version"] == __version__
        ('OMOP', 'OMOP-MEDS', True)
        >>> _registered_spec("/specs/site.yaml")
        {}
    """
    from importlib.metadata import entry_points

    from MEDS_extract.config import MessyConfig

    for ep in entry_points(group=MessyConfig.PIPELINES_ENTRY_POINT_GROUP):
        module, _, filename = ep.value.partition(":")
        if ep.dist and spec_ref == f"pkg://{module}.{filename.replace('/', '.')}":
            return {
                "spec_name": ep.name,
                "spec_distribution": ep.dist.name,
                "spec_distribution_version": ep.dist.version,
            }
    return {}


def _input_provenance(
    input_dir: Path, out_dir: Path, omop_version: str, read: Iterable[str]
) -> dict:
    """The input's OMOP tables, by name, and its `CDM_SOURCE_FIELDS` (the vocabulary version falls back to the
    `vocabulary` table's own row, the Athena release). Of a `cdm_source` with several rows, the first is
    recorded, with a warning. The tables converted are the input tables with a pre-MEDS config that the spec
    reads (`read`); the spec's other tables are passed through, so neither is listed as not converted."""
    from .omop_versions import get_schema_loader, load_pre_meds_tables
    from .pre_meds import find_omop_root, unprefixed_view
    from .pre_meds_utils import get_table_path

    try:
        root = unprefixed_view(find_omop_root(input_dir), out_dir / ".omop_input")
    except FileNotFoundError as e:
        logger.warning(f"Input tables not recorded: {e}")
        return {}
    schema = get_schema_loader(omop_version)
    present = {
        t: fp for t in schema.get_table_names() if (fp := get_table_path(root, t))
    }
    read = set(read)
    converted = present.keys() & read & {*load_pre_meds_tables(omop_version), "death"}
    info = {
        "tables_converted": sorted(converted),
        "tables_present_not_converted": sorted(
            present.keys() - read - set(VOCABULARY_TABLES)
        ),
        "missing_vocabulary_tables": [t for t in VOCABULARY_TABLES if t not in present],
    }
    source = _first_row(present.get("cdm_source"), schema, "cdm_source")
    if not source.get("vocabulary_version"):
        vocabulary = _first_row(present.get("vocabulary"), schema, "vocabulary", "None")
        source["vocabulary_version"] = vocabulary.get("vocabulary_version")
    info |= {k: source[k] for k in CDM_SOURCE_FIELDS if source.get(k)}
    if metadata := _cdm_metadata(present.get("metadata"), schema):
        info["cdm_metadata"] = metadata
    return info


def _first_row(
    fp: Path | None, schema: Any, table: str, vocabulary_id: str | None = None
) -> dict[str, str]:
    """The first row of a small OMOP metadata table (of `vocabulary_id`, if given), as strings; {} without one."""
    import polars as pl
    from omop_schema.scan import scan_table

    if fp is None:
        return {}
    try:
        df = scan_table(fp, schema, table, strict=False)
        if vocabulary_id is not None:
            df = df.filter(pl.col("vocabulary_id") == vocabulary_id)
        rows = df.head(2).collect()
    except (pl.exceptions.PolarsError, OSError) as e:
        logger.warning(f"Could not read the {table} table, so it is not recorded: {e}")
        return {}
    if rows.height > 1:
        logger.warning(f"The {table} table has more than one row; recording the first.")
    return (
        {k: str(v) for k, v in rows.row(0, named=True).items() if v is not None}
        if rows.height
        else {}
    )


def _cdm_metadata(fp: Path | None, schema: Any) -> list[dict[str, str]]:
    """The first `CDM_METADATA_MAX_ROWS` rows of the `metadata` table, of its `CDM_METADATA_FIELDS` as strings
    (cut to `CDM_METADATA_MAX_CHARS`); [] without one."""
    import polars as pl
    from omop_schema.scan import scan_table

    if fp is None:
        return []
    try:
        df = scan_table(fp, schema, "metadata", strict=False)
        fields = [c for c in CDM_METADATA_FIELDS if c in df.collect_schema().names()]
        rows = (
            df.select(
                pl.col(fields).cast(pl.String).str.slice(0, CDM_METADATA_MAX_CHARS)
            )
            .head(CDM_METADATA_MAX_ROWS + 1)
            .collect()
        )
    except (pl.exceptions.PolarsError, OSError) as e:
        logger.warning(f"Could not read the metadata table, so it is not recorded: {e}")
        return []
    if rows.height > CDM_METADATA_MAX_ROWS:
        logger.warning(
            f"The metadata table has more than {CDM_METADATA_MAX_ROWS} rows; recording the first "
            f"{CDM_METADATA_MAX_ROWS}."
        )
    records = (
        {k: v for k, v in row.items() if v}
        for row in rows.head(CDM_METADATA_MAX_ROWS).iter_rows(named=True)
    )
    return [r for r in records if r]


def _custom_config(
    spec_fp: Path, omop_version: str, site_config: str | None = None
) -> dict:
    """`config_sha256`, a hash of the spec and pre-MEDS configs used, and `custom_config` if they are not the
    released ones.

    They are custom when a site pre-MEDS config is given, the spec differs from the packaged spec, or a packaged
    config differs from the hash its installed wheel recorded. An editable or source install records no released
    hashes, so its edits cannot be told apart: it is recorded as `install: editable` or `install: source` instead.
    """
    from . import EVENT_CFG, PRE_MEDS_COMMON_CFG, __package_name__
    from .omop_versions import load_pre_meds_config, pre_meds_config_path

    def load(fp) -> Any:
        return OmegaConf.to_container(OmegaConf.load(str(fp)))

    packaged = [
        Path(str(fp)).resolve()
        for fp in (EVENT_CFG, pre_meds_config_path(omop_version), PRE_MEDS_COMMON_CFG)
    ]
    used = [
        load(spec_fp),
        *map(OmegaConf.to_container, load_pre_meds_config(omop_version, site_config)),
    ]
    digest = sha256(json.dumps(used, sort_keys=True).encode()).hexdigest()
    record: dict[str, Any] = {"config_sha256": digest}
    if install := _install_kind(__package_name__):
        record["install"] = install
    if (
        site_config
        or used[0] != load(packaged[0])
        or (not install and _modified_package_files(__package_name__, packaged))
    ):
        record["custom_config"] = True
    return record


def _datetime_cols(omop_version: str, site_config: str | None) -> dict:
    """Per table, the `*_datetime_cols` lists of its block that are set (`start_datetime_cols`,
    `end_datetime_cols`, ...): the columns a site config times the table's events from."""
    from .omop_versions import load_pre_meds_config

    tables = OmegaConf.to_container(load_pre_meds_config(omop_version, site_config)[0])
    out = {}
    for table, block in tables.items():
        if lists := {
            k: v for k, v in (block or {}).items() if k.endswith("_datetime_cols") and v
        }:
            out[table] = lists
    return out


def _placeholders(omop_version: str, site_config: str | None) -> dict:
    """The placeholders a site config sets: `placeholder_values`, `placeholder_ids` and, per table, the
    `placeholder_cols` of its block (each empty, so left out, unless set)."""
    from .omop_versions import (
        PLACEHOLDER_COLS_KEY,
        load_pre_meds_config,
        placeholder_settings,
    )

    tables, common = load_pre_meds_config(omop_version, site_config)
    values, ids = placeholder_settings(common)
    return {
        "placeholder_values": values,
        "placeholder_ids": ids,
        "placeholder_cols": {
            table: list(block[PLACEHOLDER_COLS_KEY])
            for table, block in tables.items()
            if block.get(PLACEHOLDER_COLS_KEY)
        },
    }


def _install_kind(package: str) -> str | None:
    """`editable` or `source` for an install of `package` from a local directory or VCS checkout, as its PEP 610
    `direct_url.json` says; None for one from a wheel or sdist, whose RECORD has the released hashes."""
    from importlib.metadata import distribution

    direct_url = json.loads(distribution(package).read_text("direct_url.json") or "{}")
    if direct_url.get("dir_info", {}).get("editable"):
        return "editable"
    return "source" if {"dir_info", "vcs_info"} & direct_url.keys() else None


def _modified_package_files(package: str, paths: list[Path]) -> bool:
    """Whether any of `paths` differs from the sha256 the installed wheel of `package` recorded for it."""
    from base64 import urlsafe_b64encode
    from importlib.metadata import distribution

    for f in distribution(package).files or []:
        if f.hash and f.hash.mode == "sha256" and Path(f.locate()).resolve() in paths:
            digest = sha256(Path(f.locate()).read_bytes()).digest()
            if urlsafe_b64encode(digest).rstrip(b"=").decode() != f.hash.value:
                return True
    return False


def _split_settings(cfg: DictConfig) -> dict:
    """The subject split settings of the run's `split_and_shard_subjects` stage: its defaults, then the
    pipeline's overrides. Recorded whatever their values, as their defaults are MEDS-Extract's, not this
    package's."""
    from MEDS_transforms.stages.discovery import get_all_registered_stages

    options = _stage_options(cfg, SPLIT_STAGE)
    if options is None:
        return {}
    split_cfg = {
        **get_all_registered_stages()[SPLIT_STAGE].load().default_config,
        **options,
    }
    return {
        "split_fracs": split_cfg["split_fracs"],
        "seed": cfg.get("seed"),
        "n_subjects_per_shard": split_cfg["n_subjects_per_shard"],
        "external_splits": bool(split_cfg.get("external_splits_json_fp")),
    }


def _codes_metadata(cfg: DictConfig) -> None:
    """Write `metadata/codes.parquet`: every code in the data with its OMOP concept's metadata.

    Each code is linked to the OMOP concept it was built from and gets that concept's `concept_name` as its
    description, and the `vocabulary_id//concept_code` of every concept it "Maps to" as parents, from the
    pre-MEDS vocabulary tables of `omop_pre_meds`. With `athena_csv_dir`, gaps are filled from a local Athena
    download. See `OMOP_MEDS.utils.finish_codes_metadata`. With the `omop_pre_meds` option `note_text_output`, it
    also writes the note text of each data shard to `notes/` (`OMOP_MEDS.utils.write_note_texts`), after the
    subject split and before the pre-MEDS tables are cleaned up.

    With the `EVENT_TIME_OPTIONS`, the events with implausible times are dropped in the rewrite of the data shards
    (`OMOP_MEDS.data_shards.finish_data_shards`), before anything else reads them, and the counts are recorded in
    `metadata/dataset.json` as meds_data_quality records them (`meds_data_quality.record.append_records`).
    """
    if cfg.worker != 0:
        return
    from MEDS_extract.config import MessyConfig

    from .utils import enrich_codes_metadata_with_athena, finish_codes_metadata

    stage_cfg = cfg.stage_cfg
    cohort_dir = Path(stage_cfg.data_input_dir).parent
    pre_MEDS_dir = Path(cfg.output_dir) / PRE_MEDS_STAGE
    spec_fp = MessyConfig.load(cfg.MESSY_config_fp).source_fp
    on_all_events = bool(stage_cfg.get("visit_specialty_on_all_events", False))
    visit_columns = stage_cfg.get("visit_columns_on_all_events") or []
    if isinstance(visit_columns, str):
        visit_columns = [visit_columns]
    visit_columns = list(
        dict.fromkeys(
            [*(["visit_specialty"] if on_all_events else []), *map(str, visit_columns)]
        )
    )
    settings_fp = pre_MEDS_dir / SETTINGS_FILE
    options = json.loads(settings_fp.read_text()) if settings_fp.is_file() else {}
    off_columns = [
        c
        for option, columns in OPTION_COLUMNS.items()
        if not options.get(option, PRE_MEDS_DEFAULTS[option])
        for c in columns
    ]
    from meds import dataset_metadata_filepath
    from meds_data_quality.event_times import resolve_window

    from .data_shards import finish_data_shards

    dataset_fp = cohort_dir / dataset_metadata_filepath
    event_time_options = {
        k: OmegaConf.to_container(v) if OmegaConf.is_config(v) else v
        for k in EVENT_TIME_OPTIONS
        for v in [stage_cfg.get(k, CODES_METADATA_DEFAULTS[k])]
    }
    # Resolved first: a bad value (e.g. event_time_max=dataset_version without a date) stops before any rewrite.
    window = resolve_window(
        event_time_options,
        json.loads(dataset_fp.read_text()) if dataset_fp.is_file() else None,
    )
    # One parallel rewrite of the data shards, resumable from the stage's own folder.
    filled, left_out, event_times = finish_data_shards(
        cohort_dir,
        visit_columns,
        off_columns,
        work_dir=Path(cfg.output_dir) / CODES_METADATA_STAGE,
        window=window,
    )
    if event_times is not None:
        counts = event_times["counts"]
        reasons = ", ".join(f"{r} {n:,}" for r, n in counts["by_reason"].items())
        logger.info(
            f"Dropped {counts['events_dropped']:,} of {counts['events']:,} events with implausible times "
            f"({reasons or 'none'}); {counts['placeholder_birth_year_subjects']:,} subjects, kept, were born in "
            "a placeholder year."
        )
    for column, n in filled.items():
        logger.info(f"Gave {n:,} more events their visit's {column}.")
    visit_columns = list(filled)
    if left_out:
        logger.info(f"Left out the columns of options that are off: {left_out}.")
    note_texts = None
    if options.get("note_text_output", False):
        from .utils import write_note_texts

        note_texts = write_note_texts(cohort_dir, pre_MEDS_dir)
        logger.info(
            f"Wrote the text of {note_texts['note_texts_written']:,} note events to notes/; "
            f"{note_texts['notes_without_text']:,} of them have no text."
        )
    codes_fp = finish_codes_metadata(cohort_dir, pre_MEDS_dir, spec_fp)
    athena_csv_dir = stage_cfg.get("athena_csv_dir")
    if athena_csv_dir and codes_fp is not None:
        logger.info("Filling code metadata gaps from the Athena vocabulary download.")
        enrich_codes_metadata_with_athena(
            codes_fp, pre_MEDS_dir, Path(athena_csv_dir).expanduser()
        )
    record_provenance(
        cohort_dir,
        pre_MEDS_dir,
        athena_fallback=bool(athena_csv_dir),
        visit_specialty_on_all_events=on_all_events,
        visit_columns_on_all_events=[c for c in visit_columns if c not in left_out],
        columns_left_out=left_out,
        note_texts=note_texts,
        event_time_options=event_time_options,
    )
    if event_times is not None:
        from meds_data_quality.record import append_records

        # Replaced, not added again, when the stage runs again with the same settings.
        append_records(dataset_fp, dataset_fp, [event_times], replace=True)


def record_provenance(
    cohort_dir: Path,
    pre_MEDS_dir: Path,
    athena_fallback: bool = False,
    visit_specialty_on_all_events: bool = False,
    columns_left_out: list[str] | None = None,
    visit_columns_on_all_events: list[str] | None = None,
    note_texts: dict[str, int] | None = None,
    event_time_options: dict[str, Any] | None = None,
) -> None:
    """Record in `metadata/dataset.json` which OMOP_MEDS version and settings built the dataset.

    MEDS-Extract names MEDS-Transforms as the ETL; this sets `etl_name`/`etl_version` to OMOP_MEDS and adds an
    `omop_meds` block: the settings `omop_pre_meds` wrote (`SETTINGS_FILE`), the MEDS-Extract and MEDS-Transforms
    versions, whether the Athena fallback was used (never its path), whether every event of a visit got its
    specialty (`visit_specialty_on_all_events`), the columns every event of a visit got from its start event
    (`visit_columns_on_all_events`) and the columns of options that are off, which the data leaves out
    (`columns_left_out`; they are also removed from the `*_columns` lists MEDS-Extract wrote) and, with
    `note_text_output`, the counts `OMOP_MEDS.utils.write_note_texts` returned (`note_texts`), and the
    `EVENT_TIME_OPTIONS` as given (`event_time_options`; their counts are meds_data_quality's record). With
    `source_value_fallback`, the kept source values are written to `metadata/omop_meds/source_values.parquet`
    (`persist_source_values`), named by `source_values_file`. A build without
    `dataset_version=` is
    versioned by the input's `cdm_release_date`. Other keys are kept, and a re-run gives the same file.

    Examples:
        >>> import tempfile
        >>> from OMOP_MEDS import __version__
        >>> with tempfile.TemporaryDirectory() as d:
        ...     fp = Path(d, "metadata", "dataset.json")
        ...     fp.parent.mkdir()
        ...     _ = fp.write_text(json.dumps({"dataset_name": "X", "etl_name": "MEDS_transforms"}))
        ...     record_provenance(Path(d), Path(d, PRE_MEDS_STAGE))
        ...     dataset = json.loads(fp.read_text())
        >>> dataset["dataset_name"], dataset["etl_name"], dataset["etl_version"] == __version__
        ('X', 'OMOP_MEDS', True)
        >>> sorted(dataset["omop_meds"])
        ['athena_fallback', 'columns_left_out', 'meds_extract_version', 'meds_transforms_version', 'omop_meds_version', 'visit_columns_on_all_events', 'visit_specialty_on_all_events']
    """
    from importlib.metadata import version

    from meds import DatasetMetadataSchema, dataset_metadata_filepath

    from . import __version__

    dataset_fp = cohort_dir / dataset_metadata_filepath
    if not dataset_fp.is_file():
        logger.warning(
            f"No {dataset_fp}: the OMOP_MEDS version and settings are not recorded."
        )
        return
    settings_fp = pre_MEDS_dir / SETTINGS_FILE
    if settings_fp.is_file():
        record = json.loads(settings_fp.read_text())
    else:
        logger.warning(
            f"No {settings_fp} from {PRE_MEDS_STAGE}: recording the versions only."
        )
        record = {"omop_meds_version": __version__}
    if source_values := persist_source_values(cohort_dir, pre_MEDS_dir, record):
        record["source_values_file"] = source_values
    record |= {
        "meds_extract_version": version("MEDS_extract"),
        "meds_transforms_version": version("MEDS_transforms"),
        "athena_fallback": athena_fallback,
        "visit_specialty_on_all_events": visit_specialty_on_all_events,
        "visit_columns_on_all_events": list(visit_columns_on_all_events or []),
        "columns_left_out": sorted(columns_left_out or []),
        **(note_texts or {}),
        **(event_time_options or {}),
    }
    dataset = json.loads(dataset_fp.read_text())
    # MEDS-Extract listed the extension columns before they were left out.
    for key, value in dataset.items():
        if key.endswith("_columns") and isinstance(value, list):
            dataset[key] = [c for c in value if c not in (columns_left_out or [])]
    # Without dataset_version=, the version is the spec's `unknown:<OMOP_MEDS version>`: name the source release.
    release = record.get("cdm_release_date")
    dataset_version = str(dataset.get("dataset_version"))
    if release and dataset_version.startswith("unknown:"):
        dataset["dataset_version"] = release + dataset_version.removeprefix("unknown")
    dataset |= {
        "etl_name": "OMOP_MEDS",
        "etl_version": __version__,
        "omop_meds": record,
    }
    DatasetMetadataSchema.validate(dataset)
    tmp_fp = dataset_fp.with_name(f".{dataset_fp.name}.tmp")
    tmp_fp.write_text(json.dumps(dataset))
    os.replace(tmp_fp, dataset_fp)


def persist_source_values(
    cohort_dir: Path, pre_MEDS_dir: Path, settings: dict[str, Any]
) -> str | None:
    """Write the source values `source_value_fallback` kept (`OMOP_MEDS.pre_meds.write_frequent_source_values`,
    per table) to `metadata/<SOURCE_VALUES_FILE>` (columns `table`, `source_value`), where a rebuild with
    `reference_dataset` reads them; the pre-MEDS copies are deleted with the intermediate outputs. Returns its path
    relative to `metadata/`, or None (and removes an earlier one) when the build kept no list: without the
    fallback, or with `source_value_min_count` 1, which keeps every value.

    The values are the text of the build's `OMOP_<table>_SOURCE//<text>` codes, each one at least
    `source_value_min_count` rows of its table have; no row counts are written.
    """
    import polars as pl

    from .pre_meds import SOURCE_VALUES_DIR
    from .pre_meds_utils import SOURCE_VALUE
    from .reference import SOURCE_VALUES_FILE

    fp = cohort_dir / "metadata" / SOURCE_VALUES_FILE
    if (
        not settings.get("source_value_fallback")
        or int(settings.get("source_value_min_count", MIN_CELL)) <= 1
    ):
        fp.unlink(missing_ok=True)
        return None
    values_dir = pre_MEDS_dir / SOURCE_VALUES_DIR
    if not values_dir.is_dir() and fp.is_file():
        # Recorded by an earlier attempt of this stage, before the pre-MEDS tables were cleaned up.
        return SOURCE_VALUES_FILE
    parts = [
        pl.read_parquet(f, columns=[SOURCE_VALUE]).select(
            pl.lit(f.stem).alias("table"), SOURCE_VALUE
        )
        for f in sorted(values_dir.glob("*.parquet"))
        # The lookups of source_value_vocabularies are the input's own concepts, not a kept list.
        if not f.stem.endswith("_lookup")
    ]
    values = pl.concat(
        [pl.DataFrame(schema={"table": pl.String, SOURCE_VALUE: pl.String}), *parts]
    ).sort("table", SOURCE_VALUE)
    fp.parent.mkdir(parents=True, exist_ok=True)
    values.write_parquet(fp)
    return SOURCE_VALUES_FILE


pre_meds_stage = Stage.register(
    main_fn=_pre_meds,
    stage_name=PRE_MEDS_STAGE,
    is_metadata=False,
    default_config=PRE_MEDS_DEFAULTS,
)
codes_metadata_stage = Stage.register(
    main_fn=_codes_metadata,
    stage_name=CODES_METADATA_STAGE,
    is_metadata=True,
    default_config=CODES_METADATA_DEFAULTS,
)
