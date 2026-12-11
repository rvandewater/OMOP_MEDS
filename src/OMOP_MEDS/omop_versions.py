"""The OMOP CDM versions this ETL reads, and their pre-MEDS table configs.

Every supported version has its own pre-MEDS table config, `configs/pre_MEDS/omop_<version>.yaml`, chosen by the
`OMOP_VERSION` environment variable (see `dataset.yaml`). Settings shared by all versions are in
`configs/pre_MEDS/common.yaml`. A site may layer its own config over both (`load_pre_meds_config`). The table
schemas, and which versions have one, come from `omop_schema`.
"""

import logging
from collections.abc import Iterable
from pathlib import Path

from omegaconf import DictConfig, OmegaConf
from omop_schema.versions import SUPPORTED_VERSIONS, get_schema_loader
from omop_schema.versions import normalize_omop_version as _normalize_omop_version

from . import PRE_MEDS_CFG_DIR, PRE_MEDS_COMMON_CFG

logger = logging.getLogger(__name__)

__all__ = [
    "DEPRECATED_COMMON_KEYS",
    "SITE_COMMON_KEYS",
    "SUPPORTED_OMOP_VERSIONS",
    "TABLE_BLOCK_KEYS",
    "EXTENSION_COLUMNS",
    "configured_columns",
    "datetime_cols",
    "milestone_datetime_cols",
    "placeholder_settings",
    "get_schema_loader",
    "load_pre_meds_config",
    "load_pre_meds_tables",
    "normalize_omop_version",
    "pre_meds_config_path",
]

SUPPORTED_OMOP_VERSIONS = SUPPORTED_VERSIONS
#: The table block keys that list the columns a table's start and end datetimes are taken from, by side.
DATETIME_COLS_KEYS = {"start": "start_datetime_cols", "end": "end_datetime_cols"}
#: The table block key that lists `*_datetime` columns a site spec times events of their own by, cleaned so that none
#: precedes the row's start (`milestone_datetime_cols`).
MILESTONE_DATETIME_COLS_KEY = "milestone_datetime_cols"
#: The table block key that lists columns (e.g. site extensions) whose placeholder values (`placeholder_values`)
#: are nulled; listed columns are kept.
PLACEHOLDER_COLS_KEY = "placeholder_cols"
TABLE_BLOCK_KEYS = frozenset(
    {
        "reference_cols",
        "output_data_cols",
        "concept_cols",
        "concept_lookup_cols",
        "datetime_resolver",
        # The `*_source_value` columns that code a row without any concept, with `source_value_fallback`.
        "source_value_cols",
        # `{older CDM name: CDM 5.4 name}`: input columns renamed before the block's columns are read.
        "column_renames",
        # Ordered `*_datetime` columns (e.g. site extensions) the table's start (end) time is taken from before the
        # CDM column (`datetime_cols`).
        *DATETIME_COLS_KEYS.values(),
        MILESTONE_DATETIME_COLS_KEY,
        PLACEHOLDER_COLS_KEY,
    }
)
#: The `common.yaml` settings a site config may replace: those read on every run. The others (`subject_id`,
#: `admission_id`, `raw_data_extensions`) are read once, on import, so a site could not change them.
#: `placeholder_values` (texts that mean "no value") and `placeholder_ids` (provider and care site IDs that mean
#: "no row") are unset in `common.yaml`: nothing is a placeholder unless a site config says so.
SITE_COMMON_KEYS = frozenset(
    {"nlp_features", "known_at_visit_end", "placeholder_values", "placeholder_ids"}
)
#: Former shared settings a site config may still set, ignored with a warning. `metadata_cols_to_drop` never dropped
#: a column (#87): the `output_data_cols` of each table block decide which columns reach the pre-MEDS tables.
DEPRECATED_COMMON_KEYS = frozenset({"metadata_cols_to_drop"})
#: The `datetime_resolver` options that name input columns.
RESOLVER_COLUMN_KEYS = (
    "primary_datetime_col",
    "primary_date_col",
    "override_datetime_col",
    "override_date_col",
)
#: Configured columns that are in no CDM version: extensions that some exports add, so an input may lack them, and
#: the columns note_nlp gets from its parent note before its block applies (`note_nlp_with_parent_note`).
EXTENSION_COLUMNS = {
    "note": {
        # Last-edit times that keep notes from leaking into earlier predictions.
        "xtn_note_last_edit_datetime",
        "xtn_note_last_edit_date",
        "source_concept_id",
        "source_concept_name",
        "encoding_source_value",
        "language_source_value",
    },
    "condition_era": {"condition_occurrence_duration", "condition_occurrence_length"},
    "note_nlp": {"visit_occurrence_id", "preferred_time"},
}


def configured_columns(block) -> dict[str, list[str]]:
    """The input columns a pre-MEDS table block reads, by key.

    Examples:
        >>> configured_columns(load_pre_meds_tables("5.3").note)["datetime_resolver"]
        ['note_datetime', 'note_date', 'xtn_note_last_edit_datetime', 'xtn_note_last_edit_date']
    """
    resolver = block.get("datetime_resolver") or {}
    return {
        "reference_cols": list(block.get("reference_cols") or []),
        "output_data_cols": list(block.get("output_data_cols") or []),
        "concept_lookup_cols": list(block.get("concept_lookup_cols") or {}),
        "source_value_cols": list(block.get("source_value_cols") or []),
        "datetime_resolver": [
            resolver[k] for k in RESOLVER_COLUMN_KEYS if resolver.get(k)
        ],
        **{
            key: list(block.get(key) or [])
            for key in (
                *DATETIME_COLS_KEYS.values(),
                MILESTONE_DATETIME_COLS_KEY,
                PLACEHOLDER_COLS_KEY,
            )
        },
    }


def datetime_cols(
    table: str, block, cdm_columns: Iterable[str]
) -> dict[str, list[str]]:
    """The datetimes a table block's `start_datetime_cols` and `end_datetime_cols` replace: `{CDM column: the listed
    columns}`, for the table's one `*_start_datetime` (`*_end_datetime`) CDM column among `cdm_columns`.

    Raises:
        ValueError: If a listed column's name does not end in `_datetime` (so the midnight rules, which judge every
            `*_datetime` column, would not apply to it), or the table has no single CDM column of that side.

    Examples:
        >>> cdm = ["visit_start_date", "visit_start_datetime", "visit_end_date", "visit_end_datetime"]
        >>> datetime_cols("visit_occurrence", {"start_datetime_cols": ["xtn_check_in_datetime"]}, cdm)
        {'visit_start_datetime': ['xtn_check_in_datetime']}
        >>> datetime_cols("specimen", {"end_datetime_cols": ["xtn_end_datetime"]}, ["specimen_datetime"])
        Traceback (most recent call last):
            ...
        ValueError: `end_datetime_cols` of specimen: the table has no CDM column *_end_datetime to replace.
    """
    out = {}
    for side, key in DATETIME_COLS_KEYS.items():
        if listed := _listed_datetime_cols(table, block, key):
            out[_cdm_datetime(table, key, side, cdm_columns, "replace")] = listed
    return out


def milestone_datetime_cols(
    table: str, block, cdm_columns: Iterable[str]
) -> tuple[str, list[str]] | None:
    """The table's one `*_start_datetime` CDM column among `cdm_columns` and the columns of its block's
    `milestone_datetime_cols`, which `OMOP_MEDS.pre_meds_utils.null_milestones_before_start` keeps from preceding
    it; None if the block lists none.

    Raises:
        ValueError: As `datetime_cols`: a listed column not named `*_datetime`, or a table without a single CDM
            start datetime to compare with.

    Examples:
        >>> cdm = ["visit_start_date", "visit_start_datetime", "visit_end_date", "visit_end_datetime"]
        >>> milestone_datetime_cols("visit_occurrence", {"milestone_datetime_cols": ["xtn_roomed_datetime"]}, cdm)
        ('visit_start_datetime', ['xtn_roomed_datetime'])
    """
    key = MILESTONE_DATETIME_COLS_KEY
    if listed := _listed_datetime_cols(table, block, key):
        return _cdm_datetime(table, key, "start", cdm_columns, "compare with"), listed
    return None


def placeholder_settings(common) -> tuple[list[str], list[int]]:
    """The shared settings `placeholder_values` (texts that mean "no value", trimmed) and `placeholder_ids` (IDs
    that mean "no row") of a pre-MEDS config's `common` settings; both empty unless a site config sets them.

    Raises:
        ValueError: If either is not a list, or an ID is not an integer.

    Examples:
        >>> placeholder_settings({"placeholder_values": [" UNKNOWN", ""], "placeholder_ids": [0]})
        (['UNKNOWN', ''], [0])
        >>> placeholder_settings({})
        ([], [])
    """
    values, ids = (
        common.get(k) or [] for k in ("placeholder_values", "placeholder_ids")
    )
    for key, listed in (("placeholder_values", values), ("placeholder_ids", ids)):
        if isinstance(listed, str) or not isinstance(listed, Iterable):
            raise ValueError(f"`{key}` must be a list; got {listed!r}.")
    try:
        ids = [int(i) for i in ids]
    except (TypeError, ValueError) as e:
        raise ValueError(
            f"`placeholder_ids` must be integer IDs; got {list(ids)!r}."
        ) from e
    return [str(v).strip() for v in values], ids


def _listed_datetime_cols(table: str, block, key: str) -> list[str]:
    listed = [str(c) for c in block.get(key) or []]
    if bad := [c for c in listed if not c.endswith("_datetime")]:
        raise ValueError(
            f"`{key}` of {table}: {bad} must be named `*_datetime`, so that the midnight rules "
            "(`midnight_is_unknown_time`) apply to them as to every datetime column."
        )
    return listed


def _cdm_datetime(
    table: str, key: str, side: str, cdm_columns: Iterable[str], what: str
) -> str:
    targets = [c for c in cdm_columns if c.endswith(f"_{side}_datetime")]
    if len(targets) != 1:
        raise ValueError(
            f"`{key}` of {table}: the table has no CDM column *_{side}_datetime to {what}."
        )
    return targets[0]


def normalize_omop_version(version: str | float) -> str:
    """Return the supported OMOP CDM version `version` names, as `"<major>.<minor>"`.

    Patch releases (e.g. CDM v5.4.2) share their minor version's tables and fields.

    Raises:
        ValueError: If `version` is not a supported OMOP CDM version.

    Examples:
        >>> normalize_omop_version(5.4), normalize_omop_version("v5.4.2"), normalize_omop_version(" 5.5 ")
        ('5.4', '5.4', '5.5')
        >>> normalize_omop_version("6.0")
        Traceback (most recent call last):
        ...
        ValueError: Unsupported OMOP CDM version '6.0'; supported versions: 5.3, 5.4, 5.5. Set OMOP_VERSION to one of them.
    """
    try:
        return _normalize_omop_version(version)
    except ValueError as e:
        raise ValueError(f"{e} Set OMOP_VERSION to one of them.") from e


def pre_meds_config_path(version: str | float):
    """Return the packaged pre-MEDS table config for an OMOP CDM version.

    Examples:
        >>> pre_meds_config_path("5.4").name
        'omop_5.4.yaml'
    """
    return PRE_MEDS_CFG_DIR.joinpath(f"omop_{normalize_omop_version(version)}.yaml")


def load_pre_meds_tables(version: str | float) -> DictConfig:
    """Load the packaged pre-MEDS table blocks for an OMOP CDM version (see `load_pre_meds_config`).

    Examples:
        >>> tables = load_pre_meds_tables("5.5")
        >>> list(tables.visit_occurrence.reference_cols)
        ['visit_concept_id', 'visit_source_concept_id']
        >>> "datetime_resolver" in tables.note, tables is load_pre_meds_tables("5.5")
        (True, False)
    """
    return load_pre_meds_config(version)[0]


def load_pre_meds_config(
    version: str | float, site_config: str | Path | None = None
) -> tuple[DictConfig, DictConfig]:
    """Load the pre-MEDS table blocks of an OMOP CDM version and the settings of `common.yaml`, with a site's
    config `site_config` layered over them.

    Each top-level key of the site config replaces the packaged table block (keeping its `column_renames` unless
    the site block sets them), or the `SITE_COMMON_KEYS` setting, of that name; every other table and setting is
    the packaged one. A `DEPRECATED_COMMON_KEYS` setting is ignored with a warning. Every call returns new
    configs, so a caller may pop keys (such as `datetime_resolver`) from them.

    Raises:
        ValueError: If the version is unsupported, a block is not a mapping of the keys in `TABLE_BLOCK_KEYS`,
            or the site config names a table the version's config lacks or a setting not in `SITE_COMMON_KEYS`,
            such as a top-level `output_data_cols` (columns are kept per table).

    Examples:
        >>> import tempfile
        >>> with tempfile.NamedTemporaryFile("w", suffix=".yaml") as f:
        ...     _ = f.write("specimen: {output_data_cols: [specimen_date]}\\nmetadata_cols_to_drop: {columns: []}")
        ...     f.flush()
        ...     tables, common = load_pre_meds_config("5.4", f.name)
        >>> OmegaConf.to_container(tables.specimen), "metadata_cols_to_drop" in common, "person" in tables
        ({'output_data_cols': ['specimen_date']}, False, True)
    """
    fp = pre_meds_config_path(version)
    tables = OmegaConf.load(fp)
    _check_table_blocks(fp, tables)
    common = OmegaConf.load(PRE_MEDS_COMMON_CFG)
    if site_config is None:
        return tables, common
    site_fp = Path(site_config).expanduser()
    site = OmegaConf.load(site_fp)
    if not isinstance(site, DictConfig):
        raise ValueError(f"{site_fp}: a pre-MEDS config must be a mapping.")
    for key, value in site.items():
        if key in tables:
            _check_table_blocks(site_fp, {key: value})
            # The renames follow from the CDM version, so a site block keeps them unless it sets its own.
            if "column_renames" in tables[key] and "column_renames" not in value:
                value.column_renames = tables[key].column_renames
            tables[key] = value
        elif key in SITE_COMMON_KEYS:
            common[key] = value
        elif key in DEPRECATED_COMMON_KEYS:
            logger.warning(
                f"{site_fp}: `{key}` is deprecated and ignored; it never dropped a column. The `output_data_cols` "
                "of each table block decide which columns reach the pre-MEDS tables. Remove the key."
            )
        elif key == "output_data_cols":
            raise ValueError(
                f"{site_fp}: a top-level `output_data_cols` is not supported: columns are kept per table. List "
                "each column in the `output_data_cols` of its table's block (e.g. `measurement:`), or of "
                "`nlp_features` for the note features."
            )
        else:
            raise ValueError(
                f"{site_fp}: `{key}` is neither a table of the OMOP {normalize_omop_version(version)} pre-MEDS "
                f"config {sorted(tables)} nor a shared setting {sorted(SITE_COMMON_KEYS)}."
            )
    return tables, common


def _check_table_blocks(fp, tables) -> None:
    """Raise a ValueError naming `fp` and the table unless every value of `tables` is a table block."""
    for table, block in tables.items():
        if not isinstance(block, DictConfig):
            problem = f"got {block!r}"
        elif unknown := sorted(map(str, set(block) - TABLE_BLOCK_KEYS)):
            problem = f"got unknown keys {unknown}"
        else:
            continue
        raise ValueError(
            f"{fp}: `{table}` must be a table block with keys from {sorted(TABLE_BLOCK_KEYS)}; {problem}. "
            "Shared settings belong in common.yaml."
        )
