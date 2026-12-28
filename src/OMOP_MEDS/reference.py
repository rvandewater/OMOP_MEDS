"""Build with the settings of an earlier build (`omop_pre_meds` option `reference_dataset`).

Some settings of a build are derived from its input data, and differ on a smaller or another input: the
`midnight_is_unknown_time: auto` decisions (each type concept judged on its own rows, or with its column under
`MIN_GROUP_ROWS` rows) and the source values `source_value_fallback` keeps (at least `source_value_min_count` rows
over the whole table). A build records both in its metadata (`omop_meds.midnight_decisions` in
`metadata/dataset.json`, and `SOURCE_VALUES_FILE` under `metadata/`). With `reference_dataset` set to such a
build's `metadata/dataset.json`, a run takes its options, applies its decisions verbatim and codes by its list of
source values, instead of deriving them from its own input: a subset of the reference's input, or more data of the
same source, is converted as the reference converted it.

Used in-process (`OMOP_MEDS.pre_meds.main`), the reference is applied from the configuration alone::

    pre_meds_main(pre_meds_config(raw_dir, pre_meds_dir, reference_dataset=reference_fp))

The `omop_pre_meds` stage also takes the reference's options before it records the run's settings
(`reference_options`), and compares the input's vocabulary and the configs with the reference's
(`check_reference`).
"""

from __future__ import annotations

import logging
from collections.abc import Mapping
from dataclasses import dataclass, field
from hashlib import sha256
from pathlib import Path
from typing import Any

import polars as pl

logger = logging.getLogger(__name__)

#: The kept source values of `source_value_fallback`, per table (columns `table`, `source_value`), relative to the
#: build's `metadata/` directory; `omop_meds.source_values_file` in `metadata/dataset.json` names it.
SOURCE_VALUES_FILE = "omop_meds/source_values.parquet"
#: Options that decide the settings a build derives from its data. A run option set to another value than the
#: reference's (and than the default) is an error: the reference's decisions and list would not apply.
DATA_DERIVED_OPTIONS = (
    "midnight_is_unknown_time",
    "source_value_fallback",
    "source_value_min_count",
)
#: Options that are the run's own: which persons it converts, how it batches, when its input was queried
#: (`query_time`, which a later export of the same database does not share), and the reference itself.
RUN_OPTIONS = (
    "limit_subjects",
    "limit_subjects_seed",
    "pre_meds_config",
    "query_time",
    "reference_dataset",
    "reference_strict",
)
#: Options of tables that OMOP_MEDS up to 0.8 always converted, without an option to record: a reference without them
#: was built with them on.
ONCE_ALWAYS_ON = ("condition_era", "drug_era", "dose_era")
#: The recorded fields a run compares with the reference's (`check_reference`): a mismatch is a warning, or an
#: error with `reference_strict`.
CHECKED_FIELDS = ("vocabulary_version", "config_sha256", "omop_meds_version")


@dataclass(frozen=True)
class Reference:
    """A reference build: its `metadata/dataset.json` and the `omop_meds` block of it."""

    path: Path
    dataset: dict[str, Any]
    sha256: str
    record: dict[str, Any] = field(repr=False)

    @property
    def midnight_decisions(self) -> list[dict]:
        return list(self.record.get("midnight_decisions") or [])

    def source_values(self) -> pl.DataFrame | None:
        """The reference's kept source values (`table`, `source_value`), or None if it recorded none."""
        name = self.record.get("source_values_file")
        fp = self.path.parent / name if name else None
        if fp is None or not fp.is_file():
            return None
        return pl.read_parquet(fp)

    def provenance(self) -> dict[str, Any]:
        """What a build records of its reference: the hash of its `dataset.json` (never its path), its name and
        version, and the OMOP_MEDS version that built it."""
        return {
            "dataset_json_sha256": self.sha256,
            "dataset_name": self.dataset.get("dataset_name"),
            "dataset_version": self.dataset.get("dataset_version"),
            "omop_meds_version": self.record.get("omop_meds_version"),
        }


def load_reference(fp: Path | str) -> Reference:
    """Read the reference build's `metadata/dataset.json` at `fp` (or in `fp`, the build's directory or its
    `metadata/`).

    Raises:
        FileNotFoundError: If there is no such file.
        ValueError: If it was not built by OMOP_MEDS (no `omop_meds` block).
    """
    import json

    fp = Path(fp).expanduser()
    if fp.is_dir():
        fp = (
            fp / "metadata" / "dataset.json"
            if (fp / "metadata").is_dir()
            else fp / "dataset.json"
        )
    if not fp.is_file():
        raise FileNotFoundError(
            f"reference_dataset: no {fp}; give the metadata/dataset.json of an earlier build."
        )
    text = fp.read_bytes()
    dataset = json.loads(text)
    record = dataset.get("omop_meds")
    if not isinstance(record, dict):
        raise ValueError(
            f"reference_dataset: {fp} has no omop_meds block, so it was not built by OMOP_MEDS."
        )
    return Reference(fp, dataset, sha256(text).hexdigest(), record)


def _normalized(option: str, value: Any) -> Any:
    from omegaconf import DictConfig, ListConfig, OmegaConf

    from .unknown_times import midnight_mode

    if isinstance(value, (DictConfig, ListConfig)):
        value = OmegaConf.to_container(value, resolve=True)
    if option == "midnight_is_unknown_time":
        return midnight_mode(value)
    if option == "tables_to_ignore":
        return sorted(value or [])
    if option == "omop_version" and value is not None:
        from .omop_versions import normalize_omop_version

        return normalize_omop_version(value)
    return value


def recorded_options(
    record: Mapping[str, Any], defaults: Mapping[str, Any]
) -> dict[str, Any]:
    """The options a build recorded (`omop_meds` of its `dataset.json`), but the run's own (`RUN_OPTIONS`), with
    `tables_to_ignore` rebuilt from the recorded difference to the default, and the tables on that its version
    converted without an option (`ONCE_ALWAYS_ON`).

    Examples:
        >>> defaults = {"prefer_source": False, "limit_subjects": 0, "tables_to_ignore": ["cost", "location"],
        ...             "pre_meds_batch_mode": "auto"}
        >>> recorded_options({"prefer_source": True, "limit_subjects": 5, "tables_to_ignore_added": ["note"],
        ...                   "tables_to_ignore_removed": ["cost"]}, defaults)
        {'prefer_source': True, 'tables_to_ignore': ['location', 'note']}

        A build of 0.8, which always converted the eras, and one of a later version:

        >>> recorded_options({"prefer_source": True}, {"prefer_source": False, "drug_era": False})
        {'prefer_source': True, 'drug_era': True}
        >>> recorded_options({"drug_era": False}, {"prefer_source": False, "drug_era": False})
        {'drug_era': False}
    """
    options = {
        k: record[k]
        for k in defaults
        if k in record and k not in RUN_OPTIONS and not k.startswith("pre_meds_")
    }
    options |= {k: True for k in ONCE_ALWAYS_ON if k in defaults and k not in record}
    if "tables_to_ignore" in defaults:
        ignored = set(defaults["tables_to_ignore"]) - set(
            record.get("tables_to_ignore_removed") or []
        )
        options["tables_to_ignore"] = sorted(
            ignored | set(record.get("tables_to_ignore_added") or [])
        )
    return options


def reference_options(
    options: Mapping[str, Any], reference: Reference, defaults: Mapping[str, Any]
) -> dict[str, Any]:
    """`options` with the reference's recorded options (`recorded_options`) taken where they differ.

    An option left at its default takes the reference's value. One set to a third value (neither the default nor
    the reference's) is kept, with a warning, unless it decides a data-derived setting (`DATA_DERIVED_OPTIONS`):
    then the reference's decisions would not apply, so it is an error.

    Raises:
        ValueError: If a `DATA_DERIVED_OPTIONS` option is set to another value than the reference's.

    Examples:
        >>> ref = Reference(Path("dataset.json"), {}, "0", {"midnight_is_unknown_time": "auto", "record_type": True,
        ...                                                 "visit_specialty": True})
        >>> defaults = {"midnight_is_unknown_time": False, "record_type": False, "visit_specialty": True}
        >>> reference_options({"midnight_is_unknown_time": False, "record_type": False, "visit_specialty": False},
        ...                   ref, defaults)
        {'midnight_is_unknown_time': 'auto', 'record_type': True, 'visit_specialty': False}
        >>> reference_options({"midnight_is_unknown_time": True, "record_type": False, "visit_specialty": True},
        ...                   ref, defaults)
        Traceback (most recent call last):
            ...
        ValueError: reference_dataset: midnight_is_unknown_time=True, but the reference was built with 'auto', ...
    """
    merged = dict(options)
    for option, ref_value in recorded_options(reference.record, defaults).items():
        if option not in merged:
            continue
        run, ref, default = (
            _normalized(option, v)
            for v in (merged[option], ref_value, defaults[option])
        )
        if run == ref:
            continue
        if run == default:
            logger.info(
                f"reference_dataset: {option}={ref_value!r}, as in the reference."
            )
            merged[option] = ref_value
        elif option in DATA_DERIVED_OPTIONS:
            raise ValueError(
                f"reference_dataset: {option}={run!r}, but the reference was built with {ref!r}, from which its "
                f"data-derived settings come. Leave {option} unset, or build without reference_dataset."
            )
        else:
            logger.warning(
                f"reference_dataset: {option}={run!r} is kept, though the reference was built with {ref!r}: "
                "this build will differ from it in that."
            )
    return merged


def check_reference(reference: Reference, run: Mapping[str, Any], strict: bool) -> None:
    """Compare the run's `CHECKED_FIELDS` (its input's `vocabulary_version`, its configs' `config_sha256`, its
    OMOP_MEDS version) with the reference's: a mismatch is logged as a warning, or raised with `strict`.

    Raises:
        ValueError: With `strict`, if any of them differs.

    Examples:
        >>> ref = Reference(Path("dataset.json"), {}, "0", {"vocabulary_version": "v5.0 2024", "config_sha256": "a"})
        >>> check_reference(ref, {"vocabulary_version": "v5.0 2024", "config_sha256": "a"}, strict=True)
        >>> check_reference(ref, {"vocabulary_version": "v5.0 2025", "config_sha256": "a"}, strict=True)
        Traceback (most recent call last):
            ...
        ValueError: reference_dataset: vocabulary_version is 'v5.0 2025' here but 'v5.0 2024' in the reference. Codes...
    """
    mismatches = [
        f"{k} is {run.get(k)!r} here but {reference.record.get(k)!r} in the reference"
        for k in CHECKED_FIELDS
        if run.get(k) != reference.record.get(k)
    ]
    if not mismatches:
        return
    message = f"reference_dataset: {'; '.join(mismatches)}. Codes, descriptions or rules may differ from the reference's"
    if strict:
        raise ValueError(f"{message} (reference_strict=true).")
    logger.warning(f"{message}; set reference_strict=true to stop on this.")


def rules_from_decisions(decisions: list[dict]) -> dict[str, dict]:
    """The `auto` rules per table (`OMOP_MEDS.unknown_times.Rules`) that recorded `decisions` stand for: each
    column's decision over all its rows (`type_concept_id` null) is its default, for every type concept without a
    decision of its own (one with fewer than `MIN_GROUP_ROWS` rows, or one the build did not see).

    Examples:
        >>> from OMOP_MEDS.unknown_times import decide
        >>> profile = pl.DataFrame({
        ...     "column": ["x_datetime"] * 3, "type_concept_id": [1, 2, 3],
        ...     "rows": [5000, 5000, 10], "midnight": [5000, 10, 10], "other_whole_hours": [0, 230, 0],
        ... })
        >>> rules, decisions = decide("x", profile)
        >>> rules_from_decisions(decisions) == {"x": rules}
        True
    """
    rules: dict[str, dict] = {}
    for d in decisions:
        rule = rules.setdefault(d["table"], {}).setdefault(
            d["column"], {"default": False, "types": {}}
        )
        if d.get("type_concept_id") is None:
            rule["default"] = bool(d["unknown"])
        else:
            rule["types"][int(d["type_concept_id"])] = bool(d["unknown"])
    return rules


def describe_reference_rules(rules: dict[str, dict]) -> list[str]:
    """Log lines for the rules taken from a reference."""
    lines = []
    for table, columns in sorted(rules.items()):
        for column, rule in sorted(columns.items()):
            unknown = sorted(t for t, v in rule["types"].items() if v)
            kept = sorted(t for t, v in rule["types"].items() if not v)
            lines.append(
                f"{table}.{column}: midnights {'unknown' if rule['default'] else 'kept'} by default"
                + (f", unknown for type concepts {unknown}" if unknown else "")
                + (f", kept for type concepts {kept}" if kept else "")
            )
    return lines
