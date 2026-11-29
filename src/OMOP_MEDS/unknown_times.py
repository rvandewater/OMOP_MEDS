"""Whether a source's `*_datetime` of exactly 00:00:00 is an unknown time (`midnight_is_unknown_time`).

The OMOP CDM's general conventions fill an unknown time of day with 00:00:00, and many exports do so for their
date-only sources (billing, problem lists, histories) while timing everything else to the minute. A real time is
no more likely to be 00:00:00 than another whole hour; a date-only source puts *every* row there. So with
`midnight_is_unknown_time: auto`, each `*_datetime` column is judged per `*_type_concept_id` (the provenance of
its rows): its midnights are unknown times when 00:00:00 is at least `MIDNIGHT_EXCESS_RATIO` times as common as
the mean of the other 23 whole hours. A type concept with fewer than `MIN_GROUP_ROWS` rows is judged with its whole
column. Every decision is logged and recorded in `metadata/dataset.json` (`omop_meds.midnight_decisions`).
The default is `false` (midnights kept); `omop-meds-precheck` runs the same profile and recommends a value.
"""

from __future__ import annotations

import json
from pathlib import Path
from typing import Any

import polars as pl

#: Midnights are unknown times when 00:00:00 is at least this many times as common as the mean other whole hour.
MIDNIGHT_EXCESS_RATIO = 5.0
#: Type concepts with fewer rows are not judged on their own, but with their whole column.
MIN_GROUP_ROWS = 1000
#: Written by `omop_pre_meds` into its output dir in `auto` mode, and recorded in `metadata/dataset.json`.
DECISIONS_FILE = "midnight_decisions.json"
#: A column's rule: `default` for every row, unless its type concept has its own decision in `types`.
Rules = dict[str, dict[str, Any]]


def midnight_mode(value: Any) -> bool | str:
    """`midnight_is_unknown_time` as True, False or "auto".

    Examples:
        >>> [midnight_mode(v) for v in (True, "false", "AUTO", None)]
        [True, False, 'auto', False]
        >>> midnight_mode("sometimes")
        Traceback (most recent call last):
            ...
        ValueError: midnight_is_unknown_time must be true, false or auto, not 'sometimes'
    """
    if value is None or isinstance(value, bool):
        return bool(value)
    text = str(value).strip().lower()
    if text in {"auto", "true", "false"}:
        return {"true": True, "false": False}.get(text, "auto")
    raise ValueError(
        f"midnight_is_unknown_time must be true, false or auto, not {value!r}"
    )


def datetime_columns(schema: pl.Schema) -> list[str]:
    """The `*_datetime` columns a source may fill with midnight: datetimes, or text (CSV extension columns)."""
    return [
        c
        for c, dtype in schema.items()
        if c.endswith("_datetime")
        and (dtype == pl.Utf8 or isinstance(dtype, pl.Datetime))
    ]


def type_column(schema: pl.Schema) -> str | None:
    """The table's `*_type_concept_id` column (the provenance of its rows), if it has one."""
    return next((c for c in schema if c.endswith("_type_concept_id")), None)


def profile_midnights(df: pl.LazyFrame) -> pl.DataFrame:
    """Per `*_datetime` column and type concept: rows with a time, at 00:00:00, and at another whole hour.

    One streaming aggregate over the table's datetime and type columns; profiles of a table's batches add up.

    Examples:
        >>> from datetime import datetime
        >>> df = pl.LazyFrame({
        ...     "x_datetime": [datetime(2020, 1, 1), datetime(2020, 1, 1, 13), datetime(2020, 1, 1, 13, 5), None],
        ...     "x_type_concept_id": [1, 1, 2, 2],
        ... })
        >>> profile_midnights(df).sort("type_concept_id").rows()
        [('x_datetime', 1, 2, 1, 1), ('x_datetime', 2, 1, 0, 0)]
    """
    from .pre_meds_utils import cast_to_datetime

    schema = df.collect_schema()
    columns = datetime_columns(schema)
    out_schema = {
        "column": pl.String,
        "type_concept_id": pl.Int64,
        "rows": pl.Int64,
        "midnight": pl.Int64,
        "other_whole_hours": pl.Int64,
    }
    if not columns:
        return pl.DataFrame(schema=out_schema)
    type_col = type_column(schema)
    key = (pl.col(type_col) if type_col else pl.lit(None)).cast(pl.Int64)
    aggs = []
    for i, c in enumerate(columns):
        t = cast_to_datetime(schema, c)
        midnight = t.dt.time() == pl.time(0)
        whole_hour = t.dt.truncate("1h") == t
        aggs += [
            t.is_not_null().sum().alias(f"{i}rows"),
            midnight.sum().alias(f"{i}midnight"),
            (whole_hour & ~midnight).sum().alias(f"{i}other_whole_hours"),
        ]
    wide = (
        df.group_by(key.alias("type_concept_id")).agg(aggs).collect(engine="streaming")
    )
    return pl.concat(
        [
            wide.select(
                pl.lit(c).alias("column"),
                "type_concept_id",
                *(
                    pl.col(f"{i}{k}").cast(pl.Int64).alias(k)
                    for k in ("rows", "midnight", "other_whole_hours")
                ),
            )
            for i, c in enumerate(columns)
        ]
    ).filter(pl.col("rows") > 0)


def _excess(midnight: int, other_whole_hours: int) -> float:
    """00:00:00 against the mean other whole hour, with one pseudo-count per hour so that a handful of
    midnights and no other whole hours is no evidence."""
    return midnight * 23 / (other_whole_hours + 23)


def decide(
    table: str, profile: pl.DataFrame, type_names: dict[int, str] | None = None
) -> tuple[Rules, list[dict]]:
    """The rules `null_unknown_midnight` applies to `table`, and the decisions behind them, for the record.

    Each column has one decision over all its rows (`type_concept_id` null), used for type concepts with fewer
    than `MIN_GROUP_ROWS` rows, and one per larger type concept.

    Examples:
        >>> profile = pl.DataFrame({
        ...     "column": ["x_datetime"] * 3, "type_concept_id": [1, 2, 3],
        ...     "rows": [5000, 5000, 10], "midnight": [5000, 10, 10], "other_whole_hours": [0, 230, 0],
        ... })
        >>> rules, decisions = decide("x", profile, {1: "EHR billing record"})
        >>> rules
        {'x_datetime': {'default': True, 'types': {1: True, 2: False}}}
        >>> [(d["type_concept_id"], d["midnight_vs_other_hours"], d["unknown"]) for d in decisions]
        [(None, 456.4, True), (1, 5000.0, True), (2, 0.9, False)]
    """
    type_names = type_names or {}
    rules: Rules = {}
    decisions = []
    for column in sorted(profile["column"].unique()):
        groups = profile.filter(pl.col("column") == column)
        totals = groups.select(pl.exclude("column", "type_concept_id").sum())
        judged = [(None, totals.row(0, named=True))] + [
            (g["type_concept_id"], g)
            for g in groups.sort("rows", descending=True).iter_rows(named=True)
            if g["type_concept_id"] is not None and g["rows"] >= MIN_GROUP_ROWS
        ]
        rule: dict[str, Any] = {"default": False, "types": {}}
        for type_id, g in judged:
            excess = _excess(g["midnight"], g["other_whole_hours"])
            unknown = excess >= MIDNIGHT_EXCESS_RATIO
            if type_id is None:
                rule["default"] = unknown
            else:
                rule["types"][type_id] = unknown
            decisions.append(
                {
                    "table": table,
                    "column": column,
                    "type_concept_id": type_id,
                    **(
                        {"type_concept_name": type_names[type_id]}
                        if type_id in type_names
                        else {}
                    ),
                    "rows": g["rows"],
                    "midnight_share": round(g["midnight"] / g["rows"], 4),
                    "midnight_vs_other_hours": round(excess, 1),
                    "unknown": unknown,
                }
            )
        rules[column] = rule
    return rules, decisions


def describe(decision: dict) -> str:
    """One log line for a decision."""
    group = (
        "all rows"
        if decision["type_concept_id"] is None
        else f"type {decision['type_concept_id']}"
        + (
            f" ({decision['type_concept_name']})"
            if "type_concept_name" in decision
            else ""
        )
    )
    verdict = "unknown times" if decision["unknown"] else "kept as real times"
    return (
        f"{decision['table']}.{decision['column']}, {group}: {decision['rows']:,} rows, "
        f"{100 * decision['midnight_share']:.1f}% at 00:00:00, {decision['midnight_vs_other_hours']}x the mean "
        f"other whole hour -> midnights {verdict}"
    )


def unknown_midnight(time: pl.Expr, rule: dict | None, type_col: str | None) -> pl.Expr:
    """Whether `time` is a midnight to treat as unknown under `rule` (None: every midnight)."""
    midnight = time.dt.time() == pl.time(0)
    if rule is None:
        return midnight
    applies = pl.lit(rule["default"])
    types = rule["types"]
    if type_col is not None and types:
        type_id = pl.col(type_col).cast(pl.Int64)
        for value in (True, False):
            ids = [t for t, unknown in types.items() if unknown is value]
            if ids:
                applies = (
                    pl.when(type_id.is_in(ids)).then(pl.lit(value)).otherwise(applies)
                )
    return midnight & applies


def write_decisions(out_dir: Path, decisions: list[dict]) -> None:
    (out_dir / DECISIONS_FILE).write_text(json.dumps(decisions))


def read_decisions(out_dir: Path) -> list[dict] | None:
    fp = out_dir / DECISIONS_FILE
    return json.loads(fp.read_text()) if fp.is_file() else None
