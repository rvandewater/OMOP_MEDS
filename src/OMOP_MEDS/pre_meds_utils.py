from collections.abc import Callable, Iterable, Mapping
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import polars as pl
import polars.selectors as cs
from polars._typing import SelectorType
from typing import Optional
from loguru import logger
from omop_schema.schema.base import OMOPSchemaBase
from omop_schema.utils import get_table_path
from pyarrow import parquet as pq

from . import premeds_cfg
from .pre_meds_data_loader import load_raw_file

ADMISSION_ID = premeds_cfg.admission_id
SUBJECT_ID = premeds_cfg.subject_id
OMOP_TIME_FORMATS: Iterable[str] = ("%Y-%m-%d %H:%M:%S%.f", "%Y-%m-%d")


def sink_parquet_atomic(
    frame: pl.LazyFrame,
    path: Path,
    *,
    row_group_size: int | None = None,
    skip_empty: bool = False,
) -> int:
    """Publish a complete pre-MEDS file and return its row count from the footer."""
    # Resume treats published paths as complete. Keep unfinished files outside Parquet globs.
    with TemporaryDirectory(dir=path.parent, prefix=f".{path.name}.") as staging:
        staged = Path(staging) / "pending"
        frame.sink_parquet(staged, row_group_size=row_group_size)
        rows = pq.ParquetFile(staged).metadata.num_rows
        if rows or not skip_empty:
            staged.replace(path)
    return rows


def parse_time(time: pl.Expr, time_formats: Iterable[str]) -> pl.Expr:
    return pl.coalesce(
        [
            time.str.to_datetime(time_format, strict=False, time_unit="us")
            for time_format in time_formats
        ]
    )


def cast_to_datetime(schema: Any, column: str, move_to_end_of_day: bool = False):
    if schema[column] == pl.Utf8():
        if not move_to_end_of_day:
            return parse_time(pl.col(column), OMOP_TIME_FORMATS)
        else:
            # Try to cast time to a datetime but if only the date is available, then use
            # that date with a timestamp of 23:59:59
            time = pl.col(column)
            time = pl.coalesce(
                time.str.to_datetime(
                    "%Y-%m-%d %H:%M:%S%.f", strict=False, time_unit="us"
                ),
                time.str.to_datetime("%Y-%m-%d", strict=False, time_unit="us")
                .dt.offset_by("1d")
                .dt.offset_by("-1s"),
            )
            return time
    elif schema[column] == pl.Date():
        time = pl.col(column).cast(pl.Datetime(time_unit="us"))
        if move_to_end_of_day:
            time = time.dt.offset_by("1d").dt.offset_by("-1s")
        return time
    elif isinstance(schema[column], pl.Datetime):
        return pl.col(column).cast(pl.Datetime(time_unit="us"))
    else:
        return pl.col(column)


def null_unknown_midnight(
    df: pl.LazyFrame, rules: dict[str, dict] | None = None
) -> pl.LazyFrame:
    """Null every `*_datetime` at exactly 00:00:00, so that the event's date fallback times it instead.

    The OMOP CDM's general conventions fill an unknown time of day with midnight. Left as is, such an event would sort before
    everything else on its date and leak into predictions made earlier that day. Text columns (CSV extension
    columns outside the CDM schema) are parsed first; a date-only text value is a midnight, so it is nulled too.
    With `rules` (`midnight_is_unknown_time: auto`, see `OMOP_MEDS.unknown_times`), only the midnights of the
    columns and type concepts the rules judged unknown are nulled; columns without a rule are kept.

    Examples:
        >>> from datetime import datetime
        >>> df = pl.LazyFrame({
        ...     "x_datetime": [datetime(2020, 1, 1), datetime(2020, 1, 1, 0, 0, 1), None],
        ...     "x_ext_datetime": ["2020-01-01 00:00:00", "2020-01-01 13:00:00", "2020-01-01"],
        ...     "x_date": [datetime(2020, 1, 1).date()] * 3,
        ... })
        >>> null_unknown_midnight(df).collect().to_dict(as_series=False)  # doctest: +NORMALIZE_WHITESPACE
        {'x_datetime': [None, datetime.datetime(2020, 1, 1, 0, 0, 1), None],
         'x_ext_datetime': [None, datetime.datetime(2020, 1, 1, 13, 0), None],
         'x_date': [datetime.date(2020, 1, 1), datetime.date(2020, 1, 1), datetime.date(2020, 1, 1)]}
        >>> df = pl.LazyFrame({
        ...     "x_datetime": [datetime(2020, 1, 1)] * 2, "x_type_concept_id": [1, 2],
        ... })
        >>> rules = {"x_datetime": {"default": False, "types": {1: True}}}
        >>> null_unknown_midnight(df, rules).collect()["x_datetime"].to_list()
        [None, datetime.datetime(2020, 1, 1, 0, 0)]
    """
    from .unknown_times import datetime_columns, type_column, unknown_midnight

    schema = df.collect_schema()
    type_col = type_column(schema)
    nulled = []
    for c in datetime_columns(schema):
        if rules is not None and c not in rules:
            continue
        time = cast_to_datetime(schema, c)
        rule = None if rules is None else rules[c]
        nulled.append(
            pl.when(~unknown_midnight(time, rule, type_col)).then(time).alias(c)
        )
    return df.with_columns(nulled)


#: The tables whose rows are intervals with an end that must not precede the start, by the prefix of their
#: `<prefix>_{start,end}_{date,datetime}` columns.
END_BEFORE_START_TABLES = {"visit_occurrence": "visit", "visit_detail": "visit_detail"}


def _end_before_start(schema: Any, prefix: str) -> tuple[pl.Expr, pl.Expr, pl.Expr]:
    """The start as the spec times it, whether the end time precedes it, and whether the end date does."""
    start = pl.coalesce(
        cast_to_datetime(schema, f"{prefix}_start_datetime"),
        cast_to_datetime(schema, f"{prefix}_start_date"),
    )
    end_time = cast_to_datetime(schema, f"{prefix}_end_datetime")
    end_of_end_date = cast_to_datetime(
        schema, f"{prefix}_end_date", move_to_end_of_day=True
    )
    time_before = (end_time < start).fill_null(False)
    # The end as the spec times it once an end time before the start is nulled still precedes the start: the
    # end date is before the start's.
    end = pl.coalesce(pl.when(~time_before).then(end_time), end_of_end_date)
    date_before = (end < start).fill_null(False).alias("date_before")
    return start, time_before & ~date_before, date_before


def _has_interval_columns(schema: Any, prefix: str) -> bool:
    return all(
        f"{prefix}_{side}_{kind}" in schema
        for side in ("start", "end")
        for kind in ("date", "datetime")
    )


def count_end_before_start(df: pl.LazyFrame, prefix: str) -> tuple[int, int]:
    """The rows of `df` that `correct_end_before_start` changes: (end time before the start, end date before
    the start date). One pass over the four interval columns.

    Examples:
        >>> from datetime import date, datetime
        >>> df = pl.LazyFrame({
        ...     "visit_start_date": [date(2020, 1, 2)] * 3,
        ...     "visit_start_datetime": [datetime(2020, 1, 2, 10)] * 3,
        ...     "visit_end_date": [date(2020, 1, 2), date(2020, 1, 1), date(2020, 1, 3)],
        ...     "visit_end_datetime": [datetime(2020, 1, 2), datetime(2020, 1, 1, 12), datetime(2020, 1, 3, 9)],
        ... })
        >>> count_end_before_start(df, "visit")
        (1, 1)
    """
    schema = df.collect_schema()
    if not _has_interval_columns(schema, prefix):
        return 0, 0
    _, time_before, date_before = _end_before_start(schema, prefix)
    counts = df.select(time_before.sum().alias("time"), date_before.sum()).collect(
        engine="streaming"
    )
    return int(counts.item(0, 0)), int(counts.item(0, 1))


def correct_end_before_start(df: pl.LazyFrame, prefix: str) -> pl.LazyFrame:
    """Keep an interval's end (a visit's, a visit segment's) from preceding its start, which would leak its
    length into every prediction made from the start on.

    The start is the one its event gets: `<prefix>_start_datetime`, else `<prefix>_start_date` at 00:00. Run it
    after `null_unknown_midnight`, so that a start the midnight rules nulled counts as its date. Then:

    - An end time before the start is an unknown time (exports often fill one with 00:00:00 on the start's
      date): `<prefix>_end_datetime` is nulled, so the end falls back to the end of its date (23:59:59), as an
      empty end time does.
    - An end date before the start date leaves no end on or after the start in the row: the end is placed at
      the start, both `<prefix>_end_datetime` and `<prefix>_end_date`, a zero-length interval rather than one
      whose length is made up.

    Other rows, and rows without an end, are unchanged. Tables without the four interval columns are returned
    as they are.

    Examples:
        >>> from datetime import date, datetime
        >>> df = pl.LazyFrame({
        ...     "visit_start_date": [date(2020, 1, 2)] * 5,
        ...     "visit_start_datetime": [datetime(2020, 1, 2, 10)] * 4 + [None],
        ...     "visit_end_date": [date(2020, 1, 2), date(2020, 1, 1), date(2020, 1, 3), None, date(2020, 1, 2)],
        ...     "visit_end_datetime": [
        ...         datetime(2020, 1, 2), datetime(2020, 1, 1, 12), datetime(2020, 1, 3, 9), None, None,
        ...     ],
        ... })
        >>> out = correct_end_before_start(df, "visit").collect()
        >>> out["visit_end_datetime"].to_list()  # doctest: +NORMALIZE_WHITESPACE
        [None, datetime.datetime(2020, 1, 2, 10, 0), datetime.datetime(2020, 1, 3, 9, 0), None, None]
        >>> out["visit_end_date"].to_list()  # doctest: +NORMALIZE_WHITESPACE
        [datetime.date(2020, 1, 2), datetime.date(2020, 1, 2), datetime.date(2020, 1, 3), None,
         datetime.date(2020, 1, 2)]
    """
    schema = df.collect_schema()
    if not _has_interval_columns(schema, prefix):
        return df
    start, time_before, date_before = _end_before_start(schema, prefix)
    end_datetime, end_date = f"{prefix}_end_datetime", f"{prefix}_end_date"
    return df.with_columns(
        pl.when(date_before)
        .then(start)
        .when(~time_before)
        .then(cast_to_datetime(schema, end_datetime))
        .alias(end_datetime),
        pl.when(date_before)
        .then(start.dt.date().cast(schema[end_date]))
        .otherwise(pl.col(end_date))
        .alias(end_date),
    )


def take_datetime_cols(
    df: pl.LazyFrame, datetime_cols: Mapping[str, Iterable[str]]
) -> pl.LazyFrame:
    """Replace each CDM `*_datetime` of `datetime_cols` by the first non-null of its listed columns, then its own
    value: a table block's `start_datetime_cols` and `end_datetime_cols` (`OMOP_MEDS.omop_versions.datetime_cols`).

    Where a listed column gives the time, the row's `*_date` becomes that time's date, so that the date fallbacks
    and `correct_end_before_start` see the date of the time used. Run it after `null_unknown_midnight`, so an
    unknown midnight of a listed column or of the CDM one passes to the next, and before
    `correct_end_before_start`, so an end before its start is corrected whichever columns they come from. Listed
    columns the table lacks are skipped.

    Examples:
        >>> from datetime import date, datetime
        >>> df = pl.LazyFrame({
        ...     "visit_start_date": [date(2020, 1, 2)] * 3,
        ...     "visit_start_datetime": [None, datetime(2020, 1, 2, 9), None],
        ...     "xtn_in_datetime": ["2020-01-01 23:10:00", None, None],
        ... })
        >>> out = take_datetime_cols(df, {"visit_start_datetime": ["xtn_in_datetime", "xtn_absent_datetime"]})
        >>> out.collect().drop("xtn_in_datetime").rows()  # doctest: +NORMALIZE_WHITESPACE
        [(datetime.date(2020, 1, 1), datetime.datetime(2020, 1, 1, 23, 10)),
         (datetime.date(2020, 1, 2), datetime.datetime(2020, 1, 2, 9, 0)),
         (datetime.date(2020, 1, 2), None)]
    """
    schema = df.collect_schema()
    exprs = []
    for target, listed in datetime_cols.items():
        present = [c for c in listed if c in schema]
        if not present:
            continue
        listed_time = pl.coalesce([cast_to_datetime(schema, c) for c in present])
        own = [cast_to_datetime(schema, target)] if target in schema else []
        exprs.append(pl.coalesce(listed_time, *own).alias(target))
        date_col = target.removesuffix("_datetime") + "_date"
        if date_col in schema:
            exprs.append(
                pl.when(listed_time.is_not_null())
                .then(listed_time.dt.date().cast(schema[date_col]))
                .otherwise(pl.col(date_col))
                .alias(date_col)
            )
    return df.with_columns(exprs)


def _milestones_before_start(
    schema: Any, start_datetime: str, milestones: Iterable[str], start_of_day: bool
) -> dict[str, pl.Expr]:
    """Per listed milestone the table has, whether it precedes the row's start as its event is timed:
    `start_datetime`, else its `*_date` at 00:00 (`start_of_day`) or at 23:59:59."""
    start_date = start_datetime.removesuffix("_datetime") + "_date"
    parts = [
        cast_to_datetime(
            schema, c, move_to_end_of_day=c == start_date and not start_of_day
        )
        for c in (start_datetime, start_date)
        if c in schema
    ]
    start = pl.coalesce(parts) if parts else pl.lit(None, pl.Datetime("us"))
    return {
        c: (cast_to_datetime(schema, c) < start).fill_null(False)
        for c in milestones
        if c in schema
    }


def count_milestones_before_start(
    df: pl.LazyFrame, start_datetime: str, milestones: Iterable[str], start_of_day: bool
) -> dict[str, int]:
    """Per listed milestone, the rows of `df` whose milestone `null_milestones_before_start` nulls. One pass."""
    before = _milestones_before_start(
        df.collect_schema(), start_datetime, milestones, start_of_day
    )
    if not before:
        return {}
    counts = df.select(b.sum().alias(c) for c, b in before.items()).collect(
        engine="streaming"
    )
    return {c: int(counts.item(0, c)) for c in before}


def null_milestones_before_start(
    df: pl.LazyFrame, start_datetime: str, milestones: Iterable[str], start_of_day: bool
) -> pl.LazyFrame:
    """Null each milestone (a table block's `milestone_datetime_cols`) that precedes its row's start, so that a site
    spec emitting it as an event of its own cannot reveal an outcome (a discharge, a stay's length) before the row
    starts. Such a time is a data error, treated as unknown: the milestone gives no event.

    The start is the one its event gets: `start_datetime`, else its date at 00:00 for visits and visit segments
    (`start_of_day`), at 23:59:59 for other tables. Run it after `null_unknown_midnight`, `take_datetime_cols` and
    `correct_end_before_start`, so that it compares with the final start. A milestone after the row's end is kept:
    later is no leak. Milestones are returned as datetimes; listed columns the table lacks are skipped.

    Examples:
        >>> from datetime import date, datetime
        >>> df = pl.LazyFrame({
        ...     "visit_start_date": [date(2020, 1, 2)] * 4,
        ...     "visit_start_datetime": [datetime(2020, 1, 2, 10)] * 3 + [None],
        ...     "xtn_out_datetime": ["2020-01-02 09:00:00", "2020-01-02 10:00:00", None, "2020-01-02 01:00:00"],
        ... })
        >>> args = ("visit_start_datetime", ["xtn_out_datetime"], True)
        >>> count_milestones_before_start(df, *args)
        {'xtn_out_datetime': 1}
        >>> null_milestones_before_start(df, *args).collect()["xtn_out_datetime"].to_list()
        [None, datetime.datetime(2020, 1, 2, 10, 0), None, datetime.datetime(2020, 1, 2, 1, 0)]
    """
    schema = df.collect_schema()
    before = _milestones_before_start(schema, start_datetime, milestones, start_of_day)
    return df.with_columns(
        pl.when(~b).then(cast_to_datetime(schema, c)).alias(c)
        for c, b in before.items()
    )


def datetime_sources(
    df: pl.LazyFrame,
    datetime_cols: Mapping[str, Iterable[str]],
    prefix: str | None = None,
) -> pl.LazyFrame:
    """Add `<target>_source` for each CDM `*_datetime` of `datetime_cols`: where the time its event gets came from.

    That is the listed column that gave it, the CDM column itself, or `date` (no time: the date fallback, a
    midnight `null_unknown_midnight` nulled included); null without a date either. With the `prefix` of an
    `END_BEFORE_START_TABLES` table, both `<prefix>_start_datetime_source` and `<prefix>_end_datetime_source` are
    added, and the end's tells what `correct_end_before_start` will do: `end_of_date` for an end time before the
    start (treated as unknown), `moved_to_start` for an end date before the start date. Run it after
    `take_datetime_cols` and right before `correct_end_before_start`, so it describes the final times.

    Examples:
        >>> from datetime import date, datetime
        >>> df = pl.LazyFrame({
        ...     "visit_start_date": [date(2020, 1, 2)] * 4,
        ...     "visit_start_datetime": [datetime(2020, 1, 2, 9), datetime(2020, 1, 2, 9), None, None],
        ...     "visit_end_date": [date(2020, 1, 3), date(2020, 1, 2), date(2020, 1, 1), None],
        ...     "visit_end_datetime": [None, datetime(2020, 1, 2, 8), None, None],
        ...     "xtn_in_datetime": [datetime(2020, 1, 2, 9), None, None, None],
        ... })
        >>> out = datetime_sources(df, {"visit_start_datetime": ["xtn_in_datetime"]}, "visit").collect()
        >>> out.select("visit_start_datetime_source", "visit_end_datetime_source").rows()
        [('xtn_in_datetime', 'date'), ('visit_start_datetime', 'end_of_date'), ('date', 'moved_to_start'), ('date', None)]
    """
    schema = df.collect_schema()
    targets = {t: list(c) for t, c in datetime_cols.items()}
    if prefix is not None:
        for side in ("start", "end"):
            targets.setdefault(f"{prefix}_{side}_datetime", [])
    exprs = []
    for target, listed in targets.items():
        date_col = target.removesuffix("_datetime") + "_date"
        candidates = [c for c in listed if c in schema]
        if target in schema:
            candidates.append(target)
        source = pl.lit(None, pl.String)
        if date_col in schema:
            source = pl.when(pl.col(date_col).is_not_null()).then(pl.lit("date"))
        for c in reversed(candidates):
            source = (
                pl.when(cast_to_datetime(schema, c).is_not_null())
                .then(pl.lit(c))
                .otherwise(source)
            )
        if prefix is not None and target == f"{prefix}_end_datetime":
            if _has_interval_columns(schema, prefix):
                _, time_before, date_before = _end_before_start(schema, prefix)
                source = (
                    pl.when(date_before)
                    .then(pl.lit("moved_to_start"))
                    .when(time_before)
                    .then(pl.lit("end_of_date"))
                    .otherwise(source)
                )
        exprs.append(source.cast(pl.String).alias(f"{target}_source"))
    return df.with_columns(exprs)


#: Values known only when their row's interval ends, by table: (the prefix of the table's
#: `<prefix>_{start,end}_{date,datetime}` columns, the value's column). `split_value_at_end` gives each table
#: `<value>_at_start` and `<value>_at_end`, which its start and end events read.
VALUE_AT_END_TABLES = {"device_exposure": ("device_exposure", "quantity")}


def split_value_at_end(df: pl.LazyFrame, prefix: str, value: str) -> pl.LazyFrame:
    """Put a value known only when its interval ends on the interval's end event, and on its start only when the
    interval has no later end.

    A device exposure's `quantity`, "the number of individual devices used in the exposure", is known only once the
    exposure is over: on the `//start` event of an exposure that lasts, it would tell a model how many devices are
    still to come (temporal leakage). Adds two columns:

    - `<value>_at_end`: the value, for an interval whose end is after its start.
    - `<value>_at_start`: the value, for an interval without an end, or whose end is not after its start (a
      zero-length or inverted interval, whose start is the only meaningful event).

    The start and end are compared as their events are timed: `<prefix>_<side>_datetime`, else
    `<prefix>_<side>_date` at 23:59:59. Run it after every step that changes those times (the midnight rules,
    `billing_leak_guard`). Each row's value is on exactly one of the two columns; without the value's column,
    both are null.

    Examples:
        >>> from datetime import date, datetime
        >>> df = pl.LazyFrame({
        ...     "x_start_date": [date(2020, 1, 2)] * 6,
        ...     "x_start_datetime": [datetime(2020, 1, 2, 10)] * 5 + [None],
        ...     "x_end_date": [date(2020, 1, 3), None, date(2020, 1, 2), date(2020, 1, 2), date(2020, 1, 2),
        ...                    date(2020, 1, 2)],
        ...     "x_end_datetime": [datetime(2020, 1, 3, 9), None, datetime(2020, 1, 2, 10), datetime(2020, 1, 2, 8),
        ...                        None, None],
        ...     "quantity": [1, 2, 3, 4, 5, 6],
        ... })
        >>> out = split_value_at_end(df, "x", "quantity").collect()
        >>> out["quantity_at_start"].to_list(), out["quantity_at_end"].to_list()
        ([None, 2, 3, 4, None, 6], [1, None, None, None, 5, None])
    """
    schema = df.collect_schema()
    at_start, at_end = f"{value}_at_start", f"{value}_at_end"
    if value not in schema:
        return df.with_columns(
            pl.lit(None, pl.Float64).alias(at_start),
            pl.lit(None, pl.Float64).alias(at_end),
        )
    start, end = (
        build_preferred_event_datetime(
            schema, f"{prefix}_{side}_datetime", f"{prefix}_{side}_date"
        )
        for side in ("start", "end")
    )
    # A missing start (the CDM requires one) cannot be compared: the value goes with the end, if there is one.
    on_end = (end > start).fill_null(start.is_null() & end.is_not_null())
    return df.with_columns(
        pl.when(~on_end).then(pl.col(value)).alias(at_start),
        pl.when(on_end).then(pl.col(value)).alias(at_end),
    )


def build_preferred_event_datetime(
    schema: Any,
    primary_datetime_col: Optional[str] = None,
    primary_date_col: Optional[str] = None,
    override_datetime_col: Optional[str] = None,
    override_date_col: Optional[str] = None,
    use_override_if_later: bool = True,
    output_col: str = "preferred_time",
) -> pl.Expr:
    """Construct a Polars expression that resolves a single canonical event timestamp
    from up to two date/datetime column pairs (a *primary* pair and an optional
    *override* pair). We hereby try to get the most accurate (non-temporal-leakage) timestamp.

    Resolution order
    ----------------
    1. ``primary_datetime_col`` is used when present and non-null.
    2. ``primary_date_col`` is the fallback; it is promoted to **end-of-day**
       (23:59:59) so that comparisons with full datetimes remain sensible.
    3. If ``use_override_if_later=True`` *and* the resolved override timestamp
       is strictly **greater than** the primary timestamp, the override wins.
       This is generally seen as a "last edit date".
    4. If no resolvable column is found in the schema, a null ``output_col``
       expression is returned.

    All casts go through ``cast_to_datetime`` so string / ``pl.Date`` /
    ``pl.Datetime`` column types are all handled uniformly.

    Parameters
    ----------
    schema:
        Mapping-like schema (e.g. from ``df.collect_schema()``) used to detect
        which columns are actually present in the table.
    primary_datetime_col:
        Preferred full-timestamp column.  ``None`` means "not configured".
    primary_date_col:
        Date-only fallback column.  ``None`` means "not configured".
    override_datetime_col:
        Override full-timestamp column (e.g. ``xtn_note_last_edit_datetime``).
    override_date_col:
        Override date-only column (e.g. ``xtn_note_last_edit_date``).
    use_override_if_later:
        When ``True``, replace the primary timestamp with the override when the
        override is non-null **and strictly later**.
    output_col:
        Alias for the resulting expression.  Defaults to ``"time"`` to match
        the MEDS event schema convention.

    Returns
    -------
    pl.Expr
        A lazy Polars expression aliased as ``output_col``.
    """
    # ── 1. Build primary timestamp ──────────────────────────────────────────
    primary_ts: Optional[pl.Expr] = None

    if primary_datetime_col and primary_datetime_col in schema:
        primary_ts = cast_to_datetime(
            schema, primary_datetime_col, move_to_end_of_day=False
        )

    if primary_date_col and primary_date_col in schema:
        date_ts = cast_to_datetime(schema, primary_date_col, move_to_end_of_day=True)
        primary_ts = date_ts if primary_ts is None else pl.coalesce(primary_ts, date_ts)

    # ── 2. No override configured or not requested ──────────────────────────
    if not use_override_if_later:
        if primary_ts is None:
            return pl.lit(None).cast(pl.Datetime("us")).alias(output_col)
        return primary_ts.alias(output_col)

    # ── 3. Build override timestamp ─────────────────────────────────────────
    override_ts: Optional[pl.Expr] = None

    if override_datetime_col and override_datetime_col in schema:
        override_ts = cast_to_datetime(
            schema, override_datetime_col, move_to_end_of_day=False
        )

    if override_date_col and override_date_col in schema:
        ov_date_ts = cast_to_datetime(
            schema, override_date_col, move_to_end_of_day=True
        )
        override_ts = (
            ov_date_ts if override_ts is None else pl.coalesce(override_ts, ov_date_ts)
        )

    # ── 4. Merge: pick override only when non-null AND strictly later ────────
    if override_ts is None:
        if primary_ts is None:
            return pl.lit(None).cast(pl.Datetime("us")).alias(output_col)
        return primary_ts.alias(output_col)

    if primary_ts is None:
        return override_ts.alias(output_col)

    return (
        pl.when(override_ts.is_not_null() & (override_ts > primary_ts))
        .then(override_ts)
        .otherwise(primary_ts)
        .alias(output_col)
    )


#: The OMOP standard gender concepts written as words in the `GENDER//` code; any other concept stays its id.
GENDER_CONCEPT_NAMES = {8507: "Male", 8532: "Female"}


def gender_code(
    person_schema: pl.Schema, prefer_source: bool = False
) -> pl.Expr | None:
    """The `gender` value of each person, from which `event_configs.yaml` builds the `GENDER//<gender>` code.

    OMOP requires the standard `gender_concept_id`; `gender_source_concept_id` is optional and 0 when the source
    has no concept for it (the MIMIC-IV OMOP demo leaves it 0 for every person). As for the event tables, the
    standard concept is used unless `prefer_source` is set, and per person the other column is used when the
    preferred one is null or 0. When both are null or 0, the preferred column's value is kept (0 stays `"0"`).
    8507 becomes `Male`, 8532 `Female` and any other concept its id as text. Returns None when the person table
    has neither column, which leaves the gender null.

    Examples:
    >>> persons = pl.DataFrame({
    ...     "gender_concept_id": [8507, 0, 8507, 0, None],
    ...     "gender_source_concept_id": [0, 8532, 8532, 0, None],
    ... })
    >>> persons.select(gender_code(persons.schema))["gender_concept_id"].to_list()
    ['Male', 'Female', 'Male', '0', None]
    >>> persons.select(gender_code(persons.schema, prefer_source=True))["gender_source_concept_id"].to_list()
    ['Male', 'Female', 'Female', '0', None]
    >>> only_source = pl.DataFrame({"gender_source_concept_id": [8532, 4214687]})
    >>> only_source.select(gender_code(only_source.schema)).to_series().to_list()
    ['Female', '4214687']
    >>> gender_code(pl.Schema({"person_id": pl.Int64})) is None
    True
    """
    order = ("gender_concept_id", "gender_source_concept_id")
    columns = [
        c for c in (order[::-1] if prefer_source else order) if c in person_schema
    ]
    if not columns:
        return None
    concept_ids = [pl.col(c).cast(pl.Int64, strict=False) for c in columns]
    # The first concept that is neither null nor 0, else the preferred column as it is.
    concept_id = pl.coalesce(*[c.replace(0, None) for c in concept_ids], *concept_ids)
    return concept_id.replace_strict(
        GENDER_CONCEPT_NAMES,
        default=concept_id.cast(pl.String),
        return_dtype=pl.String,
    )


_U64_MASK = (1 << 64) - 1
#: splitmix64's increment (the golden ratio as a 64-bit fraction) and its finalizer's constants.
_SPLITMIX64_GAMMA = 0x9E3779B97F4A7C15
_SPLITMIX64_MULTIPLIERS = (0xBF58476D1CE4E5B9, 0x94D049BB133111EB)
_SPLITMIX64_SHIFTS = (30, 27, 31)


def splitmix64_mix(x: int) -> int:
    """splitmix64's finalizer on a 64-bit unsigned integer: a bijection on 64-bit values.

    The reference for `subject_sample_hash`, in plain Python. With the state 0, splitmix64's first output is
    `splitmix64_mix(0 + gamma)`, the published 0xE220A8397B1DCDAF.

    Examples:
        >>> hex(splitmix64_mix(_SPLITMIX64_GAMMA))
        '0xe220a8397b1dcdaf'
    """
    s1, s2, s3 = _SPLITMIX64_SHIFTS
    m1, m2 = _SPLITMIX64_MULTIPLIERS
    x &= _U64_MASK
    x = ((x ^ (x >> s1)) * m1) & _U64_MASK
    x = ((x ^ (x >> s2)) * m2) & _U64_MASK
    return x ^ (x >> s3)


def subject_sample_key(seed: int) -> int:
    """The 64-bit key that `limit_subjects_seed` adds to every person_id before hashing (`subject_sample_hash`):
    splitmix64's first output from the state `seed` (taken modulo 2**64, so a negative seed works too).
    """
    return splitmix64_mix((seed + _SPLITMIX64_GAMMA) & _U64_MASK)


def subject_sample_hash(subject_id: pl.Expr, seed: int) -> pl.Expr:
    """A stable 64-bit hash of `(subject_id, seed)`: `splitmix64_mix(subject_id + subject_sample_key(seed))`, as a
    `UInt64` expression.

    `limit_subjects` keeps the persons with the lowest hash, a uniform random sample that `seed` determines. It is
    built from wrapping `UInt64` multiplication, addition, xor and division by powers of two only, so it gives the
    same value on every machine, thread count and Polars version (unlike `pl.Expr.hash`, which Polars may change
    between versions). The id is cast to `Int64` and reinterpreted as `UInt64`, so negative and large ids are
    hashed too; for a fixed seed the hash is a bijection on 64-bit ids, so distinct ids never tie. A null id gives
    null.

    Examples:
        >>> ids = pl.DataFrame({"person_id": [0, 1, -1, None]})
        >>> ids.select(subject_sample_hash(pl.col("person_id"), 0)).to_series().to_list()
        [5197578548964807871, 16899028431761561291, 11385487063155714807, None]
        >>> ids.select(subject_sample_hash(pl.col("person_id"), 42)).to_series().to_list()
        [12870963724712631011, 12274428000360223401, 14312216795054535368, None]
    """

    def u64(value: int) -> pl.Expr:
        return pl.lit(value, dtype=pl.UInt64)

    def xorshift(x: pl.Expr, shift: int) -> pl.Expr:
        # x >> shift, by floor division: unsigned, so it is the same.
        return x ^ (x // u64(1 << shift))

    s1, s2, s3 = _SPLITMIX64_SHIFTS
    m1, m2 = _SPLITMIX64_MULTIPLIERS
    x = subject_id.cast(pl.Int64).reinterpret(signed=False) + u64(
        subject_sample_key(seed)
    )
    x = xorshift(x, s1) * u64(m1)
    x = xorshift(x, s2) * u64(m2)
    return xorshift(x, s3)


def limit_persons(
    person_df: pl.LazyFrame, limit: int, seed: int | None = 0
) -> pl.LazyFrame:
    """The rows of `limit` persons of `person_df` (`limit_subjects`); every row with `limit` 0 or less.

    With an int `seed` (`limit_subjects_seed`), the persons are a uniform random sample: the `limit` distinct
    non-null `person_id`s with the lowest `subject_sample_hash`. The same input, limit and seed give the same
    persons, whatever the row order, and the persons of a smaller limit are among those of a larger one. With
    `seed=None`, the first `limit` rows in file order are kept, as up to 0.7.1 (an unrepresentative subset when
    the export is sorted, e.g. by the persons' first record). The selection stays lazy: it streams the person ids
    once and keeps only the `limit` lowest hashes.
    """
    if limit <= 0:
        return person_df
    if seed is None:
        return person_df.limit(limit)
    if isinstance(seed, bool) or not isinstance(seed, int):
        raise ValueError(
            f"limit_subjects_seed must be an integer or null, not {seed!r} ({type(seed).__name__})."
        )
    sample = (
        person_df.select(SUBJECT_ID)
        .drop_nulls()
        .unique()
        .with_columns(_sample_hash=subject_sample_hash(pl.col(SUBJECT_ID), seed))
        .bottom_k(limit, by="_sample_hash")
        .select(SUBJECT_ID)
    )
    return person_df.join(sample, on=SUBJECT_ID, how="semi")


def get_patient_link(
    person_df: pl.LazyFrame,
    death_df: pl.LazyFrame,
    visit_df: pl.LazyFrame | None,
    schema_loader: OMOPSchemaBase,
    limit: int = 0,
    join_on_visit: bool = True,
    prefer_source: bool = False,
    limit_seed: int | None = 0,
) -> pl.LazyFrame:
    """
    Process the persons table and death table to get an accurate birth and death datetime.
    Will produce a table of the subjects that will be included in the MEDS cohort.

    The output of this process is ultimately converted to events via the `patient` key in the
    `configs/event_configs.yaml` file.
        Args:
        person_df: A Polars LazyFrame containing person data.
        death_df: A Polars LazyFrame containing death data.
        visit_df: A Polars LazyFrame containing visit data, or None when the input has no visit_occurrence table
            (only with `join_on_visit=False`).
        schema_loader: An instance of OMOPSchemaBase to load the schema.
        limit: Keep only this many persons (`limit_subjects`; 0: all), chosen by `limit_persons`.
        join_on_visit: Whether to join the visit table with the person table or not.
        prefer_source: Build the gender from `gender_source_concept_id` first instead of the standard
            `gender_concept_id` (see `gender_code`).
        limit_seed: With `limit`, the seed of the persons' random sample (`limit_subjects_seed`), or None for
            the first `limit` rows in file order (see `limit_persons`).

    Returns:
        A Polars LazyFrame with the processed patient data, including date of birth, date of death and gender.

    Examples:
    >>> import polars as pl
    >>> from datetime import datetime
    >>> from omop_schema.utils import get_schema_loader
    >>> person_data = {
    ...     "person_id": [1, 2],
    ...     "year_of_birth": [1980, 1990],
    ...     "month_of_birth": [1, 2],
    ...     "day_of_birth": [1, 2],
    ...     "birth_datetime": [None, None]
    ... }
    >>> death_data = {
    ...     "person_id": [1, 2],
    ...     "death_date": ["2020-01-01", "2021-03-04"],
    ...     "death_datetime": ["2020-01-01 08:30:00", None]
    ... }
    >>> person_df = pl.DataFrame(person_data).lazy()
    >>> death_df = pl.DataFrame(death_data).lazy()
    >>> visit_df = pl.DataFrame({"person_id": [1, 2]}).lazy()
    >>> schema_loader = get_schema_loader(5.3)
    >>> result = get_patient_link(person_df, death_df, visit_df, schema_loader)
    >>> result.collect().sort("person_id").select("person_id", "date_of_death").rows()
    [(1, datetime.datetime(2020, 1, 1, 8, 30)), (2, datetime.datetime(2021, 3, 4, 23, 59, 59))]
    """
    person_schema = person_df.collect_schema()

    if visit_df is None:
        if join_on_visit:
            raise ValueError(
                "join_on_visit=True needs a visit_occurrence table (visit_df)."
            )
    elif join_on_visit:
        # Keep only the persons that are in the visit table
        person_df = person_df.join(
            visit_df.select(SUBJECT_ID), on=SUBJECT_ID, how="semi"
        )
    else:
        person_df_ids = person_df.join(
            visit_df.select(SUBJECT_ID), on=SUBJECT_ID, how="anti"
        )
        logger.warning(
            f"We will not require a visit per patient."
            f"Found {person_df_ids.count().collect()[0, 0]} persons without visits."
        )
    gender = gender_code(person_schema, prefer_source=prefer_source)
    if limit > 0:
        if limit_seed is None:
            logger.info(
                f"Limiting the number of persons to the first {limit} rows of person (limit_subjects_seed=null)."
            )
        else:
            logger.info(
                f"Limiting the number of persons to a random sample of {limit} (limit_subjects_seed={limit_seed})."
            )
        person_df = limit_persons(person_df, limit, limit_seed)
    date_parsing = pl.datetime(
        pl.col("year_of_birth").replace(0, 1800).fill_null(1900),
        pl.col("month_of_birth").replace(0, 1).fill_null(1),
        pl.col("day_of_birth").replace(0, 1).fill_null(1),
        time_unit="us",
    )
    if "birth_datetime" in person_schema:
        date_of_birth = (
            pl.when(pl.col("birth_datetime").is_not_null())
            .then(cast_to_datetime(person_df.collect_schema(), "birth_datetime"))
            .otherwise(date_parsing)
        )
    else:
        date_of_birth = date_parsing

    if death_df is None:
        death_schema = schema_loader.get_polars_schema("death")
        death_df = (
            pl.DataFrame(
                data=[],
                schema=death_schema,
            )
        ).lazy()
    # OMOP requires death_date but not death_datetime: without a datetime, a death is timed at the end of its date,
    # like every other event (see event_configs.yaml).
    date_of_death = build_preferred_event_datetime(
        death_df.collect_schema(),
        primary_datetime_col="death_datetime",
        primary_date_col="death_date",
        output_col="date_of_death",
    )

    person_df = person_df.with_columns(gender=gender)
    return (
        person_df.sort(by=date_of_birth)
        .group_by(SUBJECT_ID)
        .first()
        .join(death_df, on=SUBJECT_ID, how="left")  # Use renamed column
        .select(
            pl.col(SUBJECT_ID),
            date_of_birth.alias("date_of_birth"),
            date_of_death.alias("date_of_death"),
            pl.col("gender"),
            pl.col("death_type_concept_id").cast(pl.Int64, strict=False)
            if "death_type_concept_id" in death_df.collect_schema()
            else pl.lit(None, pl.Int64).alias("death_type_concept_id"),
        )
        .with_columns(table_name=pl.lit("person"))
        .collect()
        .lazy()
    )  # We get parquet sink error if we don't collect here


#: The column of `count_source_values` and of the frequent source values `join_concept` reads.
SOURCE_VALUE = "source_value"


def source_value_vocabulary(table_name: str) -> str:
    """The vocabulary of the codes `source_value_fallback` builds from the source values of `table_name`.

    Examples:
        >>> source_value_vocabulary("procedure_occurrence")
        'OMOP_procedure_occurrence_SOURCE'
    """
    return f"OMOP_{table_name}_SOURCE"


def source_value_text(columns: Iterable[str], schema: Mapping[str, Any]) -> pl.Expr:
    """The first of the `*_source_value` `columns` (of those in `schema`) with text, as a code component.

    Runs of whitespace (newlines and tabs too) become one space and runs of `/` one `/`, and spaces and slashes at
    either end are removed: the text can then neither hold the `//` that separates the parts of a code nor make
    one with its neighbours, so `OMOP_<table>_SOURCE//<text>//start` keeps its structure. Null when no column has
    text left.

    Examples:
        >>> df = pl.DataFrame({"a": ["  99213 ", "A//B/", " /// ", None, "x\\n y"], "b": [None, None, "kept", "b", None]})
        >>> df.select(source_value_text(["a", "b", "missing"], df.schema))["a"].to_list()
        ['99213', 'A/B', 'kept', 'b', 'x y']
    """
    texts = [
        pl.col(c)
        .cast(pl.String)
        .str.replace_all(r"\s+", " ")
        .str.replace_all(r"/{2,}", "/")
        .str.strip_chars(" /")
        for c in columns
        if c in schema
    ]
    if not texts:
        return pl.lit(None, pl.String)
    return pl.coalesce(pl.when(t != "").then(t) for t in texts)


def without_concept(
    reference_cols: Iterable[str], schema: Mapping[str, Any]
) -> pl.Expr:
    """Whether a row has no concept at all: each of its `reference_cols` is 0 or null (or missing from `schema`).

    These are the rows `determine_concept_id` leaves without a code, which `OMOP_<table>//UNK` or, with
    `source_value_fallback`, their source value codes. A concept ID missing from the `concept` table is no such
    row: it keeps its ID in `OMOP_<table>//<column>:<id>`.

    Examples:
        >>> df = pl.DataFrame({"c": [0, None, 5, 0], "s": [None, 0, 0, 7]})
        >>> df.select(without_concept(["c", "s", "missing"], df.schema))["c"].to_list()
        [True, True, False, False]
    """
    present = [c for c in reference_cols if c in schema]
    if not present:
        return pl.lit(True)
    return pl.all_horizontal(
        pl.col(c).cast(pl.Int64, strict=False).fill_null(0) == 0 for c in present
    )


def count_source_values(
    df: pl.LazyFrame, reference_cols: Iterable[str], source_value_cols: Iterable[str]
) -> pl.LazyFrame:
    """Per source value (`source_value_text`) of the rows of `df` without a concept (`without_concept`), how many
    rows have it: the columns `SOURCE_VALUE` and `rows`. Only the rows that would fall back are counted, so `rows`
    is the number of events its code would get.

    Examples:
        >>> df = pl.LazyFrame({"c": [0, 0, 0, 5, 0], "v": ["a ", "a", "b", "a", " "]})
        >>> count_source_values(df, ["c"], ["v"]).sort(SOURCE_VALUE).collect().rows()
        [('a', 2), ('b', 1)]
    """
    schema = df.collect_schema()
    return (
        df.filter(without_concept(reference_cols, schema))
        .select(source_value_text(source_value_cols, schema).alias(SOURCE_VALUE))
        .drop_nulls()
        .group_by(SOURCE_VALUE)
        .agg(pl.len().alias("rows"))
    )


def frequent_source_values(
    batches: Iterable[pl.LazyFrame],
    reference_cols: Iterable[str],
    source_value_cols: Iterable[str],
    min_count: int,
) -> pl.DataFrame:
    """The source values of the rows without a concept that at least `min_count` rows of the whole table have,
    with their `rows`, from the table's `batches` (one table read in parts, as `ShardedTableDataLoader` yields
    it). Each batch is counted in one streaming pass and the counts are summed, so memory grows with the number
    of distinct values, not of rows.

    Examples:
        >>> parts = [pl.LazyFrame({"c": [0, 0], "v": ["a", "b"]}), pl.LazyFrame({"c": [0, 0], "v": ["a", "c"]})]
        >>> frequent_source_values(parts, ["c"], ["v"], 2).rows()
        [('a', 2)]
    """
    reference_cols, source_value_cols = list(reference_cols), list(source_value_cols)
    counts = [
        count_source_values(b, reference_cols, source_value_cols).collect(
            engine="streaming"
        )
        for b in batches
    ]
    schema = {SOURCE_VALUE: pl.String, "rows": pl.UInt32}
    if not counts:
        return pl.DataFrame(schema=schema)
    return (
        pl.concat(counts)
        .group_by(SOURCE_VALUE)
        .agg(pl.col("rows").sum())
        .filter(pl.col("rows") >= min_count)
        .sort(SOURCE_VALUE)
    )


def apply_source_value_fallback(
    df: pl.LazyFrame,
    table_name: str,
    source_value_cols: Iterable[str],
    source_values_fp: Path | None = None,
) -> pl.LazyFrame:
    """Code each row of `df` without a concept (`preferred_concept_name` null, see `determine_concept_id`) by its
    source value: `preferred_vocabulary_name` becomes `OMOP_<table>_SOURCE` and `preferred_concept_name` the text
    of the first of `source_value_cols` that has any (`source_value_text`). `preferred_concept_id` stays null.

    With `source_values_fp`, only the values listed there (`frequent_source_values`, counted over the whole table)
    are used, a missing file allowing none; the other rows keep no concept, so they stay `UNK`. Without it, every
    value is used.

    Examples:
        >>> df = pl.LazyFrame({"preferred_concept_name": ["1", None, None, None],
        ...                    "preferred_vocabulary_name": ["V", None, None, None],
        ...                    "x_source_value": ["s", " a//b ", "  ", None]})
        >>> apply_source_value_fallback(df, "x", ["x_source_value"]).select(
        ...     "preferred_vocabulary_name", "preferred_concept_name").collect().rows()
        [('V', '1'), ('OMOP_x_SOURCE', 'a/b'), (None, None), (None, None)]
    """
    schema = df.collect_schema()
    text = pl.when(pl.col("preferred_concept_name").is_null()).then(
        source_value_text(source_value_cols, schema)
    )
    df = df.with_columns(text.alias("_source_value"))
    if source_values_fp is not None:
        allowed = (
            pl.scan_parquet(source_values_fp)
            if Path(source_values_fp).is_file()
            else pl.LazyFrame(schema={SOURCE_VALUE: pl.String})
        )
        # The values are unique, so the left join keeps the row count.
        df = df.join(
            allowed.select(
                pl.col(SOURCE_VALUE).alias("_source_value"),
                pl.lit(True).alias("_frequent"),
            ),
            on="_source_value",
            how="left",
        ).with_columns(
            pl.when(pl.col("_frequent"))
            .then(pl.col("_source_value"))
            .alias("_source_value")
        )
    use = pl.col("_source_value").is_not_null()
    return df.with_columns(
        pl.when(use)
        .then(pl.lit(source_value_vocabulary(table_name)))
        .otherwise(pl.col("preferred_vocabulary_name"))
        .alias("preferred_vocabulary_name"),
        pl.when(use)
        .then(pl.col("_source_value"))
        .otherwise(pl.col("preferred_concept_name").cast(pl.String))
        .alias("preferred_concept_name"),
    ).drop("_source_value", "_frequent", strict=False)


#: The columns of a source value lookup (`source_value_lookup`): the code a source value matches (`SOURCE_VALUE`),
#: the concept the row gets (after "Maps to"), and whether "Maps to" chose it.
LOOKUP_COLUMNS = {
    SOURCE_VALUE: pl.String,
    "vocabulary_id": pl.String,
    "concept_code": pl.String,
    "concept_id": pl.Int64,
    "mapped": pl.Boolean,
}


def source_value_lookup(
    concept_df: pl.LazyFrame,
    concept_relationship_df: pl.LazyFrame | None,
    vocabularies: Iterable[str],
    prefer_source: bool = False,
) -> pl.DataFrame:
    """The concept codes of `vocabularies` that a source value can be looked up as (`source_value_vocabularies`),
    with the concept a row whose source value is such a code gets (`LOOKUP_COLUMNS`).

    A code is looked up only if exactly one concept of `vocabularies` has it: a code of two concepts (in two of the
    vocabularies, or twice in one) is ambiguous, and left out. The concept is then treated like a source concept:
    unless `prefer_source`, a concept with exactly one "Maps to" target (a valid relationship) that is a standard
    concept in `concept_df` is replaced by that target (`mapped`); with none or several, or without
    `concept_relationship_df`, it is kept. Only the declared vocabularies' concepts and their relationships are read,
    and the result has one row per code of them.

    Examples:
        >>> concept = pl.LazyFrame({
        ...     "concept_id": [1, 2, 3, 4, 5, 6, 10, 11],
        ...     "vocabulary_id": ["SITE", "SITE", "SITE", "SITE", "OTHER", "SITE", "SNOMED", "SNOMED"],
        ...     "concept_code": ["P1", "P2", "P3", "AMB", "AMB", "P4", "S10", "S11"],
        ...     "standard_concept": [None, None, None, None, None, None, "S", "S"],
        ... })
        >>> relationship = pl.LazyFrame({
        ...     "concept_id_1": [1, 3, 3, 6], "concept_id_2": [10, 10, 11, 10],
        ...     "relationship_id": ["Maps to"] * 4, "invalid_reason": [None, None, None, "D"],
        ... })
        >>> source_value_lookup(concept, relationship, ["SITE", "OTHER"]).sort(SOURCE_VALUE).rows()
        [('P1', 'SNOMED', 'S10', 10, True), ('P2', 'SITE', 'P2', 2, False), ('P3', 'SITE', 'P3', 3, False), ('P4', 'SITE', 'P4', 6, False)]
        >>> source_value_lookup(concept, relationship, ["SITE"], prefer_source=True).filter(
        ...     pl.col(SOURCE_VALUE) == "P1").rows()
        [('P1', 'SITE', 'P1', 1, False)]
    """
    vocabularies = list(vocabularies)
    names = concept_df.collect_schema().names()
    concepts = concept_df.select(
        pl.col("concept_id").cast(pl.Int64),
        pl.col("vocabulary_id").cast(pl.String),
        pl.col("concept_code").cast(pl.String),
        (
            pl.col("standard_concept").cast(pl.String) == "S"
            if "standard_concept" in names
            else pl.lit(False)
        ).alias("_standard"),
    )
    matched = (
        concepts.filter(pl.col("vocabulary_id").is_in(vocabularies))
        .unique(["concept_id", "vocabulary_id", "concept_code"])
        .group_by("concept_code")
        .agg(pl.col("concept_id", "vocabulary_id").first(), pl.len().alias("_n"))
        .filter((pl.col("_n") == 1) & pl.col("concept_code").is_not_null())
        .select(
            pl.col("concept_code").alias(SOURCE_VALUE),
            "vocabulary_id",
            "concept_code",
            "concept_id",
        )
        .collect(engine="streaming")
    )
    targets = pl.DataFrame(schema={"concept_id": pl.Int64, "_target": pl.Int64}).lazy()
    if not prefer_source and concept_relationship_df is not None:
        rel = concept_relationship_df
        rel_names = rel.collect_schema().names()
        valid = (
            pl.col("invalid_reason").cast(pl.String).fill_null("") == ""
            if "invalid_reason" in rel_names
            else pl.lit(True)
        )
        targets = (
            rel.filter((pl.col("relationship_id") == "Maps to") & valid)
            .select(
                pl.col("concept_id_1").cast(pl.Int64).alias("concept_id"),
                pl.col("concept_id_2").cast(pl.Int64).alias("_target"),
            )
            .join(matched.lazy().select("concept_id"), on="concept_id", how="semi")
            .group_by("concept_id")
            .agg(pl.col("_target").n_unique().alias("_n"), pl.col("_target").first())
            .filter(pl.col("_n") == 1)
            .join(
                concepts.filter(pl.col("_standard")).select(
                    pl.col("concept_id").alias("_target")
                ),
                on="_target",
                how="semi",
            )
            .select("concept_id", "_target")
        )
    standard = concepts.select(
        pl.col("concept_id").alias("_target"),
        pl.col("vocabulary_id").alias("_target_vocabulary"),
        pl.col("concept_code").alias("_target_code"),
    ).unique("_target")
    mapped = pl.col("_target").is_not_null()
    return (
        matched.lazy()
        .join(targets, on="concept_id", how="left")
        .join(standard, on="_target", how="left")
        .select(
            SOURCE_VALUE,
            pl.when(mapped)
            .then("_target_vocabulary")
            .otherwise("vocabulary_id")
            .alias("vocabulary_id"),
            pl.when(mapped)
            .then("_target_code")
            .otherwise("concept_code")
            .alias("concept_code"),
            pl.when(mapped).then("_target").otherwise("concept_id").alias("concept_id"),
            mapped.alias("mapped"),
        )
        .collect(engine="streaming")
        .cast(LOOKUP_COLUMNS)
    )


def apply_source_value_lookup(
    df: pl.LazyFrame, source_value_cols: Iterable[str], lookup_fp: Path
) -> pl.LazyFrame:
    """Give each row of `df` without a concept (`preferred_concept_name` null) whose source value
    (`source_value_text`) is a code of the lookup at `lookup_fp` (`source_value_lookup`) that concept:
    `preferred_vocabulary_name`, `preferred_concept_name` (its `concept_code`) and `preferred_concept_id`. A row
    with a concept is never changed, and a missing file looks nothing up.

    Examples:
        >>> import tempfile
        >>> df = pl.LazyFrame({"preferred_concept_name": ["C", None, None], "preferred_vocabulary_name": ["V", None, None],
        ...                    "preferred_concept_id": [7, None, None], "x_source_value": ["P1", " P1 ", "p1"]})
        >>> with tempfile.TemporaryDirectory() as d:
        ...     fp = Path(d) / "lookup.parquet"
        ...     pl.DataFrame({SOURCE_VALUE: ["P1"], "vocabulary_id": ["SITE"], "concept_code": ["P1"],
        ...                   "concept_id": [1], "mapped": [False]}).write_parquet(fp)
        ...     apply_source_value_lookup(df, ["x_source_value"], fp).sort("x_source_value").collect().rows()
        [('P1', 'SITE', 1, ' P1 '), ('C', 'V', 7, 'P1'), (None, None, None, 'p1')]
    """
    if not Path(lookup_fp).is_file():
        return df
    schema = df.collect_schema()
    lookup = pl.scan_parquet(lookup_fp).select(
        pl.col(SOURCE_VALUE).alias("_lookup_value"),
        pl.col("vocabulary_id").alias("_lookup_vocabulary"),
        pl.col("concept_code").alias("_lookup_code"),
        pl.col("concept_id").alias("_lookup_concept_id"),
    )
    text = pl.when(pl.col("preferred_concept_name").is_null()).then(
        source_value_text(source_value_cols, schema)
    )
    # The codes are unique, so the left join keeps the row count.
    df = df.with_columns(text.alias("_lookup_value")).join(
        lookup, on="_lookup_value", how="left"
    )
    hit = pl.col("_lookup_code").is_not_null()
    return df.with_columns(
        pl.when(hit)
        .then(pl.col("_lookup_code"))
        .otherwise(pl.col("preferred_concept_name").cast(pl.String))
        .alias("preferred_concept_name"),
        pl.when(hit)
        .then(pl.col("_lookup_vocabulary"))
        .otherwise(pl.col("preferred_vocabulary_name").cast(pl.String))
        .alias("preferred_vocabulary_name"),
        pl.when(hit)
        .then(pl.col("_lookup_concept_id"))
        .otherwise(pl.col("preferred_concept_id").cast(pl.Int64))
        .alias("preferred_concept_id"),
    ).drop("_lookup_value", "_lookup_vocabulary", "_lookup_code", "_lookup_concept_id")


def join_concept(
    table_name: str,
    reference_cols: str | list[str] | None = None,
    output_data_cols: list[str] | None = None,
    concept_cols: list[str] | None = None,
    concept_lookup_cols: dict[str, str] | None = None,
    prefer_source: bool = False,
    source_value_cols: list[str] | None = None,
    source_value_fallback: bool = False,
    source_values_fp: Path | None = None,
    source_value_lookup_fp: Path | None = None,
) -> Callable[[pl.LazyFrame, pl.LazyFrame, pl.LazyFrame], pl.LazyFrame]:
    """Returns the pre-MEDS function of the table `table_name`: it keeps the rows of the persons to convert and
    chooses each row's code from its concepts (`determine_concept_id`; see "How an event's code is chosen" in the
    docs). All args except `table_name` come from the table's block of `configs/pre_MEDS/omop_<version>.yaml`.

    Args:
        table_name: The OMOP table.
        reference_cols: The table's concept ID columns, mapped concept first and source concept last.
        output_data_cols: The table's columns to keep in the pre-MEDS output.
        concept_cols: The `concept` table columns to add to the output.
        concept_lookup_cols: `{<x>_concept_id: concept_code | concept_name | code}`; adds that field of the
            concept as the column `<x>_concept_code` or `<x>_concept_name`, or its code as `<x>_code` and
            `<x>_code_concept_id` (see `join_concept_lookups`).
        prefer_source: If True, prefer the source concept over the mapped concept.
        source_value_cols: the `*_source_value` columns that code a row without any concept when
            `source_value_fallback` is on (see `apply_source_value_fallback`).
        source_value_fallback: code a row without any concept by its source value, `OMOP_<table>_SOURCE//<text>`,
            instead of leaving it to `UNK`.
        source_values_fp: the source values that may be used (`frequent_source_values`); None allows every value.
        source_value_lookup_fp: the codes of the vocabularies declared for the table in `source_value_vocabularies`
            (`source_value_lookup`): a row without any concept whose source value is one gets that concept, before
            and independently of `source_value_fallback` (`apply_source_value_lookup`).
    Returns:
        A function of the raw `table_name` table, the concept table and the persons to keep (`get_patient_link`),
        all `pl.LazyFrame`s.

    Examples:
        >>> from OMOP_MEDS.pre_meds_data_loader import load_raw_file
        >>> from omop_schema.utils import get_schema_loader
        >>> from OMOP_MEDS.pre_meds_utils import  join_concept, get_patient_link
        >>> func = join_concept(
        ...     "observation",
        ...     ["observation_source_concept_id"],
        ...     ["observation_datetime", "observation_type_concept_id", "value_as_number", "value_as_string",
        ...     "value_as_concept_id", "qualifier_concept_id", "unit_concept_id", "visit_occurrence_id",
        ...      "visit_detail_id", "observation_source_value", "observation_source_concept_id"],
        ...     ["vocabulary_id", "concept_code"],
        ...     prefer_source=False,
        ...
        ... )
        >>> schema_loader = get_schema_loader(5.3)
        >>> observation_df = load_raw_file(Path("tests/demo_resources/observation.csv"), schema_loader)
        >>> person_df = load_raw_file(Path("tests/demo_resources/person.csv"), schema_loader)
        >>> death_df = load_raw_file(Path("tests/demo_resources/death.csv"), schema_loader)
        >>> concept_df = load_raw_file(Path("tests/demo_resources/concept.csv"), schema_loader)
        >>> visit_df = load_raw_file(Path("tests/demo_resources/visit_occurrence.csv"), schema_loader)
        >>> patient_link = get_patient_link(person_df, death_df, visit_df, schema_loader)
        >>> processed_df = func(observation_df, concept_df, patient_link)
    """

    if output_data_cols is None:
        output_data_cols = []

    if reference_cols is None:
        reference_cols = []

    if concept_cols is None:
        concept_cols = []

    if isinstance(reference_cols, str):
        reference_cols = [reference_cols]

    concept_lookup_cols = dict(concept_lookup_cols or {})
    base_output_cols = [*output_data_cols, *concept_lookup_names(concept_lookup_cols)]
    base_concept_cols = list(concept_cols)

    def fn(
        df: pl.LazyFrame, concept_df: pl.LazyFrame, person_df: pl.LazyFrame
    ) -> pl.LazyFrame:
        """The table with each row's chosen code (`preferred_*`), for the spec's events of the table."""
        df = df.with_columns(pl.col(SUBJECT_ID).cast(pl.Int64))
        # Keep only the persons that are in the patient table
        df = df.join(person_df, on=SUBJECT_ID, how="semi")
        df = join_concept_lookups(df, concept_df, concept_lookup_cols)
        if len(reference_cols) > 0:
            df = df.with_columns(pl.col(reference_cols).cast(pl.Int64).replace(0, None))
            clean_item = ""
            for item in reference_cols:
                table_names = table_name.split("_")
                clean_item = item
                for part in table_names:
                    clean_item = clean_item.replace(part, "")
                clean_item = clean_item.lstrip("_")
                # Remove the table name prefix
                df = df.join(
                    concept_df,
                    left_on=item,
                    right_on="concept_id",
                    how="left",
                    suffix=f"_{clean_item}",
                )
            # With one reference column, its concept is both the "mapped" and the "source" one.
            source = "" if len(reference_cols) == 1 else f"_{clean_item}"
            # Determine the concept code for the codes
            df = determine_concept_id(
                df,
                original_concept_id_cols=reference_cols,
                mapped_concept_col="concept_code",
                mapped_vocab_col="vocabulary_id",
                source_concept_col=f"concept_code{source}",
                source_vocab_col=f"vocabulary_id{source}",
                # prefer_source reorders a mapped/source pair only, not e.g. note class and type.
                prefer_source=prefer_source
                and reference_cols[-1].endswith("_source_concept_id"),
            )
            if source_value_lookup_fp is not None and source_value_cols:
                df = apply_source_value_lookup(
                    df, source_value_cols, source_value_lookup_fp
                )
            if source_value_fallback and source_value_cols:
                df = apply_source_value_fallback(
                    df, table_name, source_value_cols, source_values_fp
                )
        selected_cols = [*base_output_cols, *base_concept_cols]
        schema_names = set(df.collect_schema().names())

        # Keep order stable while preventing duplicate projection names.
        to_select: list[str] = []
        seen: set[str] = set()
        for col in selected_cols:
            if col in schema_names and col not in seen:
                to_select.append(col)
                seen.add(col)
        to_select.append(SUBJECT_ID)
        if "table_name" in schema_names:
            to_select.append("table_name")
        if "preferred_concept_name" in schema_names:
            to_select.extend(
                [
                    "preferred_concept_name",
                    "preferred_vocabulary_name",
                    "preferred_concept_id",
                ]
            )
            df = df.with_columns(
                pl.col("preferred_vocabulary_name").replace(None, f"OMOP_{table_name}")
            )
        return df.select(to_select)

    return fn


def concept_lookup_names(lookups: dict[str, str]) -> list[str]:
    """The columns `join_concept_lookups` adds: `<x>_concept_id: <field>` adds `<x>_<field>`, and `code` also
    `<x>_code_concept_id`.

    Examples:
        >>> concept_lookup_names({"unit_concept_id": "concept_code", "value_as_concept_id": "concept_name"})
        ['unit_concept_code', 'value_as_concept_name']
        >>> concept_lookup_names({"cause_concept_id": "code"})
        ['cause_code', 'cause_code_concept_id']
    """
    names = []
    for col, field in lookups.items():
        names.append(f"{col.removesuffix('_concept_id')}_{field}")
        if field == "code":
            names.append(f"{names[-1]}_concept_id")
    return names


def join_concept_lookups(
    df: pl.LazyFrame, concept_df: pl.LazyFrame, lookups: dict[str, str]
) -> pl.LazyFrame:
    """Adds the `concept_code`, `concept_name` or `code` of each `*_concept_id` column in `lookups`.

    `concept_code` and `concept_name` are null for a concept ID that is 0, null or not in `concept_df`, and for a
    column missing from `df`, so that event configs can fall back to the source value `<x>_source_value`. A single
    input file need not have every CDM column, so that fallback is added as null when `df` lacks it.

    `code` is the one way a concept becomes a code component, e.g. after a prefix (`DEATH_CAUSE//{$cause_code}`)
    or as an extension column: `<x>_code` is, in this order,

    1. the concept's `vocabulary_id//concept_code`, from the dataset's own concept table (whatever its
       vocabulary, standard status or validity);
    2. else the row's trimmed, non-empty source value as `<x>_source_value//<text>`;
    3. else, for a non-zero ID missing from the concept table, `concept_id//<id>`, so the information is kept
       (as the event codes keep it in `OMOP_<table>//<column>:<id>`);
    4. else null (concept 0, which the CDM uses for "no matching concept", or null).

    `<x>_code_concept_id` is the concept of case 1 (else null); next to a code built only from `<x>_code`, it links
    that code to its concept in `codes.parquet` (`code_concept_links`).

    `concept_id` is the concept table's primary key, so each left join keeps the row count; it reads only the
    columns it adds from `concept_df`.

    Examples:
        >>> df = pl.LazyFrame({"unit_concept_id": [8840, 0, None, 9]})
        >>> concept_df = pl.LazyFrame({"concept_id": [8840], "vocabulary_id": ["UCUM"], "concept_code": ["mg/dL"],
        ...                            "concept_name": ["mg"]})
        >>> out = join_concept_lookups(
        ...     df, concept_df, {"unit_concept_id": "concept_code", "value_as_concept_id": "concept_name"}
        ... ).collect().sort("unit_concept_id", nulls_last=True)
        >>> out["unit_concept_code"].to_list(), out["value_as_concept_name"].null_count()
        ([None, None, 'mg/dL', None], 4)
        >>> out["unit_source_value"].dtype, out["unit_source_value"].null_count()
        (String, 4)

        A `code` from the concept, the source value, the ID of a concept missing from the concept table, or none:

        >>> df = pl.LazyFrame({"i": [1, 2, 3, 4, 5], "route_concept_id": [8840, 0, 9, 9, None],
        ...                    "route_source_value": [None, " oral ", "", None, None]})
        >>> join_concept_lookups(df, concept_df, {"route_concept_id": "code"}).sort("i").select(
        ...     "route_code", "route_code_concept_id").collect().rows()
        [('UCUM//mg/dL', 8840), ('route_source_value//oral', None), ('concept_id//9', None), ('concept_id//9', None), (None, None)]
    """
    schema = df.collect_schema()
    for col, field in lookups.items():
        out = concept_lookup_names({col: field})[0]
        if (source := f"{col.removesuffix('_concept_id')}_source_value") not in schema:
            df = df.with_columns(pl.lit(None, pl.String).alias(source))
        if field == "code":
            value = pl.concat_str("vocabulary_id", "concept_code", separator="//")
            extra = [pl.col("concept_id").cast(pl.Int64).alias(f"{out}_concept_id")]
        else:
            value, extra = pl.col(field).cast(pl.String), []
        right = concept_df.select(
            pl.col("concept_id").cast(pl.Int64).alias("_lookup_id"),
            value.alias(out),
            *extra,
        )
        lookup_id = (
            pl.col(col).cast(pl.Int64).replace(0, None)
            if col in schema
            else pl.lit(None, pl.Int64)
        )
        df = df.with_columns(lookup_id.alias("_lookup_id")).join(
            right, on="_lookup_id", how="left"
        )
        if field == "code":
            text = pl.col(source).cast(pl.String).str.strip_chars()
            df = df.with_columns(
                pl.coalesce(
                    out,
                    pl.when(text != "").then(pl.lit(f"{source}//") + text),
                    pl.lit("concept_id//") + pl.col("_lookup_id").cast(pl.String),
                ).alias(out)
            )
        df = df.drop("_lookup_id")
    return df


def is_placeholder(column: str, values: Iterable[str]) -> pl.Expr:
    """Whether `column`, as text with surrounding whitespace removed, is exactly (case-sensitive) one of the
    placeholder `values` (`placeholder_values`, also trimmed): null where `column` is null."""
    return (
        pl.col(column)
        .cast(pl.String)
        .str.strip_chars()
        .is_in([str(v).strip() for v in values])
    )


def is_placeholder_id(column: str, ids: Iterable[int]) -> pl.Expr:
    """Whether the ID `column` is one of the placeholder `ids` (`placeholder_ids`); false where it is null."""
    return pl.col(column).cast(pl.Int64).is_in([int(i) for i in ids]).fill_null(False)


def null_placeholders(
    df: pl.LazyFrame, columns: Iterable[str], values: Iterable[str]
) -> pl.LazyFrame:
    """Null each value of `columns` that is a placeholder (`is_placeholder`), such as `''` or `No matching concept`
    for a site that sets them in `placeholder_values`: a selection criterion then finds no value rather than a
    category "no value". Columns keep their type; listed columns `df` lacks are skipped. No values: `df` as is.

    Examples:
        >>> df = pl.LazyFrame({"ward": ["ICU", " UNKNOWN ", "", None, "unknown"], "n": [1, 2, 3, 4, 5]})
        >>> args = (["ward", "absent"], ["UNKNOWN", ""])
        >>> count_placeholders(df, *args)
        {'ward': 2}
        >>> null_placeholders(df, *args).collect()["ward"].to_list()
        ['ICU', None, None, None, 'unknown']
        >>> null_placeholders(df, ["n"], []).collect().equals(df.collect())
        True
    """
    values = list(values)
    if not values:
        return df
    names = set(df.collect_schema().names())
    return df.with_columns(
        pl.when(~is_placeholder(c, values)).then(pl.col(c)).alias(c)
        for c in dict.fromkeys(columns)
        if c in names
    )


def count_placeholders(
    df: pl.LazyFrame,
    columns: Iterable[str],
    values: Iterable[str],
    id_column: str | None = None,
    ids: Iterable[int] = (),
) -> dict[str, int]:
    """Per column of `columns` that `df` has, its placeholder values (`null_placeholders`), and under `id_column`
    the rows whose ID is a placeholder (`is_placeholder_id`), if set. One streaming pass; none without values or
    ids."""
    values, ids = list(values), list(ids)
    names = set(df.collect_schema().names())
    exprs = [
        is_placeholder(c, values).sum().alias(c)
        for c in dict.fromkeys(columns)
        if values and c in names
    ]
    if id_column in names and ids:
        exprs.append(is_placeholder_id(id_column, ids).sum().alias(id_column))
    if not exprs:
        return {}
    return {
        c: int(n or 0)
        for c, n in df.select(exprs)
        .collect(engine="streaming")
        .row(0, named=True)
        .items()
    }


#: The columns `provider_specialty_lookup` adds to visits: `visit_specialty` drives the `VISIT_SPECIALTY//...` codes and
#: the extension column, `visit_specialty_concept_id` links those codes to their concept in `codes.parquet`.
SPECIALTY_COLUMNS = {
    "visit_specialty": pl.String,
    "visit_specialty_concept_id": pl.Int64,
}


def provider_specialty_lookup(
    provider_df: pl.LazyFrame,
    concept_df: pl.LazyFrame,
    placeholder_values: Iterable[str] = (),
    placeholder_ids: Iterable[int] = (),
) -> pl.LazyFrame:
    """Each provider's specialty, as `provider_id` and the `SPECIALTY_COLUMNS`.

    OMOP keeps specialty only on the provider (`provider.specialty_concept_id`, "the most common specialty" of the
    provider). It is coded `vocabulary_id//concept_code`; a provider without a specialty concept (null, 0 or not
    in the concept table) falls back to its free-text `specialty_source_value`, coded
    `specialty_source_value//<text>`, and otherwise has none. One row per `provider_id` (the lowest specialty
    concept of duplicated providers), so the join cannot multiply visits.

    Concept 0 ("No matching concept") has a row in a real concept table, so it is nulled before the lookup. A
    `specialty_source_value` or concept code that is one of `placeholder_values` (`is_placeholder`) counts as none,
    and a provider whose ID is one of `placeholder_ids` (a site's dummy provider) has no row, so no specialty.

    Examples:
        >>> provider = pl.LazyFrame({
        ...     "provider_id": [1, 2, 3, 4, 4],
        ...     "specialty_concept_id": [38004456, 0, 0, 0, 38004458],
        ...     "specialty_source_value": ["IM", " Cardiology ", None, "x", None],
        ... })
        >>> concept = pl.LazyFrame({
        ...     "concept_id": [0, 38004456, 38004458], "vocabulary_id": ["None"] + ["Medicare Specialty"] * 2,
        ...     "concept_code": ["No matching concept", "11", "13"],
        ... })
        >>> provider_specialty_lookup(provider, concept).sort("provider_id").collect().rows()
        [(1, 'Medicare Specialty//11', 38004456), (2, 'specialty_source_value//Cardiology', None), (3, None, None), (4, 'Medicare Specialty//13', 38004458)]
        >>> lookup = provider_specialty_lookup(provider, concept, ["Cardiology", "x"], [1])
        >>> lookup.sort("provider_id").collect().rows()
        [(2, None, None), (3, None, None), (4, 'Medicare Specialty//13', 38004458)]
    """
    placeholder_values, placeholder_ids = (
        list(placeholder_values),
        list(placeholder_ids),
    )
    concept_code = pl.concat_str("vocabulary_id", "concept_code", separator="//")
    if placeholder_values:
        concept_code = pl.when(
            ~is_placeholder("concept_code", placeholder_values)
        ).then(concept_code)
    concept = concept_df.select(
        pl.col("concept_id").cast(pl.Int64).alias("visit_specialty_concept_id"),
        concept_code.alias("_concept_code"),
    )
    if placeholder_ids:
        provider_df = provider_df.filter(
            ~is_placeholder_id("provider_id", placeholder_ids)
        )
    if placeholder_values:
        provider_df = null_placeholders(
            provider_df, ["specialty_source_value"], placeholder_values
        )
    source = pl.col("specialty_source_value").cast(pl.String).str.strip_chars()
    return (
        provider_df.select(
            pl.col("provider_id").cast(pl.Int64),
            pl.col("specialty_concept_id")
            .cast(pl.Int64)
            .replace(0, None)
            .alias("visit_specialty_concept_id"),
            source.alias("_source"),
        )
        .join(concept, on="visit_specialty_concept_id", how="left")
        .with_columns(
            pl.when(pl.col("_concept_code").is_null())
            .then(pl.lit(None, pl.Int64))
            .otherwise(pl.col("visit_specialty_concept_id"))
            .alias("visit_specialty_concept_id"),
            pl.coalesce(
                "_concept_code",
                pl.when(pl.col("_source") != "").then(
                    pl.lit("specialty_source_value//") + pl.col("_source")
                ),
            ).alias("visit_specialty"),
        )
        .sort("provider_id", "visit_specialty_concept_id", nulls_last=True)
        .unique("provider_id", keep="first", maintain_order=True)
        .select("provider_id", *SPECIALTY_COLUMNS)
    )


#: Tables whose rows are visits (segments) themselves: they get care site and specialty, and are never moved to
#: their own visit's end.
VISIT_TABLES = ("visit_occurrence", "visit_detail")


def add_record_type(df: pl.LazyFrame, concept_df: pl.LazyFrame | None) -> pl.LazyFrame:
    """Adds `record_type`: the `code` (`join_concept_lookups`) of the table's `*_type_concept_id`, the provenance
    of the row (EHR, EHR billing record, claim, lab, ...). Exports keep using deprecated type concepts (e.g. the
    per-domain Condition Type vocabulary) or lack the Type Concept vocabulary, so a type concept missing from the
    concept table keeps its id, as `concept_id//<id>`. Null without such a column, or with `concept_df=None` (the
    `record_type` option off).

    Examples:
        >>> df = pl.LazyFrame({"i": [1, 2, 3], "drug_type_concept_id": [32838, 0, 7]})
        >>> concept = pl.LazyFrame({"concept_id": [32838], "vocabulary_id": ["Type Concept"],
        ...                         "concept_code": ["OMOP4976911"]})
        >>> add_record_type(df, concept).sort("i").collect().rows()
        [(1, 32838, 'Type Concept//OMOP4976911'), (2, 0, None), (3, 7, 'concept_id//7')]
    """
    from .unknown_times import type_column

    type_col = type_column(df.collect_schema())
    if concept_df is None or type_col is None:
        return df.with_columns(pl.lit(None, pl.String).alias("record_type"))
    # A lookup of `record_type_concept_id` adds `record_type_code` and the helper columns dropped here.
    df = df.with_columns(pl.col(type_col).alias("record_type_concept_id"))
    return (
        join_concept_lookups(df, concept_df, {"record_type_concept_id": "code"})
        .rename({"record_type_code": "record_type"})
        .drop(
            "record_type_concept_id",
            "record_type_source_value",
            "record_type_code_concept_id",
        )
    )


def visit_ends(visit_df: pl.LazyFrame) -> pl.LazyFrame:
    """Each visit's end time, as the visit-end event has it (`visit_end_datetime`, else the end of
    `visit_end_date`): `visit_occurrence_id` and `_visit_end`, one row per visit (the latest of a repeated id).

    Examples:
        >>> from datetime import date, datetime
        >>> visits = pl.LazyFrame({
        ...     "visit_occurrence_id": ["1", "2", "3"],
        ...     "visit_end_datetime": [datetime(2020, 1, 3, 10), None, None],
        ...     "visit_end_date": [date(2020, 1, 3), date(2020, 1, 5), None],
        ... })
        >>> visit_ends(visits).sort("visit_occurrence_id").collect().rows()
        [(1, datetime.datetime(2020, 1, 3, 10, 0)), (2, datetime.datetime(2020, 1, 5, 23, 59, 59))]
    """
    end = build_preferred_event_datetime(
        visit_df.collect_schema(),
        primary_datetime_col="visit_end_datetime",
        primary_date_col="visit_end_date",
        output_col="_visit_end",
    )
    return (
        visit_df.select(pl.col(ADMISSION_ID).cast(pl.Int64, strict=False), end)
        .drop_nulls()
        .group_by(ADMISSION_ID)
        .agg(pl.col("_visit_end").max())
    )


def open_visits(visit_df: pl.LazyFrame) -> pl.LazyFrame:
    """The visits without an end (no `visit_end_datetime` and no `visit_end_date` in any of their rows): the
    `visit_occurrence_id`s `visit_ends` leaves out, such as admissions still ongoing when the data was exported,
    with their start (`_visit_start`: `visit_start_datetime`, else the end of `visit_start_date`; the earliest of a
    repeated id).

    Examples:
        >>> from datetime import date, datetime
        >>> visits = pl.LazyFrame({
        ...     "visit_occurrence_id": ["1", "2", "3", "3"],
        ...     "visit_start_date": [date(2020, 1, 1)] * 4,
        ...     "visit_start_datetime": [None, datetime(2020, 1, 1, 8), None, None],
        ...     "visit_end_datetime": [datetime(2020, 1, 3, 10), None, None, None],
        ...     "visit_end_date": [None, None, date(2020, 1, 5), None],
        ... })
        >>> open_visits(visits).collect().rows()
        [(2, datetime.datetime(2020, 1, 1, 8, 0))]
    """
    schema = visit_df.collect_schema()
    end = build_preferred_event_datetime(
        schema,
        primary_datetime_col="visit_end_datetime",
        primary_date_col="visit_end_date",
        output_col="_visit_end",
    )
    start = build_preferred_event_datetime(
        schema,
        primary_datetime_col="visit_start_datetime",
        primary_date_col="visit_start_date",
        output_col="_visit_start",
    )
    return (
        visit_df.select(pl.col(ADMISSION_ID).cast(pl.Int64, strict=False), end, start)
        .drop_nulls(ADMISSION_ID)
        .group_by(ADMISSION_ID)
        .agg(pl.col("_visit_end").max(), pl.col("_visit_start").min())
        .filter(pl.col("_visit_end").is_null())
        .select(ADMISSION_ID, pl.col("_visit_start").cast(pl.Datetime("us")))
        .sort(ADMISSION_ID)
    )


def open_visit_placement(
    schema: Any,
    query_time_ids: pl.Series | None,
    stale_ids: pl.Series | None,
    rules: Mapping[str, Iterable[int]],
) -> pl.Expr | None:
    """Where a row of a visit without an end goes (`open_visit_known_at_end`, `open_visit_stale_days`): for a row
    known only at its visit's end (`known_at_visit_end`), `stale_last_event` if its visit is in `stale_ids`, else
    `open` if in `query_time_ids` (the other visits without an end), else null. None if the table has no rule
    column or no `visit_occurrence_id`.

    Examples:
        >>> df = pl.DataFrame({"visit_occurrence_id": [1, 2, 2, 3, None], "condition_type_concept_id": [32821, 32821, 32817, 32821, 32821]})
        >>> place = open_visit_placement(df.schema, pl.Series([2]), pl.Series([3]), {"type_concept_id": [32821]})
        >>> df.select(place)["placement"].to_list()
        [None, 'open', None, 'stale_last_event', None]
    """
    known = known_at_visit_end(schema, rules)
    if known is None or ADMISSION_ID not in schema:
        return None
    visit = pl.col(ADMISSION_ID).cast(pl.Int64, strict=False)

    def in_ids(ids: pl.Series | None) -> pl.Expr:
        if ids is None or not len(ids):
            return pl.lit(False)
        return visit.is_in(ids.cast(pl.Int64).implode()).fill_null(False)

    return (
        pl.when(known & in_ids(stale_ids))
        .then(pl.lit("stale_last_event"))
        .when(known & in_ids(query_time_ids))
        .then(pl.lit("open"))
        .otherwise(pl.lit(None, pl.String))
        .alias("placement")
    )


def known_at_visit_end(
    schema: Any, rules: Mapping[str, Iterable[int]]
) -> pl.Expr | None:
    """Whether a row is known only at its visit's end: its value of a rule's column is one of the rule's concept
    ids (`known_at_visit_end` in `configs/pre_MEDS/common.yaml`; `type_concept_id` stands for the table's own
    `*_type_concept_id`). None if the table has none of the rules' columns.

    Examples:
        >>> df = pl.DataFrame({"condition_type_concept_id": [32821, 32817, None], "condition_status_concept_id": [None, 32896, None]})
        >>> rules = {"type_concept_id": [32821], "condition_status_concept_id": [32896]}
        >>> df.select(known_at_visit_end(df.schema, rules))["known"].to_list()
        [True, True, False]
        >>> known_at_visit_end({"x": pl.Int64}, rules) is None
        True
    """
    from .unknown_times import type_column

    rule_cols = {
        (type_column(schema) if col == "type_concept_id" else col): ids
        for col, ids in rules.items()
    }
    conds = [
        pl.col(col).cast(pl.Int64, strict=False).is_in([int(i) for i in ids])
        for col, ids in rule_cols.items()
        if col in schema
    ]
    return pl.any_horizontal(conds).fill_null(False).alias("known") if conds else None


def move_to_visit_end(
    df: pl.LazyFrame,
    ends: pl.LazyFrame,
    rules: Mapping[str, Iterable[int]],
    moved_col: str | None = None,
) -> pl.LazyFrame:
    """Moves the rows known only at their visit's end (`known_at_visit_end`) to `max(time, visit end)`.

    Every time of such a row (each `<x>_date` with its `<x>_datetime`, and a note's `preferred_time`) before the
    end of its visit (`visit_ends`) is set to that end: a moved date-only time becomes the visit end's date, which
    the events time at its end. Rows without a visit, or whose visit has no end, keep their times; so do tables
    without a visit or without the rules' columns. `moved_col` adds whether a row was moved.

    The FEMR Stanford pipeline's `move_billing_codes` does this for its billing tables, which OMOP marks with the
    type concept "EHR billing record": billing and claim codes are assigned at or after discharge, but dated at
    the visit's start.

    Examples:
        >>> from datetime import date, datetime
        >>> df = pl.LazyFrame({
        ...     "i": [1, 2, 3, 4],
        ...     "visit_occurrence_id": [1, 1, 2, None],
        ...     "condition_type_concept_id": [32821, 32817, 32821, 32821],
        ...     "condition_start_date": [date(2020, 1, 1)] * 3 + [None],
        ...     "condition_start_datetime": [datetime(2020, 1, 1, 9), datetime(2020, 1, 1, 9), None, None],
        ... })
        >>> ends = pl.LazyFrame({"visit_occurrence_id": [1, 2], "_visit_end": [datetime(2020, 1, 3, 10)] * 2})
        >>> out = move_to_visit_end(df, ends, {"type_concept_id": [32821]}, moved_col="moved").sort("i").collect()
        >>> out.select("condition_start_date", "condition_start_datetime", "moved").rows()  # doctest: +NORMALIZE_WHITESPACE
        [(datetime.date(2020, 1, 3), datetime.datetime(2020, 1, 3, 10, 0), True),
         (datetime.date(2020, 1, 1), datetime.datetime(2020, 1, 1, 9, 0), False),
         (datetime.date(2020, 1, 3), datetime.datetime(2020, 1, 3, 10, 0), True),
         (None, None, False)]
    """
    schema = df.collect_schema()
    known = known_at_visit_end(schema, rules)
    if known is None or ADMISSION_ID not in schema:
        return df.with_columns(pl.lit(False).alias(moved_col)) if moved_col else df
    end = pl.col("_visit_end")
    moves, times = [], []
    for date_col in (c for c in schema if c.endswith("_date")):
        datetime_col = f"{date_col}time"
        has_datetime = datetime_col in schema
        time = build_preferred_event_datetime(
            schema, datetime_col if has_datetime else None, date_col
        )
        move = known & (end > time).fill_null(False)
        moves.append(move)
        date = cast_to_datetime(schema, date_col).dt.date()
        times.append(pl.when(move).then(end.dt.date()).otherwise(date).alias(date_col))
        if has_datetime:
            times.append(
                pl.when(move)
                .then(end)
                .otherwise(cast_to_datetime(schema, datetime_col))
                .alias(datetime_col)
            )
    if "preferred_time" in schema:
        move = known & (end > pl.col("preferred_time")).fill_null(False)
        moves.append(move)
        times.append(
            pl.when(move)
            .then(end)
            .otherwise(pl.col("preferred_time"))
            .alias("preferred_time")
        )
    if moved_col:
        times.append(pl.any_horizontal(moves or [pl.lit(False)]).alias(moved_col))
    return (
        df.with_columns(pl.col(ADMISSION_ID).cast(pl.Int64, strict=False))
        .join(ends, on=ADMISSION_ID, how="left")
        .with_columns(times)
        .drop("_visit_end")
    )


#: The date column of each table's first event (`<x>_datetime`, else the end of `<x>_date`, as the spec times it).
#: A note's event is timed by `preferred_time` instead.
EVENT_START_DATE_COLUMNS = (
    "condition_start_date",
    "procedure_date",
    "drug_exposure_start_date",
    "device_exposure_start_date",
    "measurement_date",
    "observation_date",
    "specimen_date",
)

#: The date columns of a row's events that `last_event_times` takes: each table's first event
#: (`EVENT_START_DATE_COLUMNS`), a note's date and a visit detail's start and end. Other end dates are left out:
#: a drug exposure's end, for one, is often planned or imputed from the days' supply, not observed.
LAST_EVENT_DATE_COLUMNS = (
    *EVENT_START_DATE_COLUMNS,
    "note_date",
    "visit_detail_start_date",
    "visit_detail_end_date",
)


def last_event_times(df: pl.LazyFrame, visit_ids: pl.Series) -> pl.LazyFrame | None:
    """The time of the last event of each visit of `visit_ids` in `df` (an OMOP table with `visit_occurrence_id`):
    the latest of its rows' `LAST_EVENT_DATE_COLUMNS` (each `<x>_datetime`, else the end of `<x>_date`), as
    `visit_occurrence_id` and `_last_event`. None if `df` has no visit or none of these columns.

    Examples:
        >>> from datetime import date, datetime
        >>> df = pl.LazyFrame({
        ...     "visit_occurrence_id": [1, 1, 2, 3],
        ...     "measurement_date": [date(2020, 1, 1), date(2020, 1, 4), date(2020, 1, 9), None],
        ...     "measurement_datetime": [datetime(2020, 1, 1, 9), None, None, None],
        ... })
        >>> last_event_times(df, pl.Series([1, 3])).sort("visit_occurrence_id").collect().rows()
        [(1, datetime.datetime(2020, 1, 4, 23, 59, 59))]
    """
    schema = df.collect_schema()
    date_cols = [c for c in LAST_EVENT_DATE_COLUMNS if c in schema]
    if ADMISSION_ID not in schema or not date_cols:
        return None
    times = [
        build_preferred_event_datetime(
            schema, f"{c}time" if f"{c}time" in schema else None, c, output_col=c
        ).cast(pl.Datetime("us"))
        for c in date_cols
    ]
    return (
        df.select(pl.col(ADMISSION_ID).cast(pl.Int64, strict=False), *times)
        .filter(pl.col(ADMISSION_ID).is_in(visit_ids.cast(pl.Int64).implode()))
        .select(ADMISSION_ID, pl.max_horizontal(date_cols).alias("_last_event"))
        .drop_nulls("_last_event")
        .group_by(ADMISSION_ID)
        .agg(pl.col("_last_event").max())
    )


#: What makes a row known only at its visit's end a copy of another (`billing_copies`): the same person, the same
#: time of its first event (`event_start_time`) and the same code (the two parts of the MEDS code).
BILLING_COPY_KEY = [
    SUBJECT_ID,
    "_copy_time",
    "preferred_vocabulary_name",
    "preferred_concept_name",
]


def event_start_time(schema: Any) -> pl.Expr | None:
    """The time of a pre-MEDS row's first event, as the spec times it, as `_copy_time`: a note's `preferred_time`,
    else the `<x>_datetime` of the table's start date (`EVENT_START_DATE_COLUMNS`), else the end of that date.
    None if the table has neither.

    Examples:
        >>> from datetime import date, datetime
        >>> df = pl.DataFrame({"condition_start_date": [date(2020, 1, 1)] * 2,
        ...                    "condition_start_datetime": [datetime(2020, 1, 1, 9), None]})
        >>> df.select(event_start_time(df.schema))["_copy_time"].to_list()
        [datetime.datetime(2020, 1, 1, 9, 0), datetime.datetime(2020, 1, 1, 23, 59, 59)]
        >>> event_start_time({"visit_end_date": pl.Date}) is None
        True
    """
    if "preferred_time" in schema:
        time = pl.col("preferred_time")
    else:
        date_col = next((c for c in EVENT_START_DATE_COLUMNS if c in schema), None)
        if date_col is None:
            return None
        datetime_col = f"{date_col}time"
        time = build_preferred_event_datetime(
            schema, datetime_col if datetime_col in schema else None, date_col
        )
    return time.cast(pl.Datetime("us")).alias("_copy_time")


def _copy_key_columns(
    df: pl.LazyFrame, rules: Mapping[str, Iterable[int]], with_visit: bool
) -> pl.LazyFrame | None:
    """The `BILLING_COPY_KEY` of the rows of `df` known only at their visit's end, with a visit or without one.
    None if the table has no rule column, no `visit_occurrence_id`, no event start time or no code."""
    schema = df.collect_schema()
    known = known_at_visit_end(schema, rules)
    time = event_start_time(schema)
    if (
        known is None
        or time is None
        or ADMISSION_ID not in schema
        or not {"preferred_vocabulary_name", "preferred_concept_name"} <= set(schema)
    ):
        return None
    visit = pl.col(ADMISSION_ID).cast(pl.Int64, strict=False).is_not_null()
    return (
        df.filter(known & (visit if with_visit else ~visit))
        .select(
            pl.col(SUBJECT_ID),
            time,
            pl.col("preferred_vocabulary_name").cast(pl.String),
            pl.col("preferred_concept_name").cast(pl.String),
        )
        .drop_nulls([SUBJECT_ID, "_copy_time"])
    )


def billing_copy_keys(
    df: pl.LazyFrame, rules: Mapping[str, Iterable[int]]
) -> pl.LazyFrame | None:
    """The `BILLING_COPY_KEY` of each row of `df` known only at its visit's end (`known_at_visit_end`) that has a
    `visit_occurrence_id`, taken before `move_to_visit_end` moves it. None if the table cannot have such rows (no
    rule column, no `visit_occurrence_id`, no event start time or no code).

    Examples:
        >>> from datetime import date
        >>> df = pl.LazyFrame({"person_id": [1, 1, 1], "visit_occurrence_id": [7, None, 7],
        ...                    "condition_type_concept_id": [32821, 32821, 32817],
        ...                    "condition_start_date": [date(2020, 1, 1)] * 3,
        ...                    "preferred_vocabulary_name": ["ICD10CM"] * 3, "preferred_concept_name": ["I10"] * 3})
        >>> billing_copy_keys(df, {"type_concept_id": [32821]}).collect().rows()
        [(1, datetime.datetime(2020, 1, 1, 23, 59, 59), 'ICD10CM', 'I10')]
    """
    return _copy_key_columns(df, rules, with_visit=True)


def billing_copies(
    linked_keys: pl.LazyFrame, df: pl.LazyFrame, rules: Mapping[str, Iterable[int]]
) -> pl.LazyFrame:
    """The distinct copy keys (`BILLING_COPY_KEY`) shared by a row known only at its visit's end with a visit
    (`linked_keys`, from `billing_copy_keys`) and such a row of `df` without one: the rows `drop_billing_copies`
    drops. `df` is the table as written: a row without a visit is never moved, so it keeps the time of its key.

    FEMR up to June 2024 (the versions behind EHRSHOT and INSPECT) drops these copies in `move_billing_codes`; left,
    a copy stays on the date its visit-linked original is moved away from, before the visit ends.

    Examples:
        >>> from datetime import date, datetime
        >>> linked = pl.LazyFrame({"person_id": [1, 2], "_copy_time": [datetime(2020, 1, 1, 23, 59, 59)] * 2,
        ...                        "preferred_vocabulary_name": ["ICD10CM"] * 2, "preferred_concept_name": ["I10"] * 2})
        >>> df = pl.LazyFrame({"person_id": [1, 1, 2], "visit_occurrence_id": [None, None, 7],
        ...                    "condition_type_concept_id": [32821, 32821, 32821],
        ...                    "condition_start_date": [date(2020, 1, 1), date(2020, 1, 2), date(2020, 1, 1)],
        ...                    "preferred_vocabulary_name": ["ICD10CM"] * 3, "preferred_concept_name": ["I10"] * 3})
        >>> billing_copies(linked, df, {"type_concept_id": [32821]}).collect().rows()
        [(1, datetime.datetime(2020, 1, 1, 23, 59, 59), 'ICD10CM', 'I10')]
    """
    visitless = _copy_key_columns(df, rules, with_visit=False)
    if visitless is None:
        return linked_keys.clear()
    # Rows without a visit are usually the fewer: the join holds their distinct keys, and streams the others.
    return linked_keys.join(
        visitless.unique(),
        on=BILLING_COPY_KEY,
        how="semi",
        nulls_equal=True,
        build_side="prefer_right",
    ).unique()


def drop_billing_copies(
    df: pl.LazyFrame, copies: pl.LazyFrame, rules: Mapping[str, Iterable[int]]
) -> pl.LazyFrame:
    """Drops each row of `df` known only at its visit's end that has no `visit_occurrence_id` and whose copy key
    is one of `copies` (`billing_copies`): it copies a row with a visit, which `move_to_visit_end` moves to the
    visit's end. Rows with a visit, other rows without one and the rows of other record types are kept.

    Examples:
        >>> from datetime import date, datetime
        >>> copies = pl.LazyFrame({"person_id": [1], "_copy_time": [datetime(2020, 1, 1, 23, 59, 59)],
        ...                        "preferred_vocabulary_name": ["ICD10CM"], "preferred_concept_name": ["I10"]})
        >>> df = pl.LazyFrame({"i": [1, 2, 3, 4], "person_id": [1] * 4, "visit_occurrence_id": [None, 7, None, None],
        ...                    "condition_type_concept_id": [32821, 32821, 32817, 32821],
        ...                    "condition_start_date": [date(2020, 1, 1)] * 3 + [date(2020, 1, 2)],
        ...                    "preferred_vocabulary_name": ["ICD10CM"] * 4, "preferred_concept_name": ["I10"] * 4})
        >>> drop_billing_copies(df, copies, {"type_concept_id": [32821]}).sort("i").collect()["i"].to_list()
        [2, 3, 4]
    """
    schema = df.collect_schema()
    known = known_at_visit_end(schema, rules)
    time = event_start_time(schema)
    if known is None or time is None or ADMISSION_ID not in schema:
        return df
    visitless = known & pl.col(ADMISSION_ID).cast(pl.Int64, strict=False).is_null()
    copies = copies.select(
        pl.col(SUBJECT_ID).cast(schema[SUBJECT_ID]),
        "_copy_time",
        *(
            pl.col(c).cast(schema[c])
            for c in ("preferred_vocabulary_name", "preferred_concept_name")
        ),
        pl.lit(True).alias("_copy"),
    )
    # `copies` is distinct, so the left join neither repeats nor reorders a row.
    return (
        df.with_columns(time)
        .join(
            copies,
            on=BILLING_COPY_KEY,
            how="left",
            nulls_equal=True,
            build_side="prefer_right",
        )
        .filter(~(visitless & pl.col("_copy").fill_null(False)))
        .drop("_copy_time", "_copy")
    )


def drop_billing_copies_from_files(
    parts: list[Path],
    linked_keys: list[Path],
    rules: Mapping[str, Iterable[int]],
    work_dir: Path,
    row_group_size: int | None = None,
) -> int:
    """`drop_billing_copies` on a written pre-MEDS table, its `parts` (one file, or the parts of a batched
    table), with the keys `billing_copy_keys` wrote while they were written (`linked_keys`, any batch): a copy and
    its original may be in different batches. Rewrites only the parts with a copy, and returns the number of rows
    dropped. Streaming throughout: the copy keys of the table's rows known only at their visit's end are written
    to `work_dir`, never collected."""
    if not parts or not linked_keys:
        return 0
    visitless = [
        (fp, keys)
        for fp in parts
        if (keys := _copy_key_columns(pl.scan_parquet(fp), rules, False)) is not None
    ]
    if not visitless:
        return 0
    copies_fp = work_dir / "billing_copies.parquet"
    billing_copies(
        pl.concat([pl.scan_parquet(fp) for fp in linked_keys], how="vertical_relaxed"),
        pl.concat([pl.scan_parquet(fp) for fp in parts], how="diagonal_relaxed"),
        rules,
    ).sink_parquet(copies_fp)
    if not pq.ParquetFile(copies_fp).metadata.num_rows:
        return 0
    copies = pl.scan_parquet(copies_fp)
    dropped = 0
    for fp, keys in visitless:
        n = (
            keys.join(copies, on=BILLING_COPY_KEY, how="semi", nulls_equal=True)
            .select(pl.len())
            .collect(engine="streaming")
            .item()
        )
        if n:
            sink_parquet_atomic(
                drop_billing_copies(pl.scan_parquet(fp), copies, rules),
                fp,
                row_group_size=row_group_size,
            )
            dropped += n
    return dropped


#: The columns of its parent note's pre-MEDS row that `note_nlp_with_parent_note` gives each `note_nlp` row.
PARENT_NOTE_COLUMNS = {
    SUBJECT_ID: pl.Int64,
    "visit_occurrence_id": pl.Int64,
    "preferred_time": pl.Datetime("us"),
}


def note_nlp_with_parent_note(
    note_nlp: pl.LazyFrame, note: pl.LazyFrame | None
) -> pl.LazyFrame:
    """The `note_nlp` rows of terms that exist, with their parent note's person, visit and resolved time.

    `note_nlp` has no `person_id` and no time of its own that is safe to use: `nlp_date`/`nlp_datetime` is when the NLP
    system ran, not when the note's information was known. Each row is joined on `note_id` to the note's pre-MEDS
    row (`note`, projected to `PARENT_NOTE_COLUMNS`) and gets its `preferred_time`, which honours the note's
    last edit. A row whose note is not there (another person, or no note table: `note` is None) is dropped.
    Rows with `term_exists = 'N'` are dropped too: the CDM sets it for negated, hypothetical, conditional or
    ruled-out terms and terms about someone other than the patient, which must not become positive events.

    Examples:
        >>> from datetime import datetime
        >>> note = pl.LazyFrame({
        ...     "note_id": [10, 11], "person_id": [1, 2], "visit_occurrence_id": [5, None],
        ...     "preferred_time": [datetime(2020, 1, 1, 8, 5), datetime(2020, 1, 2, 23, 59, 59)],
        ...     "note_text": ["never read", "never read"],
        ... })
        >>> nlp = pl.LazyFrame({
        ...     "note_id": ["10", "10", "11", "12"], "note_nlp_concept_id": [1, 2, 3, 4],
        ...     "term_exists": ["Y", " n ", None, "Y"], "nlp_datetime": [datetime(2024, 1, 1)] * 4,
        ... })
        >>> out = note_nlp_with_parent_note(nlp, note).sort("note_nlp_concept_id").collect()
        >>> out.select("note_nlp_concept_id", "person_id", "visit_occurrence_id", "preferred_time").rows()
        [(1, 1, 5, datetime.datetime(2020, 1, 1, 8, 5)), (3, 2, None, datetime.datetime(2020, 1, 2, 23, 59, 59))]
        >>> "note_text" in out.columns, note_nlp_with_parent_note(nlp, None).collect().height
        (False, 0)
    """
    schema = note_nlp.collect_schema()
    if "note_id" not in schema:
        # No row can be linked to its note; `check_configured_columns` warns of the missing CDM column.
        note_nlp = note_nlp.with_columns(pl.lit(None, pl.Int64).alias("note_id"))
    if "term_exists" in schema:
        term_exists = pl.col("term_exists").cast(pl.String).str.strip_chars()
        note_nlp = note_nlp.filter(term_exists.str.to_uppercase().ne_missing("N"))
    if note is None:
        note = pl.LazyFrame(schema={"note_id": pl.Int64, **PARENT_NOTE_COLUMNS})
    note_schema = note.collect_schema()
    parent = note.select(
        pl.col("note_id").cast(pl.Int64),
        *[
            (pl.col(c) if c in note_schema else pl.lit(None)).cast(dtype).alias(c)
            for c, dtype in PARENT_NOTE_COLUMNS.items()
        ],
    )
    return (
        note_nlp.drop(*PARENT_NOTE_COLUMNS, strict=False)
        .with_columns(pl.col("note_id").cast(pl.Int64))
        .join(parent, on="note_id", how="inner")
    )


#: The concept attributes each code gets in `codes.parquet`, for filtering codes by domain, class or
#: standardness (`S` standard, `C` classification, null non-standard).
CONCEPT_ATTRIBUTES = ("domain_id", "concept_class_id", "standard_concept")


def extract_codes_metadata(
    concept_df: pl.LazyFrame, concept_relationship_df: pl.LazyFrame
) -> pl.LazyFrame:
    """
    Extracts metadata from the OMOP `concept` and `concept_relationship` tables.
    This function generates a metadata table with one row per concept: its concept ID, vocabulary ID,
    concept code, `concept_name` as description, its `CONCEPT_ATTRIBUTES` (null where the `concept` table
    lacks the column), and as parent codes the `vocabulary_id//concept_code`
    of every concept it "Maps to" that is in the `concept` table. Custom concepts (concept IDs above
    2000000000) are included like any other concept. `finish_codes_metadata` joins this on the concept
    behind each MEDS code.

    Examples:
        >>> concept_df = pl.LazyFrame({
        ...     "concept_id": [1, 2, 3],
        ...     "vocabulary_id": ["SRC", "STD", "STD"],
        ...     "concept_code": ["a", "x", "y"],
        ...     "concept_name": ["Source a", "Standard x", "Standard y"],
        ... })
        >>> concept_relationship_df = pl.LazyFrame({
        ...     "concept_id_1": [1, 1, 1, 2],
        ...     "concept_id_2": [2, 3, 999, 2],
        ...     "relationship_id": ["Maps to", "Maps to", "Maps to", "Maps to"],
        ... })
        >>> extract_codes_metadata(concept_df, concept_relationship_df).collect().sort("concept_id").rows()
        [('SRC//1', 'SRC', 1, 'a', 'Source a', None, None, None, ['STD//x', 'STD//y']), ('STD//2', 'STD', 2, 'x', 'Standard x', None, None, None, ['STD//x']), ('STD//3', 'STD', 3, 'y', 'Standard y', None, None, None, None)]
    """
    logger.info(
        "Generating codes metadata from OMOP `concept` table and `concept_relationship` table"
    )
    columns = concept_df.collect_schema().names()
    concept = concept_df.select(
        pl.col("concept_id").cast(pl.Int64),
        "vocabulary_id",
        "concept_code",
        description=pl.col("concept_name"),
        **{
            c: pl.col(c).cast(pl.String) if c in columns else pl.lit(None, pl.String)
            for c in CONCEPT_ATTRIBUTES
        },
    )
    # Take the parents of the concepts: one list per concept, over all of its "Maps to" targets
    parent_codes = (
        concept_relationship_df.filter(pl.col("relationship_id") == "Maps to")
        .select(
            pl.col("concept_id_1").cast(pl.Int64).alias("concept_id"),
            pl.col("concept_id_2").cast(pl.Int64).alias("parent_concept_id"),
        )
        .join(
            concept.select(
                parent_concept_id="concept_id",
                parent_code=pl.concat_str(
                    "vocabulary_id", "concept_code", separator="//"
                ),
            ),
            on="parent_concept_id",
            how="inner",
        )
        .group_by("concept_id")
        .agg(parent_codes=pl.col("parent_code").drop_nulls().unique().sort())
    )
    code_metadata = concept.join(parent_codes, on="concept_id", how="left").select(
        code=pl.col("vocabulary_id").cast(pl.Utf8)
        + "//"
        + pl.col("concept_id").cast(pl.Utf8),
        vocabulary_id="vocabulary_id",
        concept_id="concept_id",
        concept_code="concept_code",
        description="description",
        **{c: c for c in CONCEPT_ATTRIBUTES},
        parent_codes="parent_codes",
    )

    return code_metadata


def determine_concept_id(
    df: pl.LazyFrame,
    original_concept_id_cols: list[str],
    mapped_concept_col: str,
    mapped_vocab_col: str,
    source_concept_col: str,
    source_vocab_col: str,
    prefer_source: bool = False,
) -> pl.LazyFrame:
    """
    Determines the concept ID and vocabulary ID for a given DataFrame by prioritizing
    either the source or mapped concept columns based on the `prefer_source` flag.

    Args:
        df (pl.LazyFrame): The input DataFrame containing concept-related columns.
        original_concept_id_cols (list[str]): List of original concept ID columns to consider.
        mapped_concept_col (str): Column name for the mapped concept ID.
        mapped_vocab_col (str): Column name for the mapped vocabulary ID.
        source_concept_col (str): Column name for the source concept ID.
        source_vocab_col (str): Column name for the source vocabulary ID.
        prefer_source (bool, optional): If `True`, prioritizes the source concept and vocabulary
            columns over the mapped ones. Defaults to `False`.

    Returns:
        pl.LazyFrame: A new DataFrame with the determined concept ID and vocabulary ID
        added as `preferred_concept_name` and `preferred_vocabulary_name` columns, and the OMOP
        `concept_id` that `preferred_concept_name` stands for as `preferred_concept_id`, so the code
        metadata can be joined on the concept rather than on the code string. When neither concept is in
        the concept table, `preferred_concept_name` is `<first column>:<id>[,<id>]`, with 0 for an empty
        column, and `preferred_concept_id` the first original id that is not empty; only a row without
        any concept gets none.

    Example:
        >>> df = pl.LazyFrame({"mapped_concept_col": [1, None], "source_concept_col": [None, 2]})
        >>> result = determine_concept_id(
        ...     df,
        ...     original_concept_id_cols=["original_col"],
        ...     mapped_concept_col="mapped_concept_col",
        ...     mapped_vocab_col="mapped_vocab_col",
        ...     source_concept_col="source_concept_col",
        ...     source_vocab_col="source_vocab_col",
        ...     prefer_source=True
        ... )

        Concepts missing from the concept table keep their ids, also when the other one is 0 (null here):

        >>> df = pl.LazyFrame(
        ...     {"m_id": [2000000001, None, None], "s_id": [None, 98, None], "code": [None] * 3,
        ...      "vocab": [None] * 3, "s_code": [None] * 3, "s_vocab": [None] * 3},
        ...     schema_overrides={"m_id": pl.Int64, "s_id": pl.Int64, "code": pl.String, "s_code": pl.String},
        ... )
        >>> determine_concept_id(df, ["m_id", "s_id"], "code", "vocab", "s_code", "s_vocab").select(
        ...     "preferred_concept_name", "preferred_concept_id").collect().rows()
        [('m_id:2000000001,0', 2000000001), ('m_id:0,98', 98), (None, None)]
    """
    # Neither concept is in the concept table: name the columns' ids, so the concept can be looked up later.
    # `join_concept` turned concept 0 into null; render it as 0 again, as `concat_str` would drop the whole
    # code for one null id and the row would become `UNK` (#69). Only a row without any concept is `UNK`.
    original_ids = pl.col(original_concept_id_cols)
    fallback_code = pl.when(pl.any_horizontal(original_ids.is_not_null())).then(
        pl.lit(f"{original_concept_id_cols[0]}:")
        + pl.concat_str(original_ids.cast(pl.String).fill_null("0"), separator=",")
    )
    if prefer_source:
        vocab_id = (
            pl.when(
                pl.col(source_concept_col).is_not_null()
                & pl.col(source_vocab_col).is_not_null()
            )
            .then(pl.col(source_vocab_col))
            .otherwise(
                pl.when(
                    pl.col(mapped_concept_col).is_not_null()
                    & pl.col(mapped_vocab_col).is_not_null()
                )
                .then(pl.col(mapped_vocab_col))
                .otherwise(
                    pl.lit(None)
                )  # Default to None if no valid vocab_id is found
            )
        )

        concept_id = pl.coalesce(
            pl.col(source_concept_col), pl.col(mapped_concept_col), fallback_code
        )
    else:
        vocab_id = (
            pl.when(
                pl.col(mapped_vocab_col).is_not_null()
                & pl.col(mapped_concept_col).is_not_null()
            )
            .then(pl.col(mapped_vocab_col))
            .otherwise(
                pl.when(
                    pl.col(source_vocab_col).is_not_null()
                    & pl.col(source_concept_col).is_not_null()
                )
                .then(pl.col(source_vocab_col))
                .otherwise(
                    pl.lit(None)
                )  # Default to None if no valid vocab_id is found
            )
        )

        concept_id = pl.coalesce(
            pl.col(mapped_concept_col), pl.col(source_concept_col), fallback_code
        )
    # Mirrors the branch order above. The reference columns are joined mapped first and source last
    # (see `join_concept`); the fallback code names their ids, and links to the first one that is not empty.
    mapped = (mapped_concept_col, original_concept_id_cols[0])
    source = (source_concept_col, original_concept_id_cols[-1])
    (first_code, first_id), (second_code, second_id) = (
        (source, mapped) if prefer_source else (mapped, source)
    )
    concept = (
        pl.when(pl.col(first_code).is_not_null())
        .then(pl.col(first_id))
        .when(pl.col(second_code).is_not_null())
        .then(pl.col(second_id))
        .otherwise(pl.coalesce(original_concept_id_cols))
        .cast(pl.Int64)
    )
    df = df.with_columns(
        concept_id.alias("preferred_concept_name"),
        vocab_id.alias("preferred_vocabulary_name"),
        concept.alias("preferred_concept_id"),
    )
    return df


# ── Type resolution ────────────────────────────────────────────────────────────


# ── Schema inspection (metadata-only, no data read) ───────────────────────────


# ── Per-shard harmonization (fully lazy) ──────────────────────────────────────


# ── Public entry point ─────────────────────────────────────────────────────────


#: The pre-MEDS copy of the input's `concept_ancestor`, and its columns. With the pre-MEDS `concept.parquet` it is
#: the vocabulary from which the spec's `sumeds_enrich` stage adds every code's ancestors (its `athena_csv` option).
CONCEPT_ANCESTOR_FILE = "concept_ancestor.parquet"
CONCEPT_ANCESTOR_COLUMNS = (
    "ancestor_concept_id",
    "descendant_concept_id",
    "min_levels_of_separation",
)
#: The `concept` columns suMEDS reads from an OMOP vocabulary; the pre-MEDS `concept.parquet` always has them.
SUMEDS_CONCEPT_COLUMNS = (
    "concept_id",
    "concept_name",
    "domain_id",
    "vocabulary_id",
    "concept_code",
    "standard_concept",
    "invalid_reason",
)


def write_concept_ancestor(
    MEDS_input_dir: Path,
    OMOP_input_dir: Path,
    schema_loader: OMOPSchemaBase,
    do_overwrite: bool = False,
) -> bool:
    """Write the input's `concept_ancestor` table to `CONCEPT_ANCESTOR_FILE` in the pre-MEDS dir, with only
    `CONCEPT_ANCESTOR_COLUMNS` (as Int64), or the file without rows when the input has no such table; returns
    whether the input has it.

    The table is the vocabulary's whole hierarchy (tens of millions of rows), so it is streamed from the input
    (any format `load_raw_file` reads) to Parquet, never collected; suMEDS keeps only the rows of the concepts of
    the data's codes. It is not converted to events (it stays in `tables_to_ignore`). Without it, the codes get
    no ancestors, which is logged: the empty file keeps suMEDS from failing. A file of an earlier run is reused
    unless `do_overwrite`.

    Examples:
        >>> import tempfile
        >>> from omop_schema.utils import get_schema_loader
        >>> with tempfile.TemporaryDirectory() as d:
        ...     raw, pre = Path(d, "raw"), Path(d, "pre")
        ...     _ = raw.mkdir(), pre.mkdir()
        ...     loader = get_schema_loader(5.3)
        ...     without = write_concept_ancestor(pre, raw, loader)
        ...     empty = pl.read_parquet(pre / CONCEPT_ANCESTOR_FILE)
        ...     _ = Path(raw, "concept_ancestor.csv").write_text(
        ...         "ancestor_concept_id,descendant_concept_id,min_levels_of_separation,max_levels_of_separation\\n"
        ...         "1,2,1,1\\n1,1,0,0\\n"
        ...     )
        ...     written = write_concept_ancestor(pre, raw, loader, do_overwrite=True)
        ...     df = pl.read_parquet(pre / CONCEPT_ANCESTOR_FILE)
        >>> without, empty.height, empty.columns == df.columns, written, df.height
        (False, 0, True, True, 2)
        >>> df.columns
        ['ancestor_concept_id', 'descendant_concept_id', 'min_levels_of_separation']
    """
    out_fp = MEDS_input_dir / CONCEPT_ANCESTOR_FILE
    if out_fp.is_file() and do_overwrite:
        out_fp.unlink()
    in_fp = get_table_path(OMOP_input_dir, "concept_ancestor")
    if out_fp.is_file():
        logger.info(f"Reusing the concept hierarchy at {out_fp.resolve()}")
        return in_fp is not None
    df = load_raw_file(in_fp, schema_loader) if in_fp else None
    if df is None:
        logger.info(
            "No concept_ancestor table in the input: the codes in codes.parquet get no ancestors."
        )
    else:
        logger.info(f"Writing the concept hierarchy of {in_fp.resolve()} to {out_fp}")
    hierarchy = (
        pl.LazyFrame(schema=dict.fromkeys(CONCEPT_ANCESTOR_COLUMNS, pl.Int64))
        if df is None
        else df.select(pl.col(c).cast(pl.Int64) for c in CONCEPT_ANCESTOR_COLUMNS)
    )
    sink_parquet_atomic(hierarchy, out_fp)
    return df is not None


def set_up_metadata(
    MEDS_input_dir: Path,
    do_overwrite: bool,
    OMOP_input_dir: Path,
    join_on_visit: bool,
    limit,
    schema_loader: OMOPSchemaBase,
    selector: SelectorType = cs.all(),
    null_midnights: Callable[[pl.LazyFrame], pl.LazyFrame] | None = None,
    prefer_source: bool = False,
    limit_seed: int | None = 0,
) -> tuple[pl.LazyFrame, pl.LazyFrame]:
    person_out_fp = MEDS_input_dir / "person_birth_death.parquet"
    concept_out_fp = MEDS_input_dir / "concept.parquet"
    concept_relationship_out_fp = MEDS_input_dir / "concept_relationship.parquet"
    codes_out_fp = MEDS_input_dir / "codes.parquet"

    if concept_out_fp.is_file() and do_overwrite:
        logger.info(
            f"Removing existing concept output {str(concept_out_fp.resolve())} because do_overwrite=True"
        )
        concept_out_fp.unlink()

    if concept_out_fp.is_file():
        logger.info(
            f"Reloading processed concepts df from {str(concept_out_fp.resolve())}"
        )
        concept_df = pl.read_parquet(concept_out_fp, use_pyarrow=True).lazy()
    else:
        logger.info("Processing concepts table first...")
        concept_path = get_table_path(OMOP_input_dir, "concept")
        if not concept_path:
            raise FileNotFoundError("No concept table found in the input directory.")
        concept_df = load_raw_file(concept_path, schema_loader, selector)
        concept_df = concept_df.with_columns(pl.col("concept_id").cast(pl.Int64))
        # suMEDS reads the pre-MEDS vocabulary (`sumeds_enrich`'s athena_csv) and needs all of these columns.
        present = set(concept_df.collect_schema().names())
        concept_df = concept_df.with_columns(
            pl.lit(None, pl.String).alias(c)
            for c in SUMEDS_CONCEPT_COLUMNS
            if c not in present
        )
        sink_parquet_atomic(concept_df, concept_out_fp)
        concept_df = pl.scan_parquet(concept_out_fp)

    if person_out_fp.is_file() and do_overwrite:
        logger.info(
            f"Removing existing patient output {str(person_out_fp.resolve())} because do_overwrite=True"
        )
        person_out_fp.unlink()

    if person_out_fp.is_file():
        logger.info(
            f"Reloading processed patient df from {str(person_out_fp.resolve())}"
        )
        patient_df = pl.scan_parquet(person_out_fp)
    else:
        logger.info("Processing person table...")
        person_in_fp = get_table_path(OMOP_input_dir, "person")
        if person_in_fp:
            person_df = load_raw_file(person_in_fp, schema_loader, selector)
        else:
            raise FileNotFoundError("No person table found in the input directory.")

        death_in_fp = get_table_path(OMOP_input_dir, "death")
        if death_in_fp:
            death_df = load_raw_file(death_in_fp, schema_loader, selector)
            # The death table's unknown-midnight handling (`midnight_is_unknown_time`); by default every
            # midnight is an unknown time.
            death_df = (null_midnights or null_unknown_midnight)(death_df)
        else:
            death_df = None

        visit_in_fp = get_table_path(OMOP_input_dir, "visit_occurrence")
        if visit_in_fp:
            visit_df = load_raw_file(visit_in_fp, schema_loader, selector)
        elif join_on_visit:
            raise FileNotFoundError(
                f"No visit_occurrence table found in {OMOP_input_dir}, but join_on_visit=true keeps only "
                "persons with a visit. Add the table, or set join_on_visit=false to convert without visits."
            )
        else:
            logger.warning(
                "No visit_occurrence table found in the input directory: converting without visits."
            )
            visit_df = None

        patient_df = get_patient_link(
            person_df=person_df,
            death_df=death_df,
            visit_df=visit_df,
            schema_loader=schema_loader,
            limit=limit,
            join_on_visit=join_on_visit,
            prefer_source=prefer_source,
            limit_seed=limit_seed,
        )
        sink_parquet_atomic(patient_df, person_out_fp)

    if concept_relationship_out_fp.is_file() and do_overwrite:
        logger.info(
            "Removing existing concept_relationship output "
            f"{str(concept_relationship_out_fp.resolve())} because do_overwrite=True"
        )
        concept_relationship_out_fp.unlink()

    if concept_relationship_out_fp.is_file():
        logger.info(
            f"Reloading processed concept_relationship df from {str(concept_relationship_out_fp.resolve())}"
        )
        concept_relationship_df = pl.scan_parquet(concept_relationship_out_fp)
    else:
        logger.info("Processing concept_relationship table first...")
        concept_relationship_fp = get_table_path(OMOP_input_dir, "concept_relationship")
        concept_relationship_df = None
        if concept_relationship_fp:
            logger.info(f"Loading {str(concept_relationship_fp.resolve())}...")
            concept_relationship_df = load_raw_file(
                concept_relationship_fp, schema_loader, selector
            )
        if concept_relationship_df is None:
            # Some exports ship only the concepts they use, without the vocabulary's relationships. The codes
            # then get no parent codes ("Maps to" targets); everything else is unaffected.
            logger.warning(
                "No concept_relationship table found in the input directory: the codes get no parent codes."
            )
            concept_relationship_df = pl.LazyFrame(
                schema=schema_loader.get_polars_schema("concept_relationship")
            )
        sink_parquet_atomic(concept_relationship_df, concept_relationship_out_fp)
        concept_relationship_df = pl.scan_parquet(concept_relationship_out_fp)

    write_concept_ancestor(MEDS_input_dir, OMOP_input_dir, schema_loader, do_overwrite)

    if codes_out_fp.is_file() and do_overwrite:
        logger.info(
            f"Removing existing code metadata {str(codes_out_fp.resolve())} because do_overwrite=True"
        )
        codes_out_fp.unlink()

    if codes_out_fp.is_file():
        logger.info(f"Reusing existing code metadata at {str(codes_out_fp.resolve())}")
    else:
        code_metadata = extract_codes_metadata(concept_df, concept_relationship_df)
        sink_parquet_atomic(code_metadata, codes_out_fp)
        logger.info(f"Wrote code metadata to {str(codes_out_fp.resolve())}")
    return concept_df, patient_df


def calculate_nlp_features(
    text: str | None,
    features: list[str] | None = None,
    prefix: str = "",
) -> dict[str, float | int]:
    """Calculate NLP features from text.

    Args:
        text: Input text to analyze. Can be None or empty string.
        features: List of feature names to calculate. If None, calculates all features.
            Available features: 'word_count', 'char_count', 'sentence_count',
            'avg_word_length', 'avg_sentence_length', 'punctuation_count',
            'digit_count', 'uppercase_count', 'unique_word_count', 'lexical_diversity'
        prefix: Prefix to add to feature names in output dictionary.

    Returns:
        Dictionary mapping feature names to their calculated values.

    Examples:
        >>> calculate_nlp_features("Hello world!", features=["word_count", "char_count"])
        {'feature_word_count': 2, 'feature_char_count': 12}
        >>> calculate_nlp_features(None, features=["word_count"])
        {'feature_word_count': 0}
    """
    import re

    # Default to all features if none specified
    all_available_features = [
        "word_count",
        "char_count",
        "sentence_count",
        "avg_word_length",
        "avg_sentence_length",
        "punctuation_count",
        "digit_count",
        "uppercase_count",
        "unique_word_count",
        "lexical_diversity",
    ]

    if features is None:
        features = all_available_features

    # Initialize result with zeros for missing/empty text
    if (
        text is None
        or text == ""
        or (hasattr(text, "__len__") and len(str(text).strip()) == 0)
    ):
        return {
            f"{prefix}_feature_{feat}" if prefix else f"feature_{feat}": 0.0
            if "avg" in feat or "diversity" in feat
            else 0
            for feat in features
        }

    # Convert to string
    text = str(text)

    # Calculate all features (we'll filter later)
    words = text.split()
    word_count = len(words)
    char_count = len(text)

    sentences = re.split(r"[.!?]+", text)
    sentence_count = len([s for s in sentences if s.strip()])

    avg_word_length = (
        sum(len(word.strip(".,!?;:")) for word in words) / word_count
        if word_count > 0
        else 0.0
    )

    avg_sentence_length = word_count / sentence_count if sentence_count > 0 else 0.0

    punctuation_count = len(re.findall(r'[.,!?;:\-()"\']', text))
    digit_count = len(re.findall(r"\d", text))
    uppercase_count = len(re.findall(r"[A-Z]", text))

    unique_words = set(word.lower().strip(".,!?;:") for word in words)
    unique_word_count = len(unique_words)
    lexical_diversity = unique_word_count / word_count if word_count > 0 else 0.0

    # Map feature names to values
    feature_map = {
        "word_count": word_count,
        "char_count": char_count,
        "sentence_count": sentence_count,
        "avg_word_length": round(avg_word_length, 2),
        "avg_sentence_length": round(avg_sentence_length, 2),
        "punctuation_count": punctuation_count,
        "digit_count": digit_count,
        "uppercase_count": uppercase_count,
        "unique_word_count": unique_word_count,
        "lexical_diversity": round(lexical_diversity, 3),
    }

    # Return only requested features with prefix
    return {
        f"{prefix}_feature_{feat}" if prefix else f"feature_{feat}": feature_map[feat]
        for feat in features
        if feat in feature_map
    }


def extract_nlp_features(
    table_name: str,
    text_column: str,
    features: list[str] | None = None,
    prefix: str = "",
    output_data_cols: list[str] | None = None,
) -> Callable[[pl.LazyFrame, pl.LazyFrame], pl.LazyFrame]:
    """Returns a function that extracts NLP features from a text column.

    All args except `table_name` are taken from the table_preprocessors.yaml.

    Args:
        table_name: Name of the table containing the text column.
        text_column: Name of the column containing text to analyze.
        features: List of feature names to calculate. If None, calculates all features.
            Available features: 'word_count', 'char_count', 'sentence_count',
            'avg_word_length', 'avg_sentence_length', 'punctuation_count',
            'digit_count', 'uppercase_count', 'unique_word_count', 'lexical_diversity'
        prefix: Prefix to add to feature column names. If empty, uses table name.
        output_data_cols: List of all data columns included in the output.

    Returns:
        Function that expects the raw data stored in the `table_name` table and the
        patient data. Both inputs are expected to be `pl.LazyFrame`s.

    Examples:
        >>> from omop_schema.utils import get_schema_loader
        >>> func = extract_nlp_features(
        ...     "note",
        ...     text_column="note_text",
        ...     features=["word_count", "char_count", "lexical_diversity"],
        ...     prefix="note",
        ...     output_data_cols=["note_date", "note_type_concept_id"]
        ... )
        >>> schema_loader = get_schema_loader(5.3)
        >>> note_df = load_raw_file(Path("tests/demo_resources/note.csv"), schema_loader)
        >>> person_df = load_raw_file(Path("tests/demo_resources/person.csv"), schema_loader)
        >>> death_df = load_raw_file(Path("tests/demo_resources/death.csv"), schema_loader)
        >>> visit_df = load_raw_file(Path("tests/demo_resources/visit_occurrence.csv"), schema_loader)
        >>> patient_link = get_patient_link(person_df, death_df, visit_df, schema_loader)
        >>> processed_df = func(note_df, patient_link)
    """
    if output_data_cols is None:
        output_data_cols = []

    if features is None:
        features = [
            "word_count",
            "char_count",
            "sentence_count",
            "avg_word_length",
            "avg_sentence_length",
            "punctuation_count",
            "digit_count",
            "uppercase_count",
            "unique_word_count",
            "lexical_diversity",
        ]

    if not prefix:
        prefix = table_name

    def fn(df: pl.LazyFrame, person_df: pl.LazyFrame) -> pl.LazyFrame:
        f"""Takes the {table_name} table and extracts NLP features from {text_column}.

        The output of this process is ultimately converted to events via the `{table_name}` key in the
        `configs/event_configs.yaml` file.

        Args:
            df: The raw {table_name} data.
            person_df: The patient data to keep.

        Returns:
            The processed {table_name} data with NLP features.
        """
        # Ensure subject_id is correct type
        df = df.with_columns(pl.col(SUBJECT_ID).cast(pl.Int64))

        # Keep only persons that are in the patient table
        df = df.join(person_df, on=SUBJECT_ID, how="semi")

        # Check if text column exists
        if text_column not in df.collect_schema().names():
            logger.warning(
                f"Text column '{text_column}' not found in {table_name} table"
            )
            return df.select(output_data_cols + [SUBJECT_ID])

        # Extract NLP features
        feature_struct = (
            pl.col(text_column)
            .map_elements(
                lambda text: calculate_nlp_features(
                    text, features=features, prefix=prefix
                ),
                return_dtype=pl.Struct(
                    [
                        pl.Field(
                            f"{prefix}_feature_{feat}",
                            pl.Float64
                            if "avg" in feat or "diversity" in feat
                            else pl.Int64,
                        )
                        for feat in features
                    ]
                ),
            )
            .alias("nlp_features")
        )

        df = df.with_columns(feature_struct).unnest("nlp_features")

        # Add feature columns to output selection
        feature_cols = [f"{prefix}_feature_{feat}" for feat in features]
        to_select = [
            col
            for col in output_data_cols + feature_cols
            if col in df.collect_schema().names()
        ]
        to_select.append(SUBJECT_ID)

        return df.select(to_select)

    return fn
