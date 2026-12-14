"""An opt-in filter of implausible event times in the MEDS output: placeholder and future dates.

OMOP exports carry dates no prediction should see: placeholders far in the past (an observation in 1800, a birth
year of 1900) or the future (a visit in 2122), scheduled appointments and planned drug ends after the export date,
and events before the person's birth. The post-check (`OMOP_MEDS.postcheck`, checks `life` and `after_release`)
reports them; this module drops them, with these options of `omop_codes_metadata` (all off by default):

- `event_time_min`: drop timed events before this date or time (`before_min`);
- `event_time_max`: drop timed events after this time; a date is the end of that day, and `dataset_version` takes
  the build's `dataset_version` (`after_max`);
- `drop_events_before_birth` with `birth_margin_days`: drop timed events earlier than the subject's `MEDS_BIRTH`
  time minus the margin (`before_birth`);
- `report_placeholder_birth_years`: the persons born in these years, or before `event_time_min`'s year, are counted
  (never dropped).

Untimed (static) events and the `MEDS_BIRTH` and `MEDS_DEATH` events are never dropped. An event that breaks several
rules is counted once, under the first of `REASONS`. The stage applies the filter in its one rewrite of the data
shards (`OMOP_MEDS.data_shards.finish_data_shards`); `omop-meds-filter-times` (`main`) applies it to an existing
build; `filter_event_times` applies it to one frame of events.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import re
import shutil
from collections.abc import Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, time
from pathlib import Path
from typing import Any

import polars as pl

logger = logging.getLogger(__name__)

#: Why an event is dropped, in the order they are checked.
REASONS = ("before_min", "after_max", "before_birth")
#: The codes that are never dropped: the subject's anchors, which the post-check also leaves out of its life checks.
PROTECTED_CODES = ("MEDS_BIRTH", "MEDS_DEATH")
#: The options of `omop_codes_metadata` that set the filter (`resolve_window`).
WINDOW_OPTIONS = (
    "event_time_min",
    "event_time_max",
    "drop_events_before_birth",
    "birth_margin_days",
    "report_placeholder_birth_years",
)
#: The `event_time_max` value that takes the build's `dataset_version`.
DATASET_VERSION = "dataset_version"
#: The `metadata/dataset.json` key (in the `omop_meds` block) of the filter's settings and counts.
RECORD_KEY = "event_time_window"
#: The table of an event without a `source_block`.
NO_TABLE = "<none>"


def _parse_time(value: Any, end_of_day: bool, option: str) -> datetime:
    """A naive datetime from an ISO date or datetime (a `date` or `datetime` too); a date is the start of its day,
    or with `end_of_day` its last microsecond.

    Examples:
        >>> _parse_time("1900-01-01", False, "event_time_min")
        datetime.datetime(1900, 1, 1, 0, 0)
        >>> _parse_time("2026-12-11", True, "event_time_max")
        datetime.datetime(2026, 12, 11, 23, 59, 59, 999999)
        >>> _parse_time("2026-12-11T08:30", True, "event_time_max")
        datetime.datetime(2026, 12, 11, 8, 30)
    """
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, date):
        parsed = datetime.combine(value, time.max if end_of_day else time.min)
    else:
        text = str(value).strip()
        try:
            if re.fullmatch(r"\d{4}-\d{2}-\d{2}", text):
                parsed = datetime.combine(
                    date.fromisoformat(text), time.max if end_of_day else time.min
                )
            else:
                parsed = datetime.fromisoformat(text)
        except ValueError:
            raise ValueError(
                f"{option}: {value!r} is not an ISO date (YYYY-MM-DD) or datetime (YYYY-MM-DDTHH:MM:SS)."
            ) from None
    if parsed.tzinfo is not None:
        raise ValueError(
            f"{option}: {value!r} has a time zone; MEDS times have none, give a local time."
        )
    return parsed


@dataclass(frozen=True)
class TimeWindow:
    """The resolved settings of the filter: `time_min` and `time_max` (None: no bound), `drop_before_birth` with
    `birth_margin_days`, `placeholder_birth_years`, and `time_max_from` (`dataset_version` when `time_max` came from
    it). `to_dict` gives its JSON form, which `from_dict` reads back (a recorded `event_time_window` block too)."""

    time_min: datetime | None = None
    time_max: datetime | None = None
    drop_before_birth: bool = False
    birth_margin_days: int = 0
    placeholder_birth_years: tuple[int, ...] = field(default=(1900,))
    time_max_from: str | None = None

    @property
    def active(self) -> bool:
        """Whether the filter drops anything: a bound is set, or events before birth are dropped."""
        return (
            self.time_min is not None
            or self.time_max is not None
            or self.drop_before_birth
        )

    def to_dict(self) -> dict[str, Any]:
        return {
            "event_time_min": self.time_min.isoformat() if self.time_min else None,
            "event_time_max": self.time_max.isoformat() if self.time_max else None,
            "event_time_max_from": self.time_max_from,
            "drop_events_before_birth": self.drop_before_birth,
            "birth_margin_days": self.birth_margin_days,
            "report_placeholder_birth_years": list(self.placeholder_birth_years),
        }

    @classmethod
    def from_dict(cls, d: Mapping[str, Any]) -> TimeWindow:
        return cls(
            time_min=_parse_time(d["event_time_min"], False, "event_time_min")
            if d.get("event_time_min")
            else None,
            time_max=_parse_time(d["event_time_max"], True, "event_time_max")
            if d.get("event_time_max")
            else None,
            drop_before_birth=bool(d.get("drop_events_before_birth", False)),
            birth_margin_days=int(d.get("birth_margin_days") or 0),
            placeholder_birth_years=tuple(
                int(y) for y in d.get("report_placeholder_birth_years") or ()
            ),
            time_max_from=d.get("event_time_max_from"),
        )


def resolve_window(
    options: Mapping[str, Any], dataset: Mapping[str, Any] | None = None
) -> TimeWindow:
    """The filter of the stage options `options` (`event_time_min`, `event_time_max`, `drop_events_before_birth`,
    `birth_margin_days`, `report_placeholder_birth_years`; missing ones are off). `event_time_max: dataset_version`
    takes `dataset`'s (`metadata/dataset.json`) `dataset_version`, which must then be an ISO date or datetime.

    Examples:
        >>> w = resolve_window({"event_time_min": "1900-01-01", "event_time_max": "dataset_version"},
        ...                    {"dataset_version": "2026-12-11"})
        >>> w.time_min, w.time_max, w.time_max_from, w.active
        (datetime.datetime(1900, 1, 1, 0, 0), datetime.datetime(2026, 12, 11, 23, 59, 59, 999999), 'dataset_version', True)
        >>> resolve_window({}).active
        False
        >>> resolve_window({"event_time_max": "dataset_version"}, {"dataset_version": "unknown:0.8.0"})
        Traceback (most recent call last):
        ...
        ValueError: event_time_max: dataset_version needs the build's dataset_version to be a date (YYYY-MM-DD) or datetime, e.g. the export date given as `dataset_version=2026-12-11`; it is 'unknown:0.8.0'. Or give the date itself.
    """
    raw_max = options.get("event_time_max")
    time_max_from = None
    if raw_max is not None and str(raw_max).strip() == DATASET_VERSION:
        version = (dataset or {}).get(DATASET_VERSION)
        try:
            if version is None:
                raise ValueError
            raw_max = _parse_time(version, True, "event_time_max")
        except ValueError:
            raise ValueError(
                "event_time_max: dataset_version needs the build's dataset_version to be a date (YYYY-MM-DD) or "
                "datetime, e.g. the export date given as `dataset_version=2026-12-11`; it is "
                f"{version!r}. Or give the date itself."
            ) from None
        time_max_from = DATASET_VERSION
    years = options.get("report_placeholder_birth_years")
    if years is None:
        years = ()
    elif isinstance(years, int | str):
        years = (years,)
    margin = int(options.get("birth_margin_days") or 0)
    if margin < 0:
        raise ValueError(f"birth_margin_days: {margin} is negative.")
    return TimeWindow(
        time_min=_parse_time(options["event_time_min"], False, "event_time_min")
        if options.get("event_time_min") is not None
        else None,
        time_max=_parse_time(raw_max, True, "event_time_max")
        if raw_max is not None
        else None,
        drop_before_birth=bool(options.get("drop_events_before_birth", False)),
        birth_margin_days=margin,
        placeholder_birth_years=tuple(int(y) for y in years),
        time_max_from=time_max_from,
    )


def birth_times(df: pl.DataFrame | pl.LazyFrame) -> pl.DataFrame:
    """Each subject's `MEDS_BIRTH` time (`subject_id`, `birth`; the earliest if there are several)."""
    return (
        df.lazy()
        .filter((pl.col("code") == "MEDS_BIRTH") & pl.col("time").is_not_null())
        .group_by("subject_id")
        .agg(birth=pl.col("time").min())
        .collect()
    )


def filter_event_times(
    df: pl.DataFrame,
    window: TimeWindow | Mapping[str, Any],
    births: pl.DataFrame | None = None,
) -> tuple[pl.DataFrame, dict[str, Any]]:
    """Drop the events of `df` (MEDS events: `subject_id`, `time`, `code`, and `source_block` for the counts) that
    `window` (a `TimeWindow`, or its `to_dict` form) rules out; returns the events kept, in their order, and the
    counts: per table (from `source_block`) and reason (`REASONS`) the events `dropped`, and the
    `placeholder_birth_persons`, born in a `placeholder_birth_years` year or before `time_min`'s year.

    `births` (`subject_id`, `birth`) are the subjects' birth times, by default `birth_times(df)`: a subject's
    events must all be in `df`, as in a MEDS data shard. Untimed events and `PROTECTED_CODES` are kept.

    Examples:
        >>> from datetime import datetime as dt
        >>> df = pl.DataFrame({
        ...     "subject_id": [1, 1, 1, 1, 1, 1, 2],
        ...     "time": [None, dt(1990, 1, 1), dt(1800, 1, 1), dt(1989, 6, 1), dt(2030, 1, 1), dt(2020, 1, 1),
        ...              dt(1900, 1, 1)],
        ...     "code": ["GENDER//F", "MEDS_BIRTH", "LOINC//1", "LOINC//2", "Visit//OP", "LOINC//3", "MEDS_BIRTH"],
        ...     "source_block": ["person/gender", "person/birth", "observation/observation",
        ...                      "measurement/measurement", "visit_occurrence/visit", "measurement/measurement",
        ...                      "person/birth"],
        ... })
        >>> window = TimeWindow(dt(1900, 1, 1), dt(2026, 12, 11, 23, 59, 59), True, 0)
        >>> kept, counts = filter_event_times(df, window)
        >>> kept["code"].to_list()
        ['GENDER//F', 'MEDS_BIRTH', 'LOINC//3', 'MEDS_BIRTH']
        >>> counts
        {'dropped': {'measurement': {'before_birth': 1}, 'observation': {'before_min': 1}, 'visit_occurrence': {'after_max': 1}}, 'placeholder_birth_persons': 1}
        >>> filter_event_times(df, TimeWindow(drop_before_birth=True, birth_margin_days=270))[1]["dropped"]
        {'observation': {'before_birth': 1}}
    """
    if not isinstance(window, TimeWindow):
        window = TimeWindow.from_dict(window)
    if births is None:
        births = birth_times(df)
    t = pl.col("time")
    reason = pl.when(t.is_null() | pl.col("code").is_in(PROTECTED_CODES)).then(
        pl.lit(None, pl.String)
    )
    if window.time_min is not None:
        reason = reason.when(t < window.time_min).then(pl.lit("before_min"))
    if window.time_max is not None:
        reason = reason.when(t > window.time_max).then(pl.lit("after_max"))
    if window.drop_before_birth:
        reason = reason.when(
            t < pl.col("birth") - pl.duration(days=window.birth_margin_days)
        ).then(pl.lit("before_birth"))
    reason = reason.otherwise(pl.lit(None, pl.String))

    from .utils import event_table

    # Only the columns the rules read are joined to the births (one row per event, in order), not the whole frame.
    events = df.lazy().select(
        "subject_id",
        "time",
        "code",
        event_table(df.schema).fill_null(NO_TABLE).alias("table_name"),
    )
    if window.drop_before_birth:
        events = events.join(
            births.lazy().select("subject_id", pl.col("birth").cast(df.schema["time"])),
            on="subject_id",
            how="left",
            maintain_order="left",
        )
    reasons = events.select("table_name", reason.alias("reason")).collect()
    if reasons.height != df.height:
        raise RuntimeError(
            "Joining the birth times changed the number of events: a subject has two birth rows."
        )
    by = (
        reasons.filter(pl.col("reason").is_not_null())
        .group_by("table_name", "reason")
        .len()
        .sort("table_name", "reason")
    )
    dropped: dict[str, dict[str, int]] = {}
    for table, why, n in by.iter_rows():
        dropped.setdefault(table, {})[why] = int(n)
    if dropped:
        df = df.filter(reasons["reason"].is_null())
    year = pl.col("birth").dt.year()
    placeholder = year.is_in(list(window.placeholder_birth_years))
    if window.time_min is not None:
        placeholder = placeholder | (year < window.time_min.year)
    persons = births.select(placeholder.sum()).item() if births.height else 0
    return df, {"dropped": dropped, "placeholder_birth_persons": int(persons)}


def merge_counts(
    total: dict[str, Any] | None, counts: Mapping[str, Any]
) -> dict[str, Any]:
    """`total` plus the `filter_event_times` counts `counts` (of another shard)."""
    total = total or {"dropped": {}, "placeholder_birth_persons": 0}
    for table, reasons in counts.get("dropped", {}).items():
        for why, n in reasons.items():
            here = total["dropped"].setdefault(table, {})
            here[why] = here.get(why, 0) + int(n)
    total["placeholder_birth_persons"] += int(
        counts.get("placeholder_birth_persons", 0)
    )
    return total


def window_record(
    window: TimeWindow, counts: Mapping[str, Any], applied_by: str
) -> dict[str, Any]:
    """The `RECORD_KEY` block of `metadata/dataset.json`: the settings, the events dropped in all, per reason and
    per table and reason, the placeholder birth year persons, and what applied it (`applied_by`)."""
    dropped = {t: dict(sorted(r.items())) for t, r in sorted(counts["dropped"].items())}
    return {
        **window.to_dict(),
        "events_dropped": sum(n for r in dropped.values() for n in r.values()),
        "events_dropped_by_reason": {
            why: s
            for why in REASONS
            if (s := sum(r.get(why, 0) for r in dropped.values()))
        },
        "events_dropped_by_table": dropped,
        "placeholder_birth_year_persons": counts["placeholder_birth_persons"],
        "applied_by": applied_by,
    }


def log_counts(record: Mapping[str, Any], prefix: str, verb: str = "Dropped") -> None:
    """Log the counts of a `window_record` block."""
    logger.info(
        f"{prefix}: {verb} {record['events_dropped']:,} events with implausible times "
        f"(min {record['event_time_min']}, max {record['event_time_max']}, before birth "
        f"{record['drop_events_before_birth']} with a margin of {record['birth_margin_days']} days)."
    )
    for table, reasons in record["events_dropped_by_table"].items():
        logger.info(
            f"{prefix}:   {table}: "
            + ", ".join(f"{why} {n:,}" for why, n in reasons.items())
        )
    logger.info(
        f"{prefix}: {record['placeholder_birth_year_persons']:,} persons have a placeholder birth year (in "
        f"{record['report_placeholder_birth_years']} or before event_time_min's year); they are kept."
    )


def record_in_dataset(meds_dir: Path, record: Mapping[str, Any]) -> bool:
    """Write `record` as `omop_meds.event_time_window` in `meds_dir`'s `metadata/dataset.json`, keeping the rest;
    False (with a warning) when there is none."""
    fp = meds_dir / "metadata" / "dataset.json"
    if not fp.is_file():
        logger.warning(f"No {fp}: the filter's counts are not recorded.")
        return False
    dataset = json.loads(fp.read_text())
    dataset.setdefault("omop_meds", {})[RECORD_KEY] = dict(record)
    tmp = fp.with_name(f".{fp.name}.tmp")
    tmp.write_text(json.dumps(dataset))
    os.replace(tmp, fp)
    return True


def _with_earlier(
    record: dict[str, Any], omop_meds: Mapping[str, Any]
) -> dict[str, Any]:
    """`record` with the drops of an earlier filter of the same build (`omop_meds`'s `RECORD_KEY` block) added, so
    a second pass, which finds nothing more to drop, does not record that nothing was dropped. Earlier settings
    that differ are kept as `earlier_settings`; the placeholder birth year persons are this pass's count."""
    earlier = omop_meds.get(RECORD_KEY)
    if not earlier:
        return record
    total = merge_counts(
        {
            "dropped": {
                t: dict(r)
                for t, r in earlier.get("events_dropped_by_table", {}).items()
            },
            "placeholder_birth_persons": 0,
        },
        {"dropped": record["events_dropped_by_table"]},
    )
    total["placeholder_birth_persons"] = record["placeholder_birth_year_persons"]
    window = TimeWindow.from_dict(record)
    out = window_record(window, total, record["applied_by"])
    settings = list(earlier.get("earlier_settings", []))
    previous = TimeWindow.from_dict(earlier).to_dict() | {
        "applied_by": earlier.get("applied_by")
    }
    if TimeWindow.from_dict(earlier) != window:
        settings.append(previous)
    if settings:
        out["earlier_settings"] = settings
    return out


def main(argv: list[str] | None = None) -> None:
    """`omop-meds-filter-times`: apply the filter to the data shards of an existing MEDS build, in place."""
    from .data_shards import finish_data_shards

    parser = argparse.ArgumentParser(
        prog="omop-meds-filter-times",
        description="Drop events with implausible times (placeholder, future, before birth) from an existing MEDS "
        "build, in place, without converting again; static, MEDS_BIRTH and MEDS_DEATH events are kept, and no "
        "person is dropped. Prints and records aggregate counts only.",
    )
    parser.add_argument(
        "--meds-dir",
        type=Path,
        required=True,
        help="the build (with data/ and metadata/)",
    )
    parser.add_argument(
        "--event-time-min",
        help="drop timed events before this ISO date or datetime (e.g. 1900-01-01)",
    )
    parser.add_argument(
        "--event-time-max",
        help="drop timed events after this ISO datetime, or the end of this date; `dataset_version` takes the "
        "build's dataset_version",
    )
    parser.add_argument(
        "--drop-events-before-birth",
        action="store_true",
        help="drop timed events before the subject's MEDS_BIRTH (minus --birth-margin-days)",
    )
    parser.add_argument(
        "--birth-margin-days",
        type=int,
        default=0,
        help="keep events up to this many days before birth (e.g. 270 for prenatal records; default 0)",
    )
    parser.add_argument(
        "--report-placeholder-birth-years",
        type=int,
        nargs="*",
        default=[1900],
        help="count the persons born in these years (default 1900)",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="only count what would be dropped; nothing is written",
    )
    parser.add_argument(
        "--workers",
        type=int,
        default=0,
        help="shards rewritten at once (default 0: as many as the job's CPUs and memory allow; 1: in this "
        "process)",
    )
    parser.add_argument(
        "--work-dir",
        type=Path,
        help="where the resume manifest is kept (default: metadata/.filter_times in the build, removed when done)",
    )
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO, format="%(levelname)s: %(message)s")
    if not (args.meds_dir / "data").is_dir():
        parser.error(f"{args.meds_dir} has no data/ folder")
    dataset_fp = args.meds_dir / "metadata" / "dataset.json"
    dataset = json.loads(dataset_fp.read_text()) if dataset_fp.is_file() else {}
    try:
        window = resolve_window(
            {
                "event_time_min": args.event_time_min,
                "event_time_max": args.event_time_max,
                "drop_events_before_birth": args.drop_events_before_birth,
                "birth_margin_days": args.birth_margin_days,
                "report_placeholder_birth_years": args.report_placeholder_birth_years,
            },
            dataset,
        )
    except ValueError as e:
        parser.error(str(e))
    if not window.active:
        parser.error(
            "nothing to filter: give --event-time-min, --event-time-max or --drop-events-before-birth"
        )
    work_dir = None
    if not args.dry_run:
        work_dir = args.work_dir or args.meds_dir / "metadata" / ".filter_times"
    _, _, counts = finish_data_shards(
        args.meds_dir,
        [],
        [],
        work_dir=work_dir,
        max_workers=args.workers,
        window=window,
        count_only=args.dry_run,
    )
    record = window_record(window, counts, "omop-meds-filter-times")
    prog = "omop-meds-filter-times"
    log_counts(record, prog, "Would drop" if args.dry_run else "Dropped")
    if args.dry_run:
        print(json.dumps(record, indent=2))
        return
    record_in_dataset(
        args.meds_dir, _with_earlier(record, dataset.get("omop_meds", {}))
    )
    if args.work_dir is None and work_dir is not None:
        shutil.rmtree(work_dir, ignore_errors=True)
    print(json.dumps(record, indent=2))


if __name__ == "__main__":
    main()
