"""A visit (segment) end before its start: an unknown end time, not a stay shorter than nothing.

Exports often fill an unknown end time with 00:00:00 on the start's date, so the end precedes a timed start. Left
as is, the `//end` event would come before the `//start` and reveal the visit's length at admission. Such an end
time is unknown: the end falls back to the end of its date (23:59:59). An end date before the start date leaves
no end on or after the start: the end is placed at the start.
"""

from datetime import date, datetime, timedelta
from pathlib import Path

import polars as pl
import pytest
from omop_run import run_omop
from test_visit_detail import _stage

from OMOP_MEDS.omop_versions import SUPPORTED_OMOP_VERSIONS
from OMOP_MEDS.postcheck import interval_counts, visit_intervals
from OMOP_MEDS.pre_meds_utils import (
    correct_end_before_start,
    count_end_before_start,
    null_unknown_midnight,
)

DAY = date(2020, 1, 2)
START = datetime(2020, 1, 2, 10)
END_OF_DAY = datetime(2020, 1, 2, 23, 59, 59)
#: name: (end date, end datetime, the end's time after the correction), each with a start at START.
CASES = {
    "midnight end on the start date": (DAY, datetime(2020, 1, 2), END_OF_DAY),
    "timed end before the start": (DAY, datetime(2020, 1, 2, 8), END_OF_DAY),
    "end date before the start date": (
        date(2020, 1, 1),
        datetime(2020, 1, 1, 12),
        START,
    ),
    "end date before the start date, no end time": (date(2020, 1, 1), None, START),
    "normal": (date(2020, 1, 4), datetime(2020, 1, 4, 9), datetime(2020, 1, 4, 9)),
    "end at the start": (DAY, START, START),
    "no end time": (DAY, None, END_OF_DAY),
    "no end": (None, None, None),
}
#: The `midnight_is_unknown_time` modes, as the rules `null_unknown_midnight` gets (None: every midnight is
#: unknown); False keeps every midnight, without `null_unknown_midnight`.
MODES = {
    "false": False,
    "true": None,
    "auto": {"visit_end_datetime": {"default": True, "types": {}}},
}


def _visits(prefix: str = "visit") -> pl.LazyFrame:
    end_dates, end_datetimes, _ = zip(*CASES.values())
    return pl.LazyFrame(
        {
            f"{prefix}_start_date": [DAY] * len(CASES),
            f"{prefix}_start_datetime": [START] * len(CASES),
            f"{prefix}_end_date": list(end_dates),
            f"{prefix}_end_datetime": list(end_datetimes),
        }
    )


def _end_time(df: pl.LazyFrame, prefix: str = "visit") -> list[datetime | None]:
    """The end's time as the spec resolves it: `$end_datetime ?? ($end_date @ 11:59:59 p.m.)`."""
    end_of_date = pl.col(f"{prefix}_end_date").cast(pl.Datetime("us")) + timedelta(
        hours=23, minutes=59, seconds=59
    )
    return (
        df.select(pl.coalesce(pl.col(f"{prefix}_end_datetime"), end_of_date))
        .collect()
        .to_series()
        .to_list()
    )


@pytest.mark.parametrize("mode", MODES)
@pytest.mark.parametrize("prefix", ["visit", "visit_detail"])
def test_an_end_before_the_start_moves_to_the_end_of_its_date_or_the_start(
    mode, prefix
):
    rules = MODES[mode]
    if rules:
        rules = {c.replace("visit", prefix, 1): r for c, r in rules.items()}
    visits = _visits(prefix)
    nulled = visits if rules is False else null_unknown_midnight(visits, rules)

    out = correct_end_before_start(nulled, prefix)

    assert _end_time(out, prefix) == [expected for *_, expected in CASES.values()]
    # A midnight end the midnight rules nulled already falls back to the end of its date.
    assert count_end_before_start(nulled, prefix) == (2 if rules is False else 1, 2)
    # The start and the other rows' end dates are unchanged.
    collected = out.collect()
    assert collected[f"{prefix}_start_datetime"].to_list() == [START] * len(CASES)
    assert collected[f"{prefix}_end_date"].to_list() == [
        DAY if expected == START and end_date < DAY else end_date
        for end_date, _, expected in CASES.values()
    ]


def test_a_date_only_start_is_at_the_start_of_its_date():
    """Without a start time, the start is 00:00 of its date: an end later that day is no end before it."""
    visits = _visits().with_columns(visit_start_datetime=None)
    out = correct_end_before_start(visits, "visit")
    assert count_end_before_start(visits, "visit") == (0, 2)
    assert _end_time(out) == [
        datetime(2020, 1, 2),
        datetime(2020, 1, 2, 8),
        datetime(2020, 1, 2),
        datetime(2020, 1, 2),
        datetime(2020, 1, 4, 9),
        START,
        END_OF_DAY,
        None,
    ]


def test_text_columns_are_parsed():
    """CSV columns outside the CDM schema stay text."""
    visits = _visits().with_columns(pl.all().cast(pl.Utf8))
    out = correct_end_before_start(visits, "visit")
    assert out.collect_schema()["visit_end_datetime"] == pl.Datetime("us")
    assert out.collect()["visit_end_date"].to_list()[2] == "2020-01-02"
    assert count_end_before_start(visits, "visit") == (2, 2)


def test_tables_without_the_interval_columns_are_unchanged():
    visits = _visits().drop("visit_end_datetime")
    assert correct_end_before_start(visits, "visit") is visits
    assert count_end_before_start(visits, "visit") == (0, 0)


#: The cases staged in the demo, relative to each row's start date D, with a start at D 10:00:
#: (end date offset in days, end time or None, expected end: (day offset, time)).
STAGED = [
    (0, "00:00:00", (0, "23:59:59")),
    (0, "08:00:00", (0, "23:59:59")),
    (-1, "12:00:00", (0, "10:00:00")),
    (2, "09:00:00", (2, "09:00:00")),
    (0, None, (0, "23:59:59")),
]


def _stage_ends_before_starts(version: str, raw: Path) -> pl.DataFrame:
    """The demo with visit_detail segments, the first visits and their segments given the ends of STAGED."""
    segments = _stage(version, raw)
    ids = segments["visit_occurrence_id"].head(len(STAGED)).cast(pl.Utf8).to_list()
    cases = pl.DataFrame(
        {
            "visit_occurrence_id": ids,
            "end_offset": [o for o, _, _ in STAGED],
            "end_time": [t for _, t, _ in STAGED],
        }
    )

    def with_ends(fp: Path, prefix: str) -> None:
        df = pl.read_csv(fp, infer_schema=False)
        start_date = pl.col(f"{prefix}_start_date").str.to_date()
        end_date = (start_date + pl.duration(days=pl.col("end_offset"))).cast(pl.Utf8)
        staged = pl.col("end_offset").is_not_null()
        df.join(cases, on="visit_occurrence_id", how="left").with_columns(
            pl.when(staged)
            .then(pl.col(f"{prefix}_start_date") + " 10:00:00")
            .otherwise(pl.col(f"{prefix}_start_datetime"))
            .alias(f"{prefix}_start_datetime"),
            pl.when(staged)
            .then(end_date)
            .otherwise(pl.col(f"{prefix}_end_date"))
            .alias(f"{prefix}_end_date"),
            pl.when(staged)
            .then(end_date + " " + pl.col("end_time"))
            .otherwise(pl.col(f"{prefix}_end_datetime"))
            .alias(f"{prefix}_end_datetime"),
        ).select(df.columns).write_csv(fp)

    with_ends(raw / "visit_occurrence.csv", "visit")
    with_ends(raw / "visit_detail.csv", "visit_detail")
    return cases.with_columns(
        pl.col("visit_occurrence_id").cast(pl.Int64),
        expected_offset=pl.Series([e[0] for *_, e in STAGED]),
        expected_time=pl.Series([e[1] for *_, e in STAGED]),
    )


@pytest.mark.parametrize(
    "version, mode",
    [(v, "false") for v in SUPPORTED_OMOP_VERSIONS]
    + [("5.4", "true"), ("5.4", "auto")],
)
def test_no_visit_ends_before_it_starts(tmp_path: Path, version, mode):
    cases = _stage_ends_before_starts(version, tmp_path / "raw")
    run_omop(
        tmp_path / "out",
        tmp_path / "raw",
        "skip_stages=[sumeds_enrich]",
        f"overrides=['++stage_cfg.midnight_is_unknown_time={mode}']",
        env={"OMOP_VERSION": version},
    )
    events = pl.concat(
        [
            pl.read_parquet(fp)
            for fp in sorted((tmp_path / "out" / "data").rglob("*.parquet"))
        ]
    )

    for table in ("visit_occurrence", "visit_detail"):
        rows = events.filter(pl.col("table_name") == table)
        side = pl.col("code").str.extract(r"//(start|end)$")
        intervals = (
            rows.filter(side.is_not_null())
            .group_by("subject_id", "visit_occurrence_id")
            .agg(
                start=pl.col("time").filter(side == "start").min(),
                end=pl.col("time").filter(side == "end").max(),
                n=pl.len(),
            )
        )
        assert intervals.height >= len(STAGED)
        # No visit or segment ends before it starts, as the post-check checks real builds.
        counts = interval_counts(visit_intervals(events.lazy(), table).collect())
        assert counts["end_before_start"] == 0, table

        staged = intervals.join(cases, on="visit_occurrence_id")
        assert staged.height == len(STAGED), table
        expected = (
            (pl.col("start").dt.date() + pl.duration(days=pl.col("expected_offset")))
            .dt.strftime("%Y-%m-%d ")
            .add(pl.col("expected_time"))
        )
        assert staged.select(
            (pl.col("end").dt.strftime("%Y-%m-%d %H:%M:%S") == expected).all()
        ).item(), table
        assert staged.select((pl.col("start").dt.time() == pl.time(10)).all()).item(), (
            table
        )
