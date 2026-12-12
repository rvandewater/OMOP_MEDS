"""A visit (segment) end before its start: an unknown end time, not a stay shorter than nothing.

Exports often fill an unknown end time with 00:00:00 on the start's date, so the end precedes a timed start. Left
as is, the `//end` event would come before the `//start` and reveal the visit's length at admission. Such an end
time is unknown: the end falls back to the end of its date (23:59:59). An end date before the start date leaves
no end on or after the start: the end is placed at the start.
"""

import json
import logging
from datetime import date, datetime, timedelta
from pathlib import Path

import polars as pl
import pytest
import yaml
from helpers import (
    VISIT_DETAIL_SEGMENTS,
    assert_same_pre_meds,
    run_pre_meds_stage,
    stage_local_demo_omop,
    stage_visit_details,
)
from omegaconf import OmegaConf
from omop_schema.utils import get_schema_loader
from omop_run import run_omop

from OMOP_MEDS import EVENT_CFG
from OMOP_MEDS.omop_versions import SUPPORTED_OMOP_VERSIONS, load_pre_meds_tables
from OMOP_MEDS.postcheck import (
    interval_counts,
    postcheck,
    read_events,
    visit_intervals,
)
from OMOP_MEDS.pre_meds import main as pre_meds_main
from OMOP_MEDS.pre_meds_data_loader import load_raw_file
from OMOP_MEDS.pre_meds_utils import (
    correct_end_before_start,
    count_end_before_start,
    null_unknown_midnight,
)
from OMOP_MEDS.stages import pre_meds_config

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
    segments = stage_visit_details(version, raw)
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


#: The version run through the whole ETL; the others give the same pre-MEDS tables, so the same events
#: (`test_every_version_corrects_the_ends_alike`).
VERSION = "5.4"


@pytest.mark.parametrize("version, mode", [(VERSION, m) for m in list(MODES)])
def test_no_visit_ends_before_it_starts(tmp_path: Path, version, mode):
    cases = _stage_ends_before_starts(version, tmp_path / "raw")
    run_omop(
        tmp_path / "out",
        tmp_path / "raw",
        "skip_stages=[sumeds_enrich]",
        f"overrides=['++stage_cfg.midnight_is_unknown_time={mode}']",
        env={"OMOP_VERSION": version},
    )
    events = read_events(tmp_path / "out")

    for table in ("visit_occurrence", "visit_detail"):
        intervals = visit_intervals(events.lazy(), table).collect()
        assert intervals.height >= len(STAGED)
        # No visit or segment ends before it starts, as the post-check checks real builds.
        assert interval_counts(intervals)["end_before_start"] == 0, table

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


@pytest.mark.parametrize("version", sorted(set(SUPPORTED_OMOP_VERSIONS) - {VERSION}))
def test_every_version_corrects_the_ends_alike(tmp_path: Path, version):
    """The visit and visit_detail columns staged are the same in every CDM version (pre-MEDS gives the visit
    columns 5.4 renamed their 5.4 names): so are the pre-MEDS tables, and the events
    `test_no_visit_ends_before_it_starts` checks for VERSION (`helpers.assert_same_pre_meds`)."""
    pre_meds = {}
    for v in (version, VERSION):
        _stage_ends_before_starts(v, tmp_path / f"raw_{v}")
        pre_meds[v] = run_pre_meds_stage(
            tmp_path / f"raw_{v}",
            tmp_path / f"pre_meds_{v}",
            omop_version=v,
            midnight_is_unknown_time="false",
        )
    assert pl.read_parquet(pre_meds[version] / "visit_detail.parquet").height == len(
        VISIT_DETAIL_SEGMENTS
    )
    assert_same_pre_meds(pre_meds[version], pre_meds[VERSION])


#: Visits whose times a site takes from extension columns (`start_datetime_cols`, `end_datetime_cols`), relative to
#: each visit's start date D as (day offset, time): the CDM start time on D, the CDM end, the listed check-in,
#: admission and check-out, and the start and end the visit gets, with every midnight an unknown time (an end
#: without a time is at 23:59:59 of its date).
LISTED = {
    "listed times": (
        "00:00:00", (1, "00:00:00"), (0, "08:15:00"), None, (1, "14:30:00"),
        (0, "08:15:00"), (1, "14:30:00"),
    ),
    "the second listed start": (
        "00:00:00", (1, "00:00:00"), None, (0, "11:00:00"), None,
        (0, "11:00:00"), (1, "23:59:59"),
    ),
    "no listed times": (
        "10:00:00", (1, "11:00:00"), None, None, None,
        (0, "10:00:00"), (1, "11:00:00"),
    ),
    # Corrected as a CDM end time before the start: the end of its date, the listed check-out's.
    "listed end before the listed start": (
        "00:00:00", (2, "00:00:00"), (0, "15:00:00"), None, (0, "09:00:00"),
        (0, "15:00:00"), (0, "23:59:59"),
    ),
    # Corrected as a CDM end date before the start date: the end at the start.
    "listed start after the CDM end date": (
        "00:00:00", (0, "00:00:00"), (1, "01:00:00"), None, None,
        (1, "01:00:00"), (1, "01:00:00"),
    ),
}  # fmt: skip
#: A milestone of each LISTED visit (`milestone_datetime_cols`) as (day offset, time), and whether it is kept: one
#: before the listed start (after the CDM one), one at the start, an unknown midnight, one after the end, none.
ROOMED = [
    ((0, "07:00:00"), False),
    ((0, "11:00:00"), True),
    ((1, "00:00:00"), False),
    ((1, "03:00:00"), True),
    (None, False),
]
LISTED_COLS = {
    "start_datetime_cols": ["xtn_check_in_datetime", "xtn_admission_datetime"],
    "end_datetime_cols": ["xtn_check_out_datetime"],
    "milestone_datetime_cols": ["xtn_roomed_datetime"],
}
#: Where the start and end of each visit of LISTED come from (`visit_{start,end}_datetime_source`).
LISTED_SOURCES = [
    ("xtn_check_in_datetime", "xtn_check_out_datetime"),
    ("xtn_admission_datetime", "date"),
    ("visit_start_datetime", "visit_end_datetime"),
    ("xtn_check_in_datetime", "end_of_date"),
    ("xtn_check_in_datetime", "moved_to_start"),
]


def _stage_listed_times(raw: Path, parquet: bool = False) -> pl.DataFrame:
    """The demo (OMOP 5.3) with its first visits given the times of LISTED, and a site pre-MEDS config that lists
    the extension columns; returns those visits' ids, expected start and end, and the milestone kept."""
    stage_local_demo_omop(raw)
    fp = raw / "visit_occurrence.csv"
    visits = pl.read_csv(fp, infer_schema=False)
    ids = visits["visit_occurrence_id"].sort().head(len(LISTED)).to_list()
    start_date = dict(zip(visits["visit_occurrence_id"], visits["visit_start_date"]))

    def at(vid: str, when: tuple[int, str] | None) -> str | None:
        if when is None:
            return None
        day = date.fromisoformat(start_date[vid]) + timedelta(days=when[0])
        return f"{day} {when[1]}"

    rows = []
    for vid, (cdm_start, cdm_end, check_in, admission, check_out, start, end), (
        roomed,
        kept,
    ) in zip(ids, LISTED.values(), ROOMED):
        rows.append(
            {
                "visit_occurrence_id": vid,
                "visit_start_datetime": at(vid, (0, cdm_start)),
                "visit_end_date": at(vid, cdm_end)[:10],
                "visit_end_datetime": at(vid, cdm_end),
                "xtn_check_in_datetime": at(vid, check_in),
                "xtn_admission_datetime": at(vid, admission),
                "xtn_check_out_datetime": at(vid, check_out),
                "xtn_roomed_datetime": at(vid, roomed),
                "start": datetime.fromisoformat(at(vid, start)),
                "end": datetime.fromisoformat(at(vid, end)),
                "roomed": datetime.fromisoformat(at(vid, roomed)) if kept else None,
            }
        )
    staged = pl.DataFrame(
        rows,
        schema_overrides={"xtn_admission_datetime": pl.Utf8, "roomed": pl.Datetime},
    )
    xtn = [c for cols in LISTED_COLS.values() for c in cols]
    visits = visits.with_columns(pl.lit(None, pl.Utf8).alias(c) for c in xtn).update(
        staged.drop("start", "end", "roomed"), on="visit_occurrence_id"
    )
    visits.write_csv(fp)
    if parquet:
        typed = load_raw_file(fp, get_schema_loader(5.3)).collect()
        typed.with_columns(pl.col(xtn).str.to_datetime()).write_parquet(
            raw / "visit_occurrence.parquet"
        )
        fp.unlink()
    block = load_pre_meds_tables("5.3").visit_occurrence
    OmegaConf.save(
        {"visit_occurrence": {**OmegaConf.to_container(block), **LISTED_COLS}},
        raw.parent / "site.yaml",
    )
    return staged.select(
        pl.col("visit_occurrence_id").cast(pl.Int64), "start", "end", "roomed"
    )


def test_listed_times_are_taken_before_the_end_before_start_correction(
    tmp_path: Path,
):
    """A site's extension times replace the CDM ones before the correction and the billing guard see them."""
    raw = tmp_path / "raw"
    expected = _stage_listed_times(raw)
    # A billing record in the first visit, timed between its listed start and end: moved to the listed end.
    observations = pl.read_csv(raw / "observation.csv", infer_schema=False)
    first = expected.row(0, named=True)
    billed = observations.head(1).with_columns(
        observation_id=pl.lit("-1"),
        value_as_string=pl.lit("billed"),
        person_id=pl.lit(
            pl.read_csv(raw / "visit_occurrence.csv", infer_schema=False)
            .filter(pl.col("visit_occurrence_id") == str(first["visit_occurrence_id"]))
            .item(0, "person_id")
        ),
        visit_occurrence_id=pl.lit(str(first["visit_occurrence_id"])),
        observation_type_concept_id=pl.lit("32821"),  # EHR billing record
        observation_date=pl.lit(str(first["start"].date())),
        observation_datetime=pl.lit(str(first["start"] + timedelta(minutes=30))),
    )
    pl.concat([observations, billed]).write_csv(raw / "observation.csv")

    pre_meds_main(
        pre_meds_config(
            raw,
            tmp_path / "pre_MEDS",
            pre_meds_config=str(tmp_path / "site.yaml"),
            midnight_is_unknown_time=True,
        )
    )

    visits = pl.read_parquet(tmp_path / "pre_MEDS" / "visit_occurrence.parquet")
    end_of_date = pl.col("visit_end_date").cast(pl.Datetime("us")) + timedelta(
        hours=23, minutes=59, seconds=59
    )
    got = expected.join(
        visits.select(
            pl.col("visit_occurrence_id").cast(pl.Int64),
            pl.coalesce("visit_start_datetime", "visit_start_date").alias("start"),
            pl.coalesce("visit_end_datetime", end_of_date).alias("end"),
            pl.col("visit_start_date").alias("start_date"),
        ),
        on="visit_occurrence_id",
        suffix="_got",
        maintain_order="left",
    )
    # The start date follows a listed start's.
    assert got.select("start_got", "end_got", "start_date").rows() == [
        (start, end, start.date()) for start, end in got.select("start", "end").rows()
    ]
    sources = ["visit_start_datetime_source", "visit_end_datetime_source"]
    assert (
        expected.join(
            visits.select(pl.col("visit_occurrence_id").cast(pl.Int64), *sources),
            on="visit_occurrence_id",
            maintain_order="left",
        )
        .select(sources)
        .rows()
        == LISTED_SOURCES
    )
    # Only a table with custom times gets the source columns.
    assert not [
        (fp.name, c)
        for fp in (tmp_path / "pre_MEDS").glob("*.parquet")
        if fp.name != "visit_occurrence.parquet"
        for c in pl.read_parquet_schema(fp)
        if c.endswith("_datetime_source")
    ]
    observation = pl.read_parquet(tmp_path / "pre_MEDS" / "observation.parquet")
    moved = observation.filter(pl.col("value_as_string") == "billed")
    assert moved["observation_datetime"].to_list() == [first["end"]]


def test_a_milestone_before_the_final_start_is_nulled(tmp_path: Path, caplog):
    """A listed milestone before its visit's start, as the listed start columns and the correction leave it, is
    nulled and counted; one at or after the start is kept, and an unknown midnight is nulled as any other."""
    expected = _stage_listed_times(tmp_path / "raw")
    with caplog.at_level(logging.INFO, logger="OMOP_MEDS.pre_meds"):
        pre_meds_main(
            pre_meds_config(
                tmp_path / "raw",
                tmp_path / "pre_MEDS",
                pre_meds_config=str(tmp_path / "site.yaml"),
                midnight_is_unknown_time=True,
            )
        )

    visits = pl.read_parquet(tmp_path / "pre_MEDS" / "visit_occurrence.parquet")
    got = expected.join(
        visits.select(
            pl.col("visit_occurrence_id").cast(pl.Int64), "xtn_roomed_datetime"
        ),
        on="visit_occurrence_id",
        maintain_order="left",
    )
    assert got["xtn_roomed_datetime"].to_list() == got["roomed"].to_list()
    assert "1 rows have a xtn_roomed_datetime before their start" in caplog.text


def test_no_visit_ends_before_its_listed_start(tmp_path: Path):
    """End to end, with the visits as Parquet: each starts at its listed time and none ends before its start. A
    site spec puts where each time came from in a `time_source` column, which the post-check reports. A site spec
    event of the listed milestone is at its time where kept, absent where nulled, and never before the start."""
    expected = _stage_listed_times(tmp_path / "raw", parquet=True)
    spec = yaml.safe_load(EVENT_CFG.read_text())
    spec["etl"]["dataset_name"] = "SITE"
    spec["visit_occurrence"]["visit"]["time_source"] = "$visit_start_datetime_source"
    spec["visit_occurrence"]["visit_end"]["time_source"] = "$visit_end_datetime_source"
    spec["visit_occurrence"]["visit_roomed"] = {
        "code": "VISIT_ROOMED",
        "time": "$xtn_roomed_datetime",
        "visit_occurrence_id": "$visit_occurrence_id",
    }
    (tmp_path / "spec.yaml").write_text(yaml.safe_dump(spec, sort_keys=False))
    run_omop(
        tmp_path / "out",
        tmp_path / "raw",
        "skip_stages=[sumeds_enrich]",
        "overrides=['++stage_cfg.midnight_is_unknown_time=true',"
        f"'++stage_cfg.pre_meds_config={tmp_path / 'site.yaml'}']",
        env={"OMOP_VERSION": "5.3"},
        spec=str(tmp_path / "spec.yaml"),
    )
    events = read_events(tmp_path / "out")
    sides = (
        events.join(expected.select("visit_occurrence_id"), on="visit_occurrence_id")
        .filter(pl.col("table_name") == "visit_occurrence")
        .group_by(
            "visit_occurrence_id", side=pl.col("code").str.extract(r"//(start|end)$")
        )
        .agg(pl.col("time_source").first())
        .pivot("side", index="visit_occurrence_id", values="time_source")
    )
    assert (
        expected.select("visit_occurrence_id")
        .join(sides, on="visit_occurrence_id", maintain_order="left")
        .select("start", "end")
        .rows()
        == LISTED_SOURCES
    )
    dataset = json.loads((tmp_path / "out" / "metadata" / "dataset.json").read_text())
    assert dataset["omop_meds"]["datetime_cols"] == {"visit_occurrence": LISTED_COLS}
    check = {c["id"]: c for c in postcheck(tmp_path / "out", exact=True)["checks"]}
    assert check["visit_time_sources"]["status"] == "info"
    assert check["visit_time_sources"]["visit_occurrence//end"]["moved_to_start"] >= 1

    roomed = events.filter(pl.col("code") == "VISIT_ROOMED")
    assert sorted(roomed.select("visit_occurrence_id", "time").rows()) == sorted(
        expected.drop_nulls("roomed").select("visit_occurrence_id", "roomed").rows()
    )
    intervals = visit_intervals(events.lazy()).collect()
    assert (
        roomed.join(intervals, on="visit_occurrence_id")
        .filter(pl.col("time") < pl.col("start"))
        .is_empty()
    )
    assert interval_counts(intervals)["end_before_start"] == 0
    staged = expected.join(intervals, on="visit_occurrence_id", suffix="_event")
    assert staged.height == len(LISTED)
    assert (
        staged.select("start_event", "end_event").rows()
        == staged.select("start", "end").rows()
    )


def test_with_limit_subjects_only_the_sampled_rows_are_counted(tmp_path: Path, caplog):
    """The end-before-start warning counts the rows converted, the sampled persons', not the whole table."""
    raw = stage_local_demo_omop(tmp_path / "raw")
    fp = raw / "visit_occurrence.csv"
    visits = pl.read_csv(fp, infer_schema=False)
    # Every visit ends the day before it starts.
    visits.with_columns(
        visit_end_date=(
            pl.col("visit_start_date").str.to_date() - timedelta(days=1)
        ).cast(pl.Utf8),
        visit_end_datetime=pl.lit(None, pl.Utf8),
    ).write_csv(fp)

    with caplog.at_level("WARNING"):
        pre_meds_main(pre_meds_config(raw, tmp_path / "pre_MEDS", limit_subjects=3))

    converted = pl.read_parquet(
        tmp_path / "pre_MEDS" / "visit_occurrence.parquet"
    ).height
    assert 0 < converted < visits.height
    assert (
        f"visit_occurrence: {converted:,} rows end on a date before their start date"
        in caplog.text
    )
