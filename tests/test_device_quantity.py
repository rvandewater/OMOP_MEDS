"""A device exposure's quantity is on one event only: its end when the exposure lasts, else its start.

The CDM's `device_exposure.quantity` is "the number of individual devices used in the exposure", known only once
the exposure is over. On the `//start` of an exposure that lasts it would tell a model how many devices are still
to come (temporal leakage); on both events it would be counted twice (#92).
"""

from datetime import date, datetime, timedelta
from pathlib import Path

import polars as pl
import pytest
from helpers import (
    CDM,
    assert_same_pre_meds,
    run_pre_meds_stage,
    stage_demo_as,
    write_export,
)
from omop_run import run_omop

from OMOP_MEDS.omop_versions import SUPPORTED_OMOP_VERSIONS
from OMOP_MEDS.postcheck import read_events

DAY = date(2100, 1, 1)
NEXT_DAY = DAY + timedelta(days=1)
LATER_DAY = DAY + timedelta(days=5)


def _at(day: date, *hms: int) -> datetime:
    return datetime(day.year, day.month, day.day, *hms)


#: name: (start date, start datetime, end date, end datetime, quantity, the event that carries the quantity).
#: Each start time is distinct, so that no two events collapse into one.
EXPOSURES = {
    "lasts": (DAY, _at(DAY, 9), NEXT_DAY, _at(NEXT_DAY, 10), 2, "end"),
    "no end": (DAY, _at(DAY, 9, 0, 1), None, None, 3, "start"),
    "ends at its start": (DAY, _at(DAY, 9, 0, 2), DAY, _at(DAY, 9, 0, 2), 4, "start"),
    "ends before its start": (DAY, _at(DAY, 9, 0, 3), DAY, _at(DAY, 8), 5, "start"),
    # The end time unknown: the end of its date (23:59:59), after the start.
    "untimed end on the start's date": (DAY, _at(DAY, 9, 0, 4), DAY, None, 6, "end"),
    # Both at 23:59:59 of the same date: the end is not after the start.
    "untimed, one date": (LATER_DAY, None, LATER_DAY, None, 7, "start"),
    "no quantity": (DAY, _at(DAY, 9, 0, 5), NEXT_DAY, None, None, None),
}


def _event_time(day: date | None, time: datetime | None) -> datetime | None:
    """As the spec times it: the datetime, else the date at 23:59:59."""
    if time is not None:
        return time
    return None if day is None else _at(day, 23, 59, 59)


def _text(value) -> str | None:
    return None if value is None else str(value)


def _stage(version: str, raw: Path) -> None:
    stage_demo_as(version, raw)
    person_id = pl.read_csv(raw / "person.csv", infer_schema=False)["person_id"][0]
    columns = [
        "device_exposure_start_date",
        "device_exposure_start_datetime",
        "device_exposure_end_date",
        "device_exposure_end_datetime",
        "quantity",
    ]
    rows = [tuple(map(_text, e[:5])) for e in EXPOSURES.values()]
    devices = pl.DataFrame(
        dict(zip(columns, map(list, zip(*rows)))),
        schema=dict.fromkeys(columns, pl.Utf8),
    ).with_columns(
        device_exposure_id=pl.int_range(1, pl.len() + 1).cast(pl.Utf8),
        person_id=pl.lit(person_id),
        device_concept_id=pl.lit("0"),
        # An EHR record, which billing_leak_guard leaves where it is.
        device_type_concept_id=pl.lit("32817"),
    )
    write_export(devices, CDM[version]["device_exposure"], raw / "device_exposure.csv")


#: The version run through the whole ETL; the others give the same pre-MEDS tables, so the same events
#: (`test_every_version_gives_the_same_pre_meds_tables`).
VERSION = "5.4"


@pytest.fixture(scope="module")
def devices(tmp_path_factory) -> pl.DataFrame:
    version = VERSION
    tmp = tmp_path_factory.mktemp(f"devices_{version}")
    _stage(version, tmp / "raw")
    run_omop(
        tmp / "out",
        tmp / "raw",
        "skip_stages=[sumeds_enrich]",
        env={"OMOP_VERSION": version},
    )
    return read_events(tmp / "out").filter(pl.col("table_name") == "device_exposure")


def _side(devices: pl.DataFrame, side: str) -> dict[datetime, float | None]:
    events = devices.filter(pl.col("code").str.ends_with(f"//{side}"))
    assert events["time"].n_unique() == events.height
    return dict(zip(events["time"].to_list(), events["numeric_value"].to_list()))


@pytest.mark.parametrize("name", list(EXPOSURES))
def test_quantity_on_the_end_of_a_lasting_exposure_else_on_its_start(devices, name):
    start_date, start_time, end_date, end_time, quantity, on = EXPOSURES[name]
    starts, ends = _side(devices, "start"), _side(devices, "end")
    start = _event_time(start_date, start_time)
    end = _event_time(end_date, end_time)

    assert starts[start] == (quantity if on == "start" else None)
    if end is None:
        assert on != "end"
    else:
        assert ends[end] == (quantity if on == "end" else None)


def test_each_exposures_quantity_is_counted_once(devices):
    quantities = [e[4] for e in EXPOSURES.values() if e[4] is not None]

    assert devices.filter(pl.col("numeric_value").is_not_null()).height == len(
        quantities
    )
    assert devices["numeric_value"].sum() == sum(quantities)


@pytest.mark.parametrize("version", sorted(set(SUPPORTED_OMOP_VERSIONS) - {VERSION}))
def test_every_version_gives_the_same_pre_meds_tables(tmp_path: Path, version):
    """The device_exposure columns staged are the same in every CDM version: so are the pre-MEDS tables, and the
    events the tests above check for VERSION (`helpers.assert_same_pre_meds`)."""
    pre_meds = {}
    for v in (version, VERSION):
        _stage(v, tmp_path / f"raw_{v}")
        pre_meds[v] = run_pre_meds_stage(
            tmp_path / f"raw_{v}", tmp_path / f"pre_meds_{v}", omop_version=v
        )
    assert pl.read_parquet(pre_meds[version] / "device_exposure.parquet").height == len(
        EXPOSURES
    )
    assert_same_pre_meds(pre_meds[version], pre_meds[VERSION])
