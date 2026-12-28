"""Lab text results, reference ranges and operators, drug routes, refills, days supply and stop reasons, and era
counts."""

from pathlib import Path

import polars as pl
from OMOP_MEDS.postcheck import read_events
import pytest
from helpers import CDM, stage_demo_as, write_export
from omop_run import run_omop
from test_concept_values import CONCEPTS

#: A synthetic operator concept ("<"), and a route concept of the demo's concept table.
OPERATOR = ("2000900001", "<", "Meas Value Operator", "TEST", "Qualifier Value", "LT")
ROUTE_CONCEPT_ID = "2000002019"
ROUTE = "mimiciv_drug_route//SUBCUT"
#: Measurements: (value_as_number, value_as_concept_id, value_source_value, operator_concept_id, range_low,
#: range_high).
MEASUREMENTS = [
    ("0.01", None, "<0.01", OPERATOR[0], "0.5", "1.5"),
    (None, None, "see comment", None, None, None),
    (None, "9191", "pos", "0", None, None),
    ("120", "0", "120", None, "90", None),
    (None, "0", None, None, None, None),
]
#: Drug exposures: (route_concept_id, route_source_value, refills, days_supply, stop_reason).
DRUGS = [
    (ROUTE_CONCEPT_ID, "SC", "2", "30", "Adverse reaction"),
    ("0", "PO", None, "7", None),
    (None, None, None, None, None),
]
#: Condition and drug eras: (concept_id, start date, end date, count of occurrences or exposures).
CONDITION_ERAS = [
    ("2000030131", "2100-01-01", "2100-01-20", "3"),
    ("2000030113", "2100-02-01", "2100-02-03", "5"),
]
DRUG_ERAS = [("2000011360", "2100-03-01", "2100-03-31", "4")]


def _rows(columns: list[str], rows: list[tuple], **constant: str) -> pl.DataFrame:
    return pl.DataFrame(
        dict(zip(columns, map(list, zip(*rows)))),
        schema=dict.fromkeys(columns, pl.Utf8),
    ).with_columns(pl.lit(v).alias(c) for c, v in constant.items())


def _stage(raw: Path) -> None:
    stage_demo_as("5.4", raw)
    concepts = pl.read_csv(raw / "concept.csv", infer_schema=False)
    new = pl.concat(
        [
            CONCEPTS.cast(pl.Utf8).select(CONCEPTS.columns[:6]),
            _rows(CONCEPTS.columns[:6], [OPERATOR]),
        ]
    )
    pl.concat([concepts, new], how="diagonal").write_csv(raw / "concept.csv")

    visit = pl.read_csv(raw / "visit_occurrence.csv", infer_schema=False).row(
        0, named=True
    )
    date = visit["visit_start_date"]
    ids = {
        "person_id": visit["person_id"],
        "visit_occurrence_id": visit["visit_occurrence_id"],
    }
    measurements = _rows(
        [
            "value_as_number",
            "value_as_concept_id",
            "value_source_value",
            "operator_concept_id",
            "range_low",
            "range_high",
        ],
        MEASUREMENTS,
        measurement_concept_id="3013682",
        measurement_date=date,
        measurement_type_concept_id="32817",
        **ids,
    ).with_columns(
        measurement_id=pl.int_range(1, pl.len() + 1).cast(pl.Utf8),
        # One time per row, so that no two events collapse into one.
        measurement_datetime=pl.lit(f"{date} 08:00:0")
        + pl.int_range(pl.len()).cast(pl.Utf8),
    )
    write_export(measurements, CDM["5.4"]["measurement"], raw / "measurement.csv")

    drugs = _rows(
        [
            "route_concept_id",
            "route_source_value",
            "refills",
            "days_supply",
            "stop_reason",
        ],
        DRUGS,
        drug_concept_id="2000011360",
        drug_exposure_start_date=date,
        drug_type_concept_id="32817",
        **ids,
    ).with_columns(
        drug_exposure_id=pl.int_range(1, pl.len() + 1).cast(pl.Utf8),
        drug_exposure_start_datetime=pl.lit(f"{date} 09:00:0")
        + pl.int_range(pl.len()).cast(pl.Utf8),
        drug_exposure_end_datetime=pl.lit(f"{date} 10:00:0")
        + pl.int_range(pl.len()).cast(pl.Utf8),
        drug_exposure_end_date=pl.lit(date),
    )
    write_export(drugs, CDM["5.4"]["drug_exposure"], raw / "drug_exposure.csv")

    for table, concept_col, count_col, rows in (
        (
            "condition_era",
            "condition_concept_id",
            "condition_occurrence_count",
            CONDITION_ERAS,
        ),
        ("drug_era", "drug_concept_id", "drug_exposure_count", DRUG_ERAS),
    ):
        eras = _rows(
            [concept_col, f"{table}_start_date", f"{table}_end_date", count_col],
            rows,
            person_id=ids["person_id"],
        ).with_columns(pl.int_range(1, pl.len() + 1).cast(pl.Utf8).alias(f"{table}_id"))
        write_export(eras, CDM["5.4"][table], raw / f"{table}.csv")


@pytest.fixture(scope="module")
def events(tmp_path_factory) -> pl.DataFrame:
    tmp = tmp_path_factory.mktemp("values")
    _stage(tmp / "raw")
    run_omop(
        tmp / "out",
        tmp / "raw",
        "skip_stages=[sumeds_enrich]",
        "overrides=['++stage_cfg.condition_era=true','++stage_cfg.drug_era=true']",
        env={"OMOP_VERSION": "5.4"},
    )
    return read_events(tmp / "out")


def _table(events: pl.DataFrame, table: str, suffix: str = "") -> pl.DataFrame:
    return events.filter(
        (pl.col("table_name") == table) & pl.col("code").str.ends_with(suffix)
    ).sort("time")


def test_measurement_text_results_ranges_and_operators(events):
    m = _table(events, "measurement")

    assert m.height == len(MEASUREMENTS)
    # The verbatim value only of the result without a number or value concept.
    assert m["text_value"].to_list() == [None, "see comment", "Positive", None, None]
    assert m["numeric_value"].to_list()[3] == 120
    assert m["value_operator"].to_list() == ["TEST//LT", None, None, None, None]
    assert m["range_low"].to_list() == [0.5, None, None, 90, None]
    assert m["range_high"].to_list() == [1.5, None, None, None, None]
    assert {
        c: events.schema[c] for c in ("value_operator", "range_low", "range_high")
    } == {
        "value_operator": pl.String,
        "range_low": pl.Float32,
        "range_high": pl.Float32,
    }
    # Drug and measurement columns are null on every other table's events.
    others = events.filter(
        ~pl.col("table_name").is_in(["measurement", "drug_exposure"])
    )
    for col in (
        "value_operator",
        "range_low",
        "range_high",
        "route",
        "refills",
        "days_supply",
    ):
        assert others[col].null_count() == others.height, col


def test_drug_details_on_start_and_stop_reason_on_end(events):
    starts = _table(events, "drug_exposure", "//start")
    ends = _table(events, "drug_exposure", "//end")

    assert starts.height == ends.height == len(DRUGS)
    assert starts["route"].to_list() == [ROUTE, "route_source_value//PO", None]
    assert starts["refills"].to_list() == [2, None, None]
    assert starts["days_supply"].to_list() == [30, 7, None]
    assert (events.schema["refills"], events.schema["days_supply"]) == (
        pl.Int64,
        pl.Int64,
    )
    # Known only when the drug is stopped: never on the start event.
    assert ends["text_value"].to_list() == ["Adverse reaction", None, None]
    assert starts["text_value"].null_count() == starts.height
    for col in ("route", "refills", "days_supply"):
        assert ends[col].null_count() == ends.height, col


@pytest.mark.parametrize(
    "table, eras", [("condition_era", CONDITION_ERAS), ("drug_era", DRUG_ERAS)]
)
def test_era_count_only_on_end(events, table, eras):
    starts = _table(events, table, "//start")
    ends = _table(events, table, "//end")

    assert starts.height == ends.height == len(eras)
    # The count of occurrences or exposures is known only when the era ends: on the start it would tell a model
    # how many are still to come.
    assert starts["numeric_value"].null_count() == starts.height
    assert ends["numeric_value"].to_list() == [float(count) for *_, count in eras]
