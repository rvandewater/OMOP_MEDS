"""`source_value_fallback`: a row with no concept at all is coded by its source value, `OMOP_<table>_SOURCE//<text>`,
instead of `OMOP_<table>//UNK` (#90). Off by default; values fewer than `source_value_min_count` rows have stay UNK.
All concepts, values and rows below are synthetic.
"""

import json
from pathlib import Path

import polars as pl
import pytest
from dftly import Parser
from omegaconf import OmegaConf
from omop_run import run_omop
from sumeds.testing import stage_overrides, write_ontology_source
from test_omop_versions import CDM, _stage_demo_as
from test_visit_detail import _write_export

from OMOP_MEDS import EVENT_CFG
from OMOP_MEDS.omop_versions import SUPPORTED_OMOP_VERSIONS, load_pre_meds_tables
from OMOP_MEDS.postcheck import postcheck
from OMOP_MEDS.pre_meds import main as pre_meds_main
from OMOP_MEDS.pre_meds_utils import SUBJECT_ID, frequent_source_values, join_concept
from OMOP_MEDS.precheck import precheck
from OMOP_MEDS.stages import PRE_MEDS_DEFAULTS, pre_meds_config

CONCEPT = pl.LazyFrame(
    {
        "concept_id": [10],
        "concept_name": ["Ten"],
        "vocabulary_id": ["VOC"],
        "concept_code": ["C10"],
    }
)
# (case, mapped concept, source concept, source value)
ROWS = [
    ("mapped", 10, 0, "ignored"),
    ("source concept only", 0, 10, "ignored"),
    ("missing from concept", 999, 0, "ignored"),
    ("value only", 0, 0, " LOCAL  1//x/ "),
    ("blank value", 0, 0, " / "),
    ("nothing", 0, None, None),
]
BLOCKS = {
    version: {
        table: block
        for table, block in OmegaConf.to_container(
            load_pre_meds_tables(version)
        ).items()
        if block.get("source_value_cols")
    }
    for version in SUPPORTED_OMOP_VERSIONS
}
CASES = [(v, t) for v in SUPPORTED_OMOP_VERSIONS for t in BLOCKS[v]]


def _codes(table: str, version: str, **options) -> dict[str, set[str]]:
    """Per case of `ROWS`, the codes of the table's events, with its concept code column `C10`."""
    block = dict(BLOCKS[version][table])
    block.pop("datetime_resolver", None)
    block.pop("column_renames", None)
    ref = block["reference_cols"]
    rows = {
        SUBJECT_ID: [1] * len(ROWS),
        "case": [r[0] for r in ROWS],
        ref[0]: [r[1] for r in ROWS],
        block["source_value_cols"][0]: [r[3] for r in ROWS],
    }
    if len(ref) == 2:
        rows[ref[1]] = [r[2] for r in ROWS]
    block["output_data_cols"] = [*block["output_data_cols"], "case"]
    pre_meds = join_concept(table, **block, **options)(
        pl.LazyFrame(rows).with_columns(table_name=pl.lit(table)),
        CONCEPT,
        pl.LazyFrame({SUBJECT_ID: [1]}),
    )
    events = OmegaConf.load(EVENT_CFG)[table]
    codes = pl.concat(
        pre_meds.select("case", code=Parser()(str(e["code"])).polars_expr).collect()
        for e in events.values()
        if "preferred_concept_name" in str(e["code"])
    )
    return {
        case: {c.removesuffix("//start").removesuffix("//end") for c in group["code"]}
        for (case,), group in codes.group_by("case")
    }


@pytest.mark.parametrize(("version", "table"), CASES)
def test_a_row_without_a_concept_is_coded_by_its_source_value(version, table):
    on = _codes(table, version, source_value_fallback=True)
    off = _codes(table, version)
    prefix = "VISIT_DETAIL//" if table == "visit_detail" else ""
    if table == "episode":
        prefix = "EPISODE//"
    first_col = BLOCKS[version][table]["reference_cols"][0]

    assert on["value only"] == {f"{prefix}OMOP_{table}_SOURCE//LOCAL 1/x"}
    # Without the option, and without text, nothing changes: UNK.
    assert off["value only"] == {f"{prefix}OMOP_{table}//UNK"}
    for case in ("blank value", "nothing"):
        assert on[case] == off[case] == {f"{prefix}OMOP_{table}//UNK"}
    # A concept, even one missing from the concept table, comes first.
    for case in ("mapped", "missing from concept"):
        assert on[case] == off[case]
    assert on["mapped"] == {f"{prefix}VOC//C10"}
    assert next(iter(on["missing from concept"])).startswith(
        f"{prefix}OMOP_{table}//{first_col}:999"
    )
    if len(BLOCKS[version][table]["reference_cols"]) == 2:
        assert on["source concept only"] == {f"{prefix}VOC//C10"}


@pytest.mark.parametrize("version", SUPPORTED_OMOP_VERSIONS)
def test_every_table_with_a_source_value_and_concept_codes_is_configured(version):
    expected = {
        "observation",
        "measurement",
        "visit_occurrence",
        "visit_detail",
        "drug_exposure",
        "specimen",
        "device_exposure",
        "condition_occurrence",
        "procedure_occurrence",
        "note",
    } | ({"episode"} if version != "5.3" else set())

    assert set(BLOCKS[version]) == expected
    for table, block in BLOCKS[version].items():
        [col] = block["source_value_cols"]
        assert col.endswith("_source_value") and col in CDM[version][table]


def test_min_count_is_counted_over_the_whole_table_not_per_batch():
    batches = [
        pl.LazyFrame({"c": [0] * 6, "v": ["a"] * 6}),
        pl.LazyFrame({"c": [0] * 5 + [7], "v": ["a"] * 5 + ["b"]}),
        pl.LazyFrame({"c": [0] * 10, "v": ["b"] * 10}),
    ]

    # 11 rows of `a` without a concept over three batches; `b` has 10 (the 11th has a concept).
    assert frequent_source_values(batches, ["c"], ["v"], 11).rows() == [("a", 11)]


# --- pre-MEDS and the whole ETL, on the demo resources with procedures ---------------------------------------

#: (procedure_concept_id, procedure_source_concept_id, procedure_source_value, rows)
PROCEDURES = [
    ("2000011213", "0", "LOCAL 1", 2),
    ("0", "2000011213", "LOCAL 1", 2),
    ("0", "0", "LOCAL 1", 12),
    # Exactly the minimum count, once cleaned up: `A/B`.
    ("0", "0", " A//B/ ", 6),
    ("0", "0", "A/B", 5),
    ("0", "0", "RARE", 10),
    ("0", "0", "  ", 3),
]
CODED = {
    "OMOP_procedure_occurrence_SOURCE//LOCAL 1": 12,
    "OMOP_procedure_occurrence_SOURCE//A/B": 11,
}


def _stage(version: str, raw: Path) -> None:
    """The demo in `version`'s layout plus the procedures of `PROCEDURES`, at the start of the first visits."""
    _stage_demo_as(version, raw)
    rows = [r for *r, n in PROCEDURES for _ in range(n)]
    visits = (
        pl.read_csv(raw / "visit_occurrence.csv", infer_schema=False)
        .sort("visit_occurrence_id")
        .head(len(rows))
    )
    concept, source_concept, value = map(list, zip(*rows))
    procedures = visits.select(
        procedure_occurrence_id=pl.int_range(1, pl.len() + 1).cast(pl.String),
        person_id="person_id",
        procedure_concept_id=pl.Series(concept),
        procedure_source_concept_id=pl.Series(source_concept),
        procedure_source_value=pl.Series(value),
        procedure_date="visit_start_date",
        procedure_datetime="visit_start_datetime",
        procedure_type_concept_id=pl.lit("32817"),
        visit_occurrence_id="visit_occurrence_id",
    )
    _write_export(
        procedures,
        CDM[version]["procedure_occurrence"],
        raw / "procedure_occurrence.csv",
    )


def _procedure_codes(pre_meds_dir: Path) -> dict[str, int]:
    event = OmegaConf.load(EVENT_CFG)["procedure_occurrence"]["procedure_occurrence"]
    codes = pl.read_parquet(pre_meds_dir / "procedure_occurrence.parquet").select(
        code=Parser()(str(event["code"])).polars_expr
    )
    return dict(codes.group_by("code").len().iter_rows())


@pytest.mark.parametrize("version", SUPPORTED_OMOP_VERSIONS)
def test_pre_meds_codes_frequent_source_values_only_with_the_option(
    version, tmp_path: Path
):
    raw = tmp_path / "raw"
    _stage(version, raw)
    codes = {}
    for name, options in {
        "off": {},
        "on": {"source_value_fallback": True},
    }.items():
        pre_meds_main(
            pre_meds_config(raw, tmp_path / name, omop_version=version, **options)
        )
        codes[name] = _procedure_codes(tmp_path / name)
    concept = "mimiciv_drug_ndc//melatonin 1"

    assert codes["off"] == {concept: 4, "OMOP_procedure_occurrence//UNK": 36}
    # The values that at least 11 rows without a concept have; RARE (10 rows) and the blank ones stay UNK.
    assert codes["on"] == {concept: 4, **CODED, "OMOP_procedure_occurrence//UNK": 13}


@pytest.fixture(scope="module")
def etl(tmp_path_factory):
    """The whole ETL (OMOP 5.4) with the fallback on, and suMEDS enrichment offline, against a local pack."""
    tmp = tmp_path_factory.mktemp("source_value_fallback")
    _stage("5.4", tmp / "raw")
    packs = write_ontology_source(tmp / "packs", {"mimiciv_meas_chart": {"PAIN": None}})
    overrides = stage_overrides(
        source_value_fallback="true", ontology_source=packs, strict="true"
    )
    run_omop(tmp / "out", tmp / "raw", overrides, env={"OMOP_VERSION": "5.4"})
    return tmp


def test_etl_codes_and_describes_source_values(etl: Path):
    out = etl / "out"
    data = pl.read_parquet(out / "data" / "**" / "*.parquet")
    counts = dict(
        data.filter(pl.col("table_name") == "procedure_occurrence")
        .group_by("code")
        .len()
        .iter_rows()
    )
    codes = pl.read_parquet(out / "metadata" / "codes.parquet")
    described = dict(codes.select("code", "description").iter_rows())
    dataset = json.loads((out / "metadata" / "dataset.json").read_text())

    assert {c: counts[c] for c in CODED} == CODED
    assert counts["OMOP_procedure_occurrence//UNK"] == 13
    assert described["OMOP_procedure_occurrence_SOURCE//LOCAL 1"] == (
        "LOCAL 1 (source value of procedure_occurrence, no concept)"
    )
    # The enrichment ran (strict), and left the codes of the new vocabulary alone.
    assert codes.filter(pl.col("code").str.contains("_SOURCE//"))[
        "parent_codes"
    ].null_count() == len(CODED)
    settings = dataset["omop_meds"]
    assert settings["source_value_fallback"] is True
    assert settings["source_value_min_count"] == 11


def test_shareable_reports_never_show_a_source_value(etl: Path):
    post = json.dumps(postcheck(etl / "out", top_codes=1000))
    pre = precheck(etl / "raw", omop_version="5.4")
    exact = precheck(etl / "raw", omop_version="5.4", exact=True)

    for text in ("LOCAL 1", "A/B", "RARE"):
        assert text not in post
        assert text not in json.dumps(pre)
    fallback = exact["source_value_fallback"]
    assert fallback["min_count"] == PRE_MEDS_DEFAULTS["source_value_min_count"]
    # 23 rows coded by 2 values, 13 left to UNK: 10 RARE (1 value) and 3 blank ones, which have no source value.
    assert fallback["tables"]["procedure_occurrence"] == {
        "rows": 40,
        "coded": 23,
        "coded_share": 0.575,
        "rare": 10,
        "rare_share": 0.25,
        "distinct_coded": 2,
        "distinct_rare": 1,
    }
    assert fallback["recommended_for"] == ["procedure_occurrence"]
    assert "++stage_cfg.source_value_fallback=true" in exact["recommended"]["overrides"]
    shared = pre["source_value_fallback"]["tables"]["procedure_occurrence"]
    assert shared["rare"] == "<11" and shared["rare_share"] is None
    assert shared["distinct_rare"] == "<11"
