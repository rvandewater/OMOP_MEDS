"""`source_value_vocabularies`: a row with no concept at all whose source value is exactly a code of a vocabulary the
site declares gets that concept, or its one standard "Maps to" target (#90). The vocabulary SITE_PROC, its codes and
every row below are invented.
"""

import json
import logging
from pathlib import Path

import polars as pl
import pytest
from dftly import Parser
from omegaconf import OmegaConf
from omop_run import run_omop
from test_omop_versions import CDM
from test_source_value_fallback import _stage as _stage_with_procedures
from test_visit_detail import _write_export

from OMOP_MEDS import EVENT_CFG
from OMOP_MEDS.omop_versions import SUPPORTED_OMOP_VERSIONS, load_pre_meds_tables
from OMOP_MEDS.pre_meds import main as pre_meds_main
from OMOP_MEDS.pre_meds import write_source_value_lookups
from OMOP_MEDS.pre_meds_utils import SUBJECT_ID, join_concept, source_value_lookup
from OMOP_MEDS.precheck import precheck
from OMOP_MEDS.stages import pre_meds_config

#: (concept_id, vocabulary_id, concept_code, standard_concept)
CONCEPTS = [
    (100, "SNOMED", "S100", "S"),
    (101, "SNOMED", "S101", "S"),
    (200, "CPT4", "99213", "S"),
    (1, "SITE_PROC", "P1001", None),  # maps to SNOMED S100
    (2, "SITE_PROC", "P2002", None),  # no mapping
    (3, "SITE_PROC", "P3003", None),  # maps to two standard concepts
    (
        4,
        "SITE_PROC",
        "AMB",
        None,
    ),  # also a SITE_X code: ambiguous when both are declared
    (5, "SITE_X", "AMB", None),
    (6, "SITE_PROC", "DUP", None),  # twice in SITE_PROC: ambiguous
    (7, "SITE_PROC", "DUP", None),
]
#: (concept_id_1, concept_id_2)
MAPS_TO = [(1, 100), (3, 100), (3, 101)]
CONCEPT = pl.LazyFrame(
    dict(
        zip(
            ["concept_id", "vocabulary_id", "concept_code", "standard_concept"],
            map(list, zip(*CONCEPTS)),
        )
    ),
    schema_overrides={"standard_concept": pl.String},
).with_columns(concept_name=pl.format("name of {}", "concept_code"))
RELATIONSHIP = pl.LazyFrame(
    {
        "concept_id_1": [a for a, _ in MAPS_TO],
        "concept_id_2": [b for _, b in MAPS_TO],
        "relationship_id": "Maps to",
    }
)
# (case, mapped concept, source concept, source value)
ROWS = [
    ("concept", 100, 0, "P1001"),
    ("source concept", 0, 200, "P1001"),
    ("missing from concept", 999, 0, "P1001"),
    ("maps to one", 0, 0, " P1001 "),
    ("no mapping", 0, 0, "P2002"),
    ("maps to two", 0, 0, "P3003"),
    ("ambiguous across vocabularies", 0, 0, "AMB"),
    ("ambiguous within one", 0, 0, "DUP"),
    ("lower case", 0, 0, "p1001"),
    ("free text", 0, 0, "knee scope"),
]
TABLES = ["procedure_occurrence", "visit_detail"]


def _codes(table, version, tmp_path, prefer_source=False, fallback=False):
    """Per case of `ROWS`: the code of the table's (start) event and its preferred_concept_id."""
    block = OmegaConf.to_container(load_pre_meds_tables(version)[table])
    for key in ("datetime_resolver", "column_renames"):
        block.pop(key, None)
    ref = block["reference_cols"]
    lookup_fp = tmp_path / f"{table}_{prefer_source}.parquet"
    source_value_lookup(
        CONCEPT, RELATIONSHIP, ["SITE_PROC", "SITE_X"], prefer_source
    ).write_parquet(lookup_fp)
    rows = {
        SUBJECT_ID: [1] * len(ROWS),
        "case": [r[0] for r in ROWS],
        ref[0]: [r[1] for r in ROWS],
        ref[1]: [r[2] for r in ROWS],
        block["source_value_cols"][0]: [r[3] for r in ROWS],
    }
    block["output_data_cols"] = [*block["output_data_cols"], "case"]
    pre_meds = join_concept(
        table,
        **block,
        prefer_source=prefer_source,
        source_value_fallback=fallback,
        source_value_lookup_fp=lookup_fp,
    )(
        pl.LazyFrame(rows).with_columns(table_name=pl.lit(table)),
        CONCEPT,
        pl.LazyFrame({SUBJECT_ID: [1]}),
    )
    event = next(iter(OmegaConf.load(EVENT_CFG)[table].values()))
    out = pre_meds.select(
        "case", "preferred_concept_id", code=Parser()(str(event["code"])).polars_expr
    ).collect()
    prefix = "VISIT_DETAIL//" if table == "visit_detail" else ""
    return {
        case: (code.removeprefix(prefix).removesuffix("//start"), concept_id)
        for case, concept_id, code in out.iter_rows()
    }


@pytest.mark.parametrize("version", SUPPORTED_OMOP_VERSIONS)
@pytest.mark.parametrize("table", TABLES)
def test_declared_vocabulary_codes_are_looked_up_without_the_fallback(
    table, version, tmp_path
):
    codes = _codes(table, version, tmp_path)
    unk = (f"OMOP_{table}//UNK", None)

    # A row with a concept is never changed, even when its source value is a declared code.
    assert codes["concept"] == ("SNOMED//S100", 100)
    assert codes["source concept"] == ("CPT4//99213", 200)
    assert codes["missing from concept"][0].startswith(f"OMOP_{table}//")
    # One "Maps to" target that is standard: that concept. None or several: the declared code itself.
    assert codes["maps to one"] == ("SNOMED//S100", 100)
    assert codes["no mapping"] == ("SITE_PROC//P2002", 2)
    assert codes["maps to two"] == ("SITE_PROC//P3003", 3)
    # Ambiguous codes, other case and free text are not looked up; without source_value_fallback they stay UNK.
    for case in (
        "ambiguous across vocabularies",
        "ambiguous within one",
        "lower case",
        "free text",
    ):
        assert codes[case] == unk, case


@pytest.mark.parametrize("version", SUPPORTED_OMOP_VERSIONS)
def test_prefer_source_keeps_the_declared_code_and_the_fallback_comes_after(
    version, tmp_path
):
    table = "procedure_occurrence"
    source = _codes(table, version, tmp_path, prefer_source=True)
    both = _codes(table, version, tmp_path, fallback=True)

    assert source["maps to one"] == ("SITE_PROC//P1001", 1)
    assert source["concept"] == ("SNOMED//S100", 100)
    # The lookup comes first; only values it does not match are coded as free text.
    assert both["maps to one"] == ("SNOMED//S100", 100)
    assert both["free text"] == (f"OMOP_{table}_SOURCE//knee scope", None)
    assert both["lower case"] == (f"OMOP_{table}_SOURCE//p1001", None)


def test_a_declared_vocabulary_missing_from_the_concept_table_warns(tmp_path, caplog):
    with caplog.at_level(logging.WARNING):
        write_source_value_lookups(
            {"procedure_occurrence": ["SITE_PROC", "NOT_THERE"]},
            CONCEPT,
            None,
            False,
            lambda t: tmp_path / f"{t}.parquet",
        )

    assert "no concept of ['NOT_THERE']" in caplog.text
    # Without concept_relationship, P1001 keeps its own concept.
    lookup = dict(
        pl.read_parquet(tmp_path / "procedure_occurrence.parquet")
        .select("source_value", "concept_id")
        .iter_rows()
    )
    assert lookup == {"P1001": 1, "P2002": 2, "P3003": 3, "AMB": 4}


def test_an_unknown_table_stops_the_run(tmp_path):
    with pytest.raises(ValueError, match=r"names \['drug_era'\]"):
        pre_meds_main(
            pre_meds_config(
                tmp_path / "raw",
                tmp_path / "out",
                omop_version="5.4",
                source_value_vocabularies={"drug_era": ["RxNorm"]},
            )
        )


# --- the whole ETL and the pre-check, on the demo resources with procedures ----------------------------------

#: (procedure_source_concept_id, procedure_source_value, rows); every procedure_concept_id is 0.
LOOKUP_PROCEDURES = [
    ("1", "P1001", 20),
    ("0", "P1001", 30),
    ("0", "P2002", 11),
    ("0", "R500", 15),
    ("0", "AMB", 12),
    ("0", "L700", 12),
    ("0", "knee scope", 13),
]


def _stage(raw: Path) -> None:
    """The demo (OMOP 5.4) with the concepts above, an RxNorm code R500, a code L700 of a site vocabulary
    (concept ID of the local range) that no concept column uses, and `LOOKUP_PROCEDURES`."""
    _stage_with_procedures("5.4", raw)
    concept = pl.read_csv(raw / "concept.csv", infer_schema=False)
    new = (
        CONCEPT.collect()
        .vstack(
            pl.DataFrame(
                {
                    "concept_id": [300, 2_000_000_700],
                    "vocabulary_id": ["RxNorm", "SITE_LOCAL"],
                    "concept_code": ["R500", "L700"],
                    "standard_concept": ["S", None],
                    "concept_name": ["name of R500", "name of L700"],
                }
            ).select(CONCEPT.collect_schema().names())
        )
        .with_columns(
            pl.all().cast(pl.String),
            domain_id=pl.lit("Procedure"),
            concept_class_id=pl.lit("Procedure"),
        )
    )
    pl.concat([concept, new], how="diagonal").write_csv(raw / "concept.csv")
    relationship = pl.read_csv(raw / "concept_relationship.csv", infer_schema=False)
    pl.concat(
        [relationship, RELATIONSHIP.collect().with_columns(pl.all().cast(pl.String))],
        how="diagonal",
    ).write_csv(raw / "concept_relationship.csv")
    rows = [r for *r, n in LOOKUP_PROCEDURES for _ in range(n)]
    visits = (
        pl.read_csv(raw / "visit_occurrence.csv", infer_schema=False)
        .sort("visit_occurrence_id")
        .head(len(rows))
    )
    source_concept, value = map(list, zip(*rows))
    _write_export(
        visits.select(
            procedure_occurrence_id=pl.int_range(1, pl.len() + 1).cast(pl.String),
            person_id="person_id",
            procedure_concept_id=pl.lit("0"),
            procedure_source_concept_id=pl.Series(source_concept),
            procedure_source_value=pl.Series(value),
            procedure_date="visit_start_date",
            procedure_datetime="visit_start_datetime",
            procedure_type_concept_id=pl.lit("32817"),
            visit_occurrence_id="visit_occurrence_id",
        ),
        CDM["5.4"]["procedure_occurrence"],
        raw / "procedure_occurrence.csv",
    )


@pytest.fixture(scope="module")
def raw(tmp_path_factory) -> Path:
    raw = tmp_path_factory.mktemp("source_value_lookup") / "raw"
    _stage(raw)
    return raw


def test_etl_looks_up_the_declared_vocabulary_with_the_documented_override(
    raw: Path, tmp_path: Path
):
    out = tmp_path / "out"
    run_omop(
        out,
        raw,
        "overrides=['++stage_cfg.source_value_vocabularies={procedure_occurrence:[SITE_PROC]}']",
        "skip_stages=[sumeds_enrich]",
        env={"OMOP_VERSION": "5.4"},
    )
    counts = dict(
        pl.read_parquet(out / "data" / "**" / "*.parquet")
        .filter(pl.col("table_name") == "procedure_occurrence")
        .group_by("code")
        .len()
        .iter_rows()
    )
    described = dict(
        pl.read_parquet(out / "metadata" / "codes.parquet")
        .select("code", "description")
        .iter_rows()
    )
    settings = json.loads((out / "metadata" / "dataset.json").read_text())["omop_meds"]

    assert counts == {
        # The source concept rows, unchanged.
        "SITE_PROC//P1001": 20,
        # Looked up and mapped to its standard concept.
        "SNOMED//S100": 30,
        "SITE_PROC//P2002": 11,
        # AMB is also a SITE_X code, but only SITE_PROC is declared, so it is unambiguous here.
        "SITE_PROC//AMB": 12,
        # RxNorm and SITE_LOCAL are not declared and free text is off: UNK.
        "OMOP_procedure_occurrence//UNK": 15 + 12 + 13,
    }
    assert described["SNOMED//S100"] == "name of S100"
    assert described["SITE_PROC//P2002"] == "name of P2002"
    assert settings["source_value_vocabularies"] == {
        "procedure_occurrence": ["SITE_PROC"]
    }


def test_precheck_suggests_the_vocabulary_and_flags_chance_matches(raw: Path):
    report = precheck(raw, omop_version="5.4")
    lookup = report["source_value_lookup"]
    procedures = lookup["tables"]["procedure_occurrence"]

    assert procedures["rows_without_concept_with_source_value"] == 93
    assert procedures["one_vocabulary"] == 68
    assert procedures["several_vocabularies"] == 12
    assert procedures["no_match"] == 13
    assert procedures["by_vocabulary"] == {
        "SITE_PROC": round(41 / 93, 4),
        "RxNorm": round(15 / 93, 4),
        "SITE_LOCAL": round(12 / 93, 4),
    }
    # SITE_PROC is the vocabulary of the table's own source concepts, SITE_LOCAL a site vocabulary (local concept
    # IDs); RxNorm is neither, so it may match by chance and is not suggested.
    assert procedures["suggested"] == ["SITE_PROC", "RxNorm", "SITE_LOCAL"]
    assert procedures["possibly_chance"] == ["RxNorm"]
    setting = "{procedure_occurrence:[SITE_PROC,SITE_LOCAL]}"
    assert lookup["suggested_setting"] == setting
    assert any(f"source_value_vocabularies={setting}" in w for w in report["warnings"])
    text = json.dumps(report)
    for value in ("P1001", "P2002", "R500", "L700", "AMB", "knee scope"):
        assert value not in text
