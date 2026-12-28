"""payer_plan_period, note_nlp, episode and the eras: converted only when their `omop_pre_meds` option is on.

Off (the default), each is written without rows and gives no events. On, payer periods become `PAYER//...` start and
end events, NLP-extracted note concepts `NOTE_NLP//...` events at their note's time, and episodes (CDM 5.4+)
`EPISODE//...` start and end events with their object as `episode_object`, and condition, drug and dose eras
`CONDITION_ERA//...`, `DRUG_ERA//...` and `DOSE_ERA//...` start and end events (#154: off because they leak).
"""

import json
from datetime import datetime
from pathlib import Path

import polars as pl
import pytest
from helpers import CDM, stage_demo_as
from omop_run import run_omop

from OMOP_MEDS.pre_meds import OPTIONAL_TABLES
from OMOP_MEDS.postcheck import note_nlp_counts, read_events
from OMOP_MEDS.pre_meds import main as pre_meds_main
from OMOP_MEDS.stages import pre_meds_config

VERSION = "5.4"
# Synthetic concepts: a payer, two NLP findings, an episode and its object.
PAYER, HEADACHE, FEVER, REGIMEN, FOLFOX = range(2_100_000_001, 2_100_000_006)
CONCEPTS = [
    (PAYER, "Medicare", "Payer", "SOP", "Payer", "1"),
    (HEADACHE, "Headache", "Condition", "SNOMED", "Clinical Finding", "25064002"),
    (FEVER, "Fever", "Condition", "SNOMED", "Clinical Finding", "386661006"),
    (REGIMEN, "Treatment Regimen", "Episode", "Episode", "Episode", "32531"),
    (FOLFOX, "FOLFOX", "Regimen", "HemOnc", "Regimen", "35100"),
]
SNIPPET = "synthetic snippet text"
#: The era tables and their concept columns.
ERAS = {
    "condition_era": "condition_concept_id",
    "drug_era": "drug_concept_id",
    "dose_era": "drug_concept_id",
}
ON = [f"'++stage_cfg.{table}=true'" for table in OPTIONAL_TABLES]


def _write(raw: Path, version: str, table: str, rows: list[dict]) -> None:
    """Write `rows` as `table`.csv with every CDM column of `version`, empty where a row has no value."""
    columns = list(CDM[version][table])
    assert {c for row in rows for c in row} <= set(columns)
    pl.DataFrame(
        [{c: row.get(c) for c in columns} for row in rows],
        schema=dict.fromkeys(columns, pl.String),
        orient="row",
    ).write_csv(raw / f"{table}.csv")


def _stage(version: str, raw: Path) -> Path:
    """The demo resources of `version`, with payer periods, NLP terms of two notes, an era of each kind and (5.4+)
    an episode."""
    stage_demo_as(version, raw)
    concepts = pl.read_csv(raw / "concept.csv", infer_schema=False)
    extra = pl.DataFrame(
        [tuple(map(str, row)) for row in CONCEPTS],
        schema=[
            "concept_id",
            "concept_name",
            "domain_id",
            "vocabulary_id",
            "concept_class_id",
            "concept_code",
        ],
        orient="row",
    ).with_columns(
        standard_concept=pl.lit("S"),
        valid_start_DATE=pl.lit("1970-01-01"),
        valid_end_DATE=pl.lit("2099-12-31"),
        invalid_reason=pl.lit(None, pl.String),
    )
    pl.concat([concepts, extra.select(concepts.columns)]).write_csv(raw / "concept.csv")

    person = str(pl.read_csv(raw / "person.csv")["person_id"][0])
    _write(
        raw,
        version,
        "payer_plan_period",
        [
            {
                "payer_plan_period_id": "1",
                "person_id": person,
                "payer_plan_period_start_date": "2020-01-01",
                "payer_plan_period_end_date": "2020-12-31",
                "payer_concept_id": str(PAYER),
                "payer_source_value": "MCR",
            },
            # No payer concept: the source value.
            {
                "payer_plan_period_id": "2",
                "person_id": person,
                "payer_plan_period_start_date": "2021-01-01",
                "payer_plan_period_end_date": "2021-06-30",
                "payer_concept_id": "0",
                "payer_source_value": "Self-pay",
            },
        ],
    )
    nlp = {
        "nlp_date": "2024-06-01",
        "nlp_datetime": "2024-06-01 00:00:00",
        "snippet": SNIPPET,
        "lexical_variant": SNIPPET,
        "offset": "10",
    }
    _write(
        raw,
        version,
        "note_nlp",
        [
            {
                **nlp,
                "note_nlp_id": "1",
                "note_id": "1",
                "note_nlp_concept_id": str(HEADACHE),
                "term_exists": "Y",
            },
            # Negated: dropped.
            {
                **nlp,
                "note_nlp_id": "2",
                "note_id": "1",
                "note_nlp_concept_id": str(FEVER),
                "term_exists": "N",
            },
            # Only a source concept, term_exists unknown: kept.
            {
                **nlp,
                "note_nlp_id": "3",
                "note_id": "2",
                "note_nlp_concept_id": "0",
                "note_nlp_source_concept_id": str(HEADACHE),
            },
            # A note that is not in the data: dropped.
            {
                **nlp,
                "note_nlp_id": "4",
                "note_id": "99",
                "note_nlp_concept_id": str(HEADACHE),
                "term_exists": "Y",
            },
        ],
    )
    for table, concept_col in ERAS.items():
        _write(
            raw,
            version,
            table,
            [
                {
                    f"{table}_id": "1",
                    "person_id": person,
                    concept_col: str(HEADACHE),
                    f"{table}_start_date": "2020-03-01",
                    f"{table}_end_date": "2020-03-09",
                }
            ],
        )
    if "episode" in CDM[version]:
        _write(
            raw,
            version,
            "episode",
            [
                {
                    "episode_id": "1",
                    "person_id": person,
                    "episode_concept_id": str(REGIMEN),
                    "episode_start_date": "2020-02-01",
                    "episode_start_datetime": "2020-02-01 09:00:00",
                    "episode_end_date": "2020-05-01",
                    "episode_number": "1",
                    "episode_object_concept_id": str(FOLFOX),
                    "episode_type_concept_id": "32879",
                }
            ],
        )
    return raw


def _events(out: Path) -> pl.DataFrame:
    return read_events(out)


def _provenance(out: Path) -> dict:
    return json.loads((out / "metadata" / "dataset.json").read_text())["omop_meds"]


@pytest.fixture(scope="module")
def runs(tmp_path_factory):
    tmp = tmp_path_factory.mktemp("optional_tables")
    raw = _stage(VERSION, tmp / "raw")
    env = {"OMOP_VERSION": VERSION}
    run_omop(
        tmp / "on",
        raw,
        "skip_stages=[sumeds_enrich]",
        f"overrides=['cleanup_intermediates=false',{','.join(ON)},'++stage_cfg.note_text_output=true']",
        env=env,
    )
    run_omop(tmp / "off", raw, "skip_stages=[sumeds_enrich]", env=env)
    person = pl.read_csv(raw / "person.csv")["person_id"][0]
    return tmp, person, _events(tmp / "on"), _events(tmp / "off")


def test_off_by_default_the_tables_give_no_events(runs):
    tmp, _, on, off = runs
    assert not set(OPTIONAL_TABLES) & set(off["table_name"])
    expected = on.filter(~pl.col("table_name").is_in(OPTIONAL_TABLES))
    assert off.sort(pl.all()).equals(expected.select(off.columns).sort(pl.all()))
    present = _provenance(tmp / "off")["tables_present_not_converted"]
    assert set(OPTIONAL_TABLES) <= set(present)
    assert set(OPTIONAL_TABLES) <= set(_provenance(tmp / "on")["tables_converted"])


def test_note_text_output_writes_each_note_events_text_next_to_its_shard(runs):
    """With note_text_output (on in the `on` run only), notes/ mirrors data/: each note event of a shard, with
    its time and code, and the note's text from the input. The data itself is unchanged (the test above)."""
    tmp, *_ = runs
    data, notes = tmp / "on" / "data", tmp / "on" / "notes"
    shards = sorted(fp.relative_to(data) for fp in data.rglob("*.parquet"))
    assert sorted(fp.relative_to(notes) for fp in notes.rglob("*.parquet")) == shards
    assert not (tmp / "off" / "notes").exists()
    raw_notes = pl.read_csv(tmp / "raw" / "note.csv", infer_schema=False).select(
        pl.col("note_id").cast(pl.Int64), "note_title", "note_text"
    )
    written = []
    for shard in shards:
        events = pl.read_parquet(data / shard).filter(
            pl.col("source_block") == "note/note"
        )
        texts = pl.read_parquet(notes / shard)
        assert texts.select("subject_id", "time", "link_id", "code").equals(
            events.select("subject_id", "time", "link_id", "code")
        )
        written.append(texts)
    written = pl.concat(written)
    expected = written.select("link_id").join(
        raw_notes, left_on="link_id", right_on="note_id", how="left"
    )
    assert written.height == raw_notes.height
    assert written.select("note_title", "note_text").equals(
        expected.select("note_title", "note_text")
    )
    provenance = _provenance(tmp / "on")
    assert provenance["note_text_output"] is True
    assert (provenance["note_texts_written"], provenance["notes_without_text"]) == (
        raw_notes.height,
        0,
    )
    assert "note_texts_written" not in _provenance(tmp / "off")


def test_payer_periods_start_and_end_at_the_end_of_their_dates(runs):
    _, person, on, _ = runs
    payer = on.filter(pl.col("table_name") == "payer_plan_period")
    assert payer.select("subject_id", "code", "time").sort("time").rows() == [
        (person, "PAYER//SOP//1//start", datetime(2020, 1, 1, 23, 59, 59)),
        (person, "PAYER//SOP//1//end", datetime(2020, 12, 31, 23, 59, 59)),
        (
            person,
            "PAYER//payer_source_value//Self-pay//start",
            datetime(2021, 1, 1, 23, 59, 59),
        ),
        (
            person,
            "PAYER//payer_source_value//Self-pay//end",
            datetime(2021, 6, 30, 23, 59, 59),
        ),
    ]


def test_nlp_terms_that_exist_are_timed_at_their_note(runs):
    tmp, _, on, _ = runs
    nlp = on.filter(pl.col("table_name") == "note_nlp")
    notes = on.filter(pl.col("table_name") == "note").select(
        "link_id",
        pl.col("subject_id").alias("note_subject_id"),
        pl.col("time").alias("note_time"),
        pl.col("visit_occurrence_id").alias("note_visit_occurrence_id"),
    )

    assert sorted(nlp.select("link_id", "code").rows()) == [
        (1, "NOTE_NLP//SNOMED//25064002"),
        (2, "NOTE_NLP//SNOMED//25064002"),
    ]
    # Every term at its note's time, as the post-check checks real builds.
    assert note_nlp_counts(on.lazy()) == {
        "n": 2,
        "no_note": 0,
        "before_note": 0,
        "after_note": 0,
    }
    linked = nlp.join(notes, on="link_id")
    assert linked.height == nlp.height
    assert (linked["subject_id"] == linked["note_subject_id"]).all()
    assert (
        linked["visit_occurrence_id"]
        .eq_missing(linked["note_visit_occurrence_id"])
        .all()
    )
    # Never the time the NLP ran. Note 1 was last edited after its note_datetime (2023-01-01 08:05) and is a
    # discharge summary, which billing_leak_guard (on by default) moves to its visit's end: its terms follow it.
    assert nlp.filter(pl.col("link_id") == 1)["time"].item() > datetime(
        2023, 1, 1, 8, 5
    )
    assert not (nlp["time"] == datetime(2024, 6, 1)).any()
    pre_meds = pl.read_parquet(tmp / "on" / "omop_pre_meds" / "note_nlp.parquet")
    assert not {
        "snippet",
        "lexical_variant",
        "offset",
        "nlp_date",
        "nlp_datetime",
    } & set(pre_meds.columns)
    assert not on["text_value"].drop_nulls().str.contains(SNIPPET).any()


def test_episodes_start_and_end_with_their_object(runs):
    _, person, on, _ = runs
    episodes = on.filter(pl.col("table_name") == "episode").sort("time")
    assert episodes.select(
        "subject_id", "code", "time", "numeric_value", "episode_object"
    ).rows() == [
        (
            person,
            "EPISODE//Episode//32531//start",
            datetime(2020, 2, 1, 9),
            1.0,
            "HemOnc//35100",
        ),
        (
            person,
            "EPISODE//Episode//32531//end",
            datetime(2020, 5, 1, 23, 59, 59),
            None,
            "HemOnc//35100",
        ),
    ]


@pytest.mark.parametrize("table", ERAS)
def test_eras_start_and_end_under_their_prefix(runs, table):
    _, person, on, off = runs
    eras = on.filter(pl.col("table_name") == table).sort("time")
    code = f"{table.upper()}//SNOMED//25064002"
    assert eras.select("subject_id", "code", "time").rows() == [
        (person, f"{code}//start", datetime(2020, 3, 1, 23, 59, 59)),
        (person, f"{code}//end", datetime(2020, 3, 9, 23, 59, 59)),
    ]
    assert not off["code"].str.contains("_ERA//").any()


def test_episode_of_a_5_3_input_is_written_without_rows_like_5_4s(
    runs, tmp_path: Path, monkeypatch
):
    """CDM 5.3 has no episode table: with episode on, the spec still finds one, in the 5.4 pre-MEDS layout."""
    tmp, *_ = runs
    raw = _stage("5.3", tmp_path / "raw")
    monkeypatch.setenv("OMOP_VERSION", "5.3")
    pre = tmp_path / "pre_MEDS"
    pre_meds_main(
        pre_meds_config(
            raw,
            pre,
            required_tables=list(OPTIONAL_TABLES),
            **dict.fromkeys(OPTIONAL_TABLES, True),
        )
    )

    episodes = pl.read_parquet(pre / "episode.parquet")
    assert episodes.height == 0
    expected = pl.read_parquet(tmp / "on" / "omop_pre_meds" / "episode.parquet")
    assert expected.height == 1
    assert episodes.schema == expected.schema
    assert pl.read_parquet(pre / "payer_plan_period.parquet").height == 2
    assert pl.read_parquet(pre / "note_nlp.parquet").height == 2
