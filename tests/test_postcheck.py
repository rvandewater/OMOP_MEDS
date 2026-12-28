"""`omop-meds-postcheck` on a small MEDS dataset: clean, it passes; each leak the conversion guards against, put back
into the events, fails the check meant for it."""

import json
import re
from datetime import datetime
from pathlib import Path

import polars as pl
import pytest
import yaml

from OMOP_MEDS import postcheck as postcheck_module
from OMOP_MEDS.postcheck import (
    CONTEXT,
    ERA_TABLES,
    STATIC_PREFIXES,
    VISIT_ID,
    failures,
    main,
    plan_workers,
    postcheck,
    read_events,
)

BILLING = "concept_id//32821"
EHR = "concept_id//32817"
SCHEMA = {
    "subject_id": pl.Int64,
    "time": pl.Datetime("us"),
    "code": pl.String,
    "numeric_value": pl.Float32,
    "unit": pl.String,
    "visit_occurrence_id": pl.Int64,
    "link_id": pl.Int64,
    "preceding_visit_occurrence_id": pl.Int64,
    "table_name": pl.String,
    "record_type": pl.String,
}


def ev(subject, time, code, table, **kw):
    return {
        "subject_id": subject,
        "time": time,
        "code": code,
        "table_name": table,
        **kw,
    }


def d(*a):
    return datetime(*a)


def clean_events() -> list[dict]:
    """Two subjects: an inpatient stay with context, notes, a billed diagnosis at the visit's end, a later visit
    and a death; and one with a measurement."""
    return [
        ev(1, None, "GENDER//F", "person"),
        ev(1, d(1980, 1, 1), "MEDS_BIRTH", "person_death"),
        ev(
            1,
            d(2020, 1, 1, 10),
            "Visit//IP//start",
            "visit_occurrence",
            visit_occurrence_id=10,
            record_type=EHR,
        ),
        ev(
            1,
            d(2020, 1, 1, 10),
            "ADMITTED_FROM//ER",
            "visit_occurrence",
            visit_occurrence_id=10,
        ),
        ev(
            1,
            d(2020, 1, 2),
            "SNOMED//1//start",
            "condition_occurrence",
            visit_occurrence_id=10,
            record_type=EHR,
        ),
        ev(
            1,
            d(2020, 1, 3),
            "Note//Progress",
            "note",
            visit_occurrence_id=10,
            link_id=5,
            record_type=EHR,
        ),
        ev(
            1,
            d(2020, 1, 3),
            "NOTE_NLP//SNOMED//3",
            "note_nlp",
            visit_occurrence_id=10,
            link_id=5,
        ),
        ev(
            1,
            d(2020, 1, 5, 12),
            "Visit//IP//end",
            "visit_occurrence",
            visit_occurrence_id=10,
            record_type=EHR,
        ),
        ev(
            1,
            d(2020, 1, 5, 12),
            "DISCHARGED_TO//home",
            "visit_occurrence",
            visit_occurrence_id=10,
        ),
        # Billed: at the visit's end, as billing_leak_guard places it.
        ev(
            1,
            d(2020, 1, 5, 12),
            "SNOMED//2//start",
            "condition_occurrence",
            visit_occurrence_id=10,
            record_type=BILLING,
        ),
        ev(
            1,
            d(2020, 2, 1, 9),
            "Visit//OP//start",
            "visit_occurrence",
            visit_occurrence_id=11,
            preceding_visit_occurrence_id=10,
        ),
        ev(
            1,
            d(2020, 2, 1, 10),
            "Visit//OP//end",
            "visit_occurrence",
            visit_occurrence_id=11,
        ),
        ev(1, d(2021, 1, 1), "MEDS_DEATH", "person_death"),
        ev(1, d(2021, 1, 1), "DEATH_CAUSE//I21", "person_death"),
        ev(2, None, "GENDER//M", "person"),
        ev(2, d(1990, 1, 1), "MEDS_BIRTH", "person_death"),
        ev(
            2,
            d(2020, 3, 1, 8),
            "LOINC//718-7",
            "measurement",
            numeric_value=13.5,
            unit="g/dL",
        ),
        ev(
            2,
            d(2020, 3, 2, 8),
            "LOINC//718-7",
            "measurement",
            numeric_value=135.0,
            unit="g/L",
        ),
    ]


SPLITS = {1: "train", 2: "held_out"}


def write_dataset(
    root: Path, events: list[dict], splits: dict[int, str] = SPLITS, sort: bool = True
) -> Path:
    df = pl.DataFrame(events, schema=SCHEMA)
    if sort:
        df = df.sort("subject_id", "time", nulls_last=False, maintain_order=True)
    for split in sorted(set(splits.values())):
        subjects = [s for s, sp in splits.items() if sp == split]
        (root / "data" / split).mkdir(parents=True, exist_ok=True)
        df.filter(pl.col("subject_id").is_in(subjects)).write_parquet(
            root / "data" / split / "0.parquet"
        )
    meta = root / "metadata"
    meta.mkdir(parents=True, exist_ok=True)
    pl.DataFrame(
        {"subject_id": list(SPLITS), "split": list(SPLITS.values())},
        schema={"subject_id": pl.Int64, "split": pl.String},
    ).write_parquet(meta / "subject_splits.parquet")
    pl.DataFrame(
        {"code": df["code"].unique().sort(), "description": None}
    ).write_parquet(meta / "codes.parquet")
    (meta / "dataset.json").write_text(
        json.dumps(
            {
                "dataset_name": "TEST",
                "etl_name": "OMOP_MEDS",
                "omop_meds": {
                    "billing_leak_guard": True,
                    "known_at_visit_end": {
                        "type_concept_id": [32821],
                        "condition_status_concept_id": [],
                    },
                    "source_release_date": "2021-06-30",
                },
            }
        )
    )
    return root


def statuses(rep: dict) -> dict[str, str]:
    return {c["id"]: c["status"] for c in rep["checks"]}


def test_a_clean_dataset_fails_no_check(tmp_path: Path):
    rep = postcheck(write_dataset(tmp_path, clean_events()), exact=True)
    # No check fails or warns; that each one is active is shown by its own leak (LEAKS) below.
    assert {
        cid: st for cid, st in statuses(rep).items() if st in ("fail", "warn")
    } == {}
    # The profile: where events come from, and a code whose values come in two units.
    profile = rep["profile"]
    assert profile["events"] == len(clean_events())
    assert profile["tables"]["measurement"]["numeric_value"]["share_filled"] == 1.0
    assert profile["units"]["codes_with_more_than_one_unit"] == 1
    assert profile["splits"]["train"]["subjects"] == 1
    timing = next(c for c in rep["checks"] if c["id"] == "record_type_timing")[
        "by_table_and_record_type"
    ]
    assert timing[f"condition_occurrence / {BILLING}"]["share_at_end"] == 1.0


def _shift(events, code, time):
    return [{**e, "time": time} if e["code"] == code else e for e in events]


#: name: (a change to the clean events, the check that must fail)
LEAKS = {
    "visit ends before it starts": (
        lambda e: _shift(
            _shift(e, "Visit//IP//end", d(2020, 1, 1)),
            "DISCHARGED_TO//home",
            d(2020, 1, 1),
        ),
        "visit_end_before_start",
    ),
    "discharge destination before the end": (
        lambda e: _shift(e, "DISCHARGED_TO//home", d(2020, 1, 2)),
        "context_at_anchor",
    ),
    "admission source before the start": (
        lambda e: _shift(e, "ADMITTED_FROM//ER", d(2020, 1, 1, 9)),
        "context_at_anchor",
    ),
    "billed diagnosis inside the stay": (
        lambda e: _shift(e, "SNOMED//2//start", d(2020, 1, 1, 11)),
        "billing_guard",
    ),
    "cause of death before the death": (
        lambda e: _shift(e, "DEATH_CAUSE//I21", d(2020, 12, 1)),
        "death_cause_at_death",
    ),
    "NLP term before its note": (
        lambda e: _shift(e, "NOTE_NLP//SNOMED//3", d(2020, 1, 2, 12)),
        "note_nlp_at_note",
    ),
    "untimed diagnosis": (
        lambda e: _shift(e, "SNOMED//1//start", None),
        "untimed",
    ),
    "previous visit starts later": (
        lambda e: [
            {**x, "preceding_visit_occurrence_id": 11, "visit_occurrence_id": 10}
            if x["code"] == "Visit//IP//start"
            else x
            for x in e
        ],
        "preceding_visit",
    ),
}


@pytest.mark.parametrize("leak", LEAKS)
def test_each_leak_fails_its_check(tmp_path: Path, leak):
    change, check = LEAKS[leak]
    rep = postcheck(write_dataset(tmp_path, change(clean_events())), exact=True)
    assert failures(rep) == [check]


def test_a_subject_in_two_splits_fails(tmp_path: Path):
    root = write_dataset(tmp_path, clean_events())
    # Subject 1's events also in held_out.
    both = pl.concat(
        [
            pl.read_parquet(root / "data" / "held_out" / "0.parquet"),
            pl.read_parquet(root / "data" / "train" / "0.parquet"),
        ]
    ).sort("subject_id", "time", nulls_last=False, maintain_order=True)
    both.write_parquet(root / "data" / "held_out" / "0.parquet")
    rep = postcheck(root, exact=True)
    assert failures(rep) == ["splits"]
    assert (
        next(c for c in rep["checks"] if c["id"] == "splits")[
            "subjects_in_another_splits_shard"
        ]
        == 1
    )


@pytest.mark.parametrize(
    "change",
    [
        pytest.param(lambda df: df.drop("record_type"), id="column missing"),
        pytest.param(
            lambda df: df.with_columns(pl.col("visit_occurrence_id").cast(pl.String)),
            id="column of another type",
        ),
    ],
)
def test_shards_with_different_schemas_fail(tmp_path: Path, change):
    root = write_dataset(tmp_path, clean_events())
    fp = root / "data" / "held_out" / "0.parquet"
    change(pl.read_parquet(fp)).write_parquet(fp)
    rep = postcheck(root)
    assert failures(rep) == ["shard_schemas"]
    # The tests' reader refuses such a dataset too.
    with pytest.raises(pl.exceptions.PolarsError):
        read_events(root)


def test_an_unsorted_shard_fails(tmp_path: Path):
    events = clean_events()
    rep = postcheck(write_dataset(tmp_path, events[::-1], sort=False), exact=True)
    assert "sorted" in failures(rep)


def test_without_the_guard_rows_inside_the_stay_are_only_reported(tmp_path: Path):
    root = write_dataset(
        tmp_path, LEAKS["billed diagnosis inside the stay"][0](clean_events())
    )
    fp = root / "metadata" / "dataset.json"
    dataset = json.loads(fp.read_text())
    dataset["omop_meds"]["billing_leak_guard"] = False
    fp.write_text(json.dumps(dataset))
    rep = postcheck(root, exact=True)
    assert failures(rep) == []
    assert statuses(rep)["billing_guard"] == "skipped"
    timing = next(c for c in rep["checks"] if c["id"] == "record_type_timing")[
        "by_table_and_record_type"
    ]
    assert timing[f"condition_occurrence / {BILLING}"]["share_during"] == 1.0


def test_a_build_with_eras_is_flagged(tmp_path: Path):
    """Eras leak with and without a count (#154), a build without them passes."""
    clean = postcheck(write_dataset(tmp_path / "clean", clean_events()), exact=True)
    assert statuses(clean)["era_values"] == "pass"
    events = [
        *clean_events(),
        ev(
            2,
            d(2020, 3, 1, 23, 59, 59),
            "CONDITION_ERA//SNOMED//1//start",
            "condition_era",
        ),
        ev(
            2,
            d(2020, 4, 1, 23, 59, 59),
            "CONDITION_ERA//SNOMED//1//end",
            "condition_era",
            numeric_value=3.0,
        ),
    ]
    rep = postcheck(write_dataset(tmp_path / "eras", events), exact=True)
    assert statuses(rep)["era_values"] == "warn"


def test_small_counts_are_suppressed(tmp_path: Path):
    rep = postcheck(
        write_dataset(
            tmp_path, LEAKS["discharge destination before the end"][0](clean_events())
        )
    )
    ctx = next(c for c in rep["checks"] if c["id"] == "context_at_anchor")
    assert ctx["DISCHARGED_TO"]["before_anchor"] == "<11"
    assert rep["profile"]["tables"]["measurement"]["events"] == "<11"


def test_after_release_counts_events_after_the_export_date(tmp_path: Path):
    """A date in dataset_version (the export date) is the cut-off before cdm_source's, often stale, release date;
    events count from the day after it, per table and month."""

    def hb(time):
        return ev(2, time, "LOINC//718-7", "measurement", numeric_value=13.0)

    events = [
        *clean_events(),
        hb(d(2021, 9, 1)),  # after source_release_date (2021-06-30), before the export
        hb(d(2021, 12, 31, 23)),  # on the export date
        *[hb(d(2022, 1, 2, h)) for h in range(12)],
        hb(d(2022, 2, 1)),
    ]
    root = write_dataset(tmp_path, events)
    fp = root / "metadata" / "dataset.json"

    def after_release(dataset_version, exact=False):
        fp.write_text(
            json.dumps(
                {**json.loads(fp.read_text()), "dataset_version": dataset_version}
            )
        )
        rep = postcheck(root, exact=exact)
        return next(c for c in rep["checks"] if c["id"] == "after_release")

    check = after_release("2021-12-31")
    assert (check["status"], check["release"], check["release_source"]) == (
        "warn",
        "2021-12-31",
        "dataset_version",
    )
    assert check["other_release_dates"] == {"source_release_date": "2021-06-30"}
    assert check["events_after_release_by_table"] == {"measurement": 13}
    # A month with fewer than 11 events is not shown, unless exact.
    assert check["events_after_release_by_month"] == {"2022-01": 12}
    exact = after_release("2021-12-31", exact=True)
    assert exact["events_after_release_by_month"] == {"2022-01": 12, "2022-02": 1}
    # A dataset_version that is not a date: cdm_source's release date, compared by date, not year.
    check = after_release("1.0", exact=True)
    assert (check["release"], check["release_source"]) == (
        "2021-06-30",
        "source_release_date",
    )
    assert check["events_after_release_by_table"] == {"measurement": 15}


def test_partials_merge_to_the_report_of_one_run(tmp_path: Path, capsys):
    root = write_dataset(tmp_path / "meds", clean_events())
    parts = []
    for i in range(2):
        out = tmp_path / f"part{i}.json"
        main(
            [
                "run",
                "--meds-dir",
                str(root),
                "--part",
                f"{i}/2",
                "--partial-out",
                str(out),
            ]
        )
        parts.append(out)
    main(
        [
            "merge",
            "--meds-dir",
            str(root),
            "--json",
            str(tmp_path / "merged.json"),
            *map(str, parts),
        ]
    )
    main(["--meds-dir", str(root), "--json", str(tmp_path / "one.json")])
    merged = json.loads((tmp_path / "merged.json").read_text())
    one = json.loads((tmp_path / "one.json").read_text())
    assert merged == one
    # The summary line, of the merged and the single run.
    assert capsys.readouterr().out.count("status: pass (2 shards)") == 2
    # A partial holds no subject IDs: counts and a checksum per split.
    partial = json.loads(parts[0].read_text())
    assert set(partial) == {"format", "shards", "counts", "mins", "maxs"}


def test_parallel_and_serial_runs_give_the_same_report(tmp_path: Path, local_demo_run):
    """Workers (`--workers 2`, the largest shards first) report what one process (`--workers 1`) does."""
    reports = {}
    for workers in (1, 2):
        out = tmp_path / f"workers_{workers}.json"
        main(
            [
                "--meds-dir",
                str(local_demo_run.out),
                "--exact",
                "--workers",
                str(workers),
                "--json",
                str(out),
            ]
        )
        reports[workers] = json.loads(out.read_text())
    assert reports[1]["shards"] > 1
    assert reports[2] == reports[1]


def test_the_worker_count_fits_the_cpus_and_the_memory_budget():
    GiB, MiB = 2**30, 2**20
    shards = [70 * MiB] * 1000
    # CPU-bound: 8 CPUs, 200 GiB (130 GiB budget) and ~1.2 GiB per worker for a 70 MiB shard.
    assert plan_workers(8, 200 * GiB, shards) == 8
    # Memory-bound: a 4 GiB job has a 2.6 GiB budget, 2 workers; less what the parent holds, 1.
    assert plan_workers(8, 4 * GiB, shards) == 2
    assert plan_workers(8, 4 * GiB, shards, parent_bytes=1 * GiB) == 1
    # A measured peak lowers it, never below 1; `max_workers` (--workers, the current count) caps it.
    assert plan_workers(8, 200 * GiB, shards, max_workers=8, peak_bytes=40 * GiB) == 3
    assert plan_workers(8, 200 * GiB, shards, peak_bytes=400 * GiB) == 1
    assert plan_workers(8, 200 * GiB, shards, max_workers=4) == 4
    # No more workers than shards.
    assert plan_workers(8, 200 * GiB, shards[:3]) == 3


def test_codes_metadata_without_description_is_reported_and_without_code_fails_first(
    tmp_path: Path, monkeypatch
):
    root = write_dataset(tmp_path, clean_events())
    codes = root / "metadata" / "codes.parquet"
    pl.read_parquet(codes).select("code").write_parquet(codes)
    check = next(c for c in postcheck(root)["checks"] if c["id"] == "codes_metadata")
    assert check["status"] == "warn"
    assert check["without_description"] == "missing in metadata"
    assert check["missing"] == 0
    # Without `code`, the report could not be made: it fails before checking a shard.
    pl.DataFrame({"name": ["x"]}).write_parquet(codes)

    def no_shard(*args, **kwargs):
        raise AssertionError("a shard was checked")

    monkeypatch.setattr(postcheck_module, "check_shard", no_shard)
    with pytest.raises(ValueError, match="has no column code"):
        main(["--meds-dir", str(root)])


@pytest.mark.parametrize("command", [[], ["run"], ["merge"]])
def test_help_prints(command: list[str], capsys):
    """`--help` formats every option's help: in 0.8.0, `run --help` failed on the memory share's "%"."""
    with pytest.raises(SystemExit) as e:
        main([*command, "--help"])
    assert e.value.code == 0
    assert "usage:" in capsys.readouterr().out


def test_strict_exits_nonzero_on_a_failure(tmp_path: Path):
    root = write_dataset(tmp_path, LEAKS["untimed diagnosis"][0](clean_events()))
    with pytest.raises(SystemExit) as e:
        main(["--meds-dir", str(root), "--strict"])
    assert e.value.code == 1


def test_the_shareable_report_hides_what_the_exact_one_shows(tmp_path: Path):
    """By default the report can be shared: no source-value text, no unit strings, no code that is not built from a
    concept, no year of a lone event. `exact` shows all of it."""
    text = "SPECIALTY//specialty_source_value//Dr. Who's clinic"
    events = [
        *clean_events(),
        # A lone event decades before the others, and a code with source-value text.
        ev(
            2,
            d(1950, 1, 1),
            "LOINC//718-7",
            "measurement",
            numeric_value=14.0,
            unit="g/dL",
        ),
        *[
            ev(
                2,
                d(2020, 3, 3, h),
                text,
                "visit_occurrence",
                record_type="record_type_source_value//Ward 7\nsecond line",
            )
            for h in range(12)
        ],
        *[
            ev(
                2,
                d(2020, 3, 4, h),
                "LOINC//718-7",
                "measurement",
                numeric_value=13.0,
                unit="g/dL",
            )
            for h in range(12)
        ],
    ]
    root = write_dataset(tmp_path, events)
    codes = pl.read_parquet(root / "metadata" / "codes.parquet")
    codes.with_columns(
        description=pl.when(pl.col("code").str.starts_with("LOINC")).then(
            pl.lit("Hemoglobin")
        )
    ).write_parquet(root / "metadata" / "codes.parquet")

    shared, exact = postcheck(root), postcheck(root, exact=True)
    dumped = json.dumps(shared)
    for private in ("Who's clinic", "Ward 7", "second line", "g/dL"):
        assert private not in dumped
    assert shared["disclosure"].startswith("shareable")
    assert shared["profile"]["codes"]["visit_occurrence"]["top"] == {}
    assert shared["profile"]["codes"]["measurement"]["top"] == {"LOINC//718-7": 15}
    assert (
        "record_type_source_value//<text>"
        in shared["profile"]["record_types"]["visit_occurrence"]
    )
    assert shared["profile"]["units"]["largest"]["LOINC//718-7"] == {
        "units": 2,
        # 14 of 15 would give the other 1 away.
        "event_shares": ["all but <11 rows", "<11 rows"],
    }
    # The 1950 event is one: the span starts in 2020.
    assert shared["profile"]["tables"]["measurement"]["years"] == "2020-2020"

    dumped = json.dumps(exact)
    for private in ("Who's clinic", "Ward 7", "second line", "g/dL"):
        assert private in dumped
    assert exact["disclosure"].startswith("exact")
    assert exact["profile"]["tables"]["measurement"]["years"] == "1950-2020"
    assert exact["profile"]["codes"]["visit_occurrence"]["top"][text] == 12


EVENT_CFG = Path(postcheck_module.__file__).parent / "configs" / "event_configs.yaml"


def test_the_postcheck_names_what_the_spec_writes():
    """The code prefixes, tables and columns the post-check looks for are the ones the shipped spec writes, so that a
    renamed code cannot make a check find nothing and pass."""
    spec = yaml.safe_load(EVENT_CFG.read_text())
    events = [
        (table, block)
        for table, blocks in spec.items()
        if table not in ("etl", "sources", "_defaults")
        for block in blocks.values()
    ]
    prefix = re.compile(r'^f?"?([A-Z][A-Z_]*)(?://|"|$)')
    by_prefix = {}
    for table, block in events:
        if m := prefix.match(str(block["code"])):
            by_prefix.setdefault(m.group(1), set()).add(table)
    # Every untimed event is a static demographic, and every static demographic is untimed.
    untimed = {
        prefix.match(str(b["code"])).group(1)
        for _, b in events
        if b.get("time") is None
    }
    assert untimed == set(STATIC_PREFIXES)
    # Context events come from the visit table the post-check anchors them in, with its ID.
    for code, (table, _) in CONTEXT.items():
        assert by_prefix.get(code) == {table}, code
        assert all(VISIT_ID[table] in b for t, b in events if t == table), table
    for code in ("MEDS_BIRTH", "MEDS_DEATH", "DEATH_CAUSE"):
        assert code in by_prefix, code
    for table in (*ERA_TABLES, "note_nlp", "observation_period"):
        assert table in spec, table
