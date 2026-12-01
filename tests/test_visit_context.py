"""Visit context: admission source and discharge destination, the previous visit, the event's own provider's
specialty, `visit_detail_id`, the procedure end and the cause of death."""

from datetime import date, datetime, time
from pathlib import Path

import polars as pl
import pytest
from omop_run import run_omop
from test_omop_versions import CDM
from test_visit_detail import _stage, _write_export

from OMOP_MEDS.postcheck import context_counts, death_cause_counts

# concept_id: (concept_name, vocabulary_id, concept_code)
CONCEPTS = {
    "8870": ("Emergency Room - Hospital", "Visit", "ER"),
    "8717": ("Inpatient Hospital", "CMS Place of Service", "21"),
    "255848": ("Pneumonia", "SNOMED", "233604007"),
    "4294548": ("Appendectomy", "SNOMED", "80146002"),
    "38004456": ("Internal Medicine", "Medicare Specialty", "11"),
}
# The first three visits: (admitted_from concept, source value, discharged_to concept, source value). Concept 0 is
# home or unknown in the CDM: only a source value gives it an event.
VISITS = [
    ("8870", "ER", "8717", None),
    ("0", " Transfer ", "0", None),
    ("0", None, "0", "Hospice"),
]
PROVIDERS = {"10": ("38004456", None), "11": ("0", "Cardiology")}
PROCEDURE_END = [
    ("2150-01-02", "2150-01-02 10:30:00"),
    ("2150-01-03", None),
    (None, None),
]


def _concept_rows(raw: Path) -> None:
    concept = pl.read_csv(raw / "concept.csv", infer_schema=False)
    new = pl.DataFrame(
        {
            "concept_id": list(CONCEPTS),
            "concept_name": [name for name, *_ in CONCEPTS.values()],
            "domain_id": "Visit",
            "vocabulary_id": [vocab for _, vocab, _ in CONCEPTS.values()],
            "concept_class_id": "Visit",
            "standard_concept": "S",
            "concept_code": [code for *_, code in CONCEPTS.values()],
            "valid_start_DATE": "1970-01-01",
            "valid_end_DATE": "2099-12-31",
        }
    )
    pl.concat([concept, new], how="diagonal").write_csv(raw / "concept.csv")


def _stage_context(version: str, raw: Path) -> dict:
    """The visit_detail test's export, with the context above in `version`'s column names."""
    segments = _stage(version, raw)
    _concept_rows(raw)
    renamed = version == "5.3"
    adm, adm_src, dis, dis_src = (
        ("admitting_source_concept_id", "admitting_source_value")
        + ("discharge_to_concept_id", "discharge_to_source_value")
        if renamed
        else ("admitted_from_concept_id", "admitted_from_source_value")
        + ("discharged_to_concept_id", "discharged_to_source_value")
    )

    visits = pl.read_csv(raw / "visit_occurrence.csv", infer_schema=False).sort(
        pl.col("visit_occurrence_id").cast(pl.Int64)
    )
    padding = [None] * (visits.height - len(VISITS))
    columns = (pl.Series(list(c) + padding) for c in zip(*VISITS))
    ids = visits["visit_occurrence_id"]
    visits.with_columns(
        **dict(zip((adm, adm_src, dis, dis_src), columns)),
        preceding_visit_occurrence_id=pl.Series(
            [None, ids[0]] + [None] * (len(ids) - 2)
        ),
    ).write_csv(raw / "visit_occurrence.csv")

    # The first segment came from the ER and went to a ward (source value only).
    first = pl.int_range(pl.len()) == 0
    pl.read_csv(raw / "visit_detail.csv", infer_schema=False).sort(
        pl.col("visit_detail_id").cast(pl.Int64)
    ).with_columns(
        pl.when(first).then(pl.lit("8870")).alias(adm),
        pl.when(first).then(pl.lit("Ward")).alias(dis_src),
    ).write_csv(raw / "visit_detail.csv")

    death = pl.read_csv(raw / "death.csv", infer_schema=False)
    death.with_columns(
        cause_concept_id=pl.Series(["255848", "0"] + ["0"] * (death.height - 2)),
        cause_source_value=pl.Series([None, "I21.9"] + [None] * (death.height - 2)),
    ).write_csv(raw / "death.csv")

    provider = pl.DataFrame(
        {
            "provider_id": list(PROVIDERS),
            "specialty_concept_id": [c for c, _ in PROVIDERS.values()],
            "specialty_source_value": [s for _, s in PROVIDERS.values()],
        }
    )
    _write_export(provider, CDM[version]["provider"], raw / "provider.csv")
    observations = pl.read_csv(raw / "observation.csv", infer_schema=False)
    padding = [None] * (observations.height - 2)
    observations.with_columns(
        provider_id=pl.Series(list(PROVIDERS) + padding)
    ).write_csv(raw / "observation.csv")

    # Procedures in the first segments, by provider 10.
    procedures = segments.head(len(PROCEDURE_END)).select(
        pl.int_range(1, pl.len() + 1).cast(pl.Utf8).alias("procedure_occurrence_id"),
        pl.col("person_id", "visit_occurrence_id").cast(pl.Utf8),
        "visit_detail_id",
        procedure_concept_id=pl.lit("4294548"),
        procedure_date=pl.lit("2150-01-01"),
        procedure_datetime=pl.lit("2150-01-01 09:00:00"),
        procedure_type_concept_id=pl.lit("32817"),
        provider_id=pl.lit("10"),
        procedure_end_date=pl.Series([d for d, _ in PROCEDURE_END]),
        procedure_end_datetime=pl.Series([t for _, t in PROCEDURE_END]),
    )
    _write_export(
        procedures,
        CDM[version]["procedure_occurrence"],
        raw / "procedure_occurrence.csv",
    )
    return {
        "visit_ids": ids.cast(pl.Int64).to_list(),
        "procedures": procedures.with_columns(pl.col("visit_detail_id").cast(pl.Int64)),
        "segments": segments,
    }


# The tables whose times place the visit context events: their visit, segment, procedure end and death.
CONTEXT_TABLES = ("visit_occurrence", "visit_detail", "procedure_occurrence", "death")


def _midnights(raw: Path) -> None:
    """Every time of the context tables at 00:00:00 of its date, as an export fills unknown times."""
    for table in CONTEXT_TABLES:
        df = pl.read_csv(raw / f"{table}.csv", infer_schema=False)
        df.with_columns(
            (pl.col(c).str.slice(0, 10) + " 00:00:00").alias(c)
            for c in df.columns
            if c.endswith("_datetime")
        ).write_csv(raw / f"{table}.csv")


def _run(
    tmp: Path, version: str, *overrides: str, midnights: bool = False
) -> tuple[pl.DataFrame, pl.DataFrame, dict]:
    raw = tmp / "raw"
    staged = _stage_context(version, raw)
    if midnights:
        _midnights(raw)
    args = ["skip_stages=[sumeds_enrich]"]
    if overrides:
        args.append(f"overrides=[{','.join(repr(o) for o in overrides)}]")
    run_omop(tmp / "out", raw, *args, env={"OMOP_VERSION": version})
    events = pl.concat(
        pl.read_parquet(fp) for fp in sorted((tmp / "out" / "data").rglob("*.parquet"))
    )
    codes = pl.read_parquet(tmp / "out" / "metadata" / "codes.parquet")
    return events, codes, staged


@pytest.fixture(scope="module")
def default_5_3(tmp_path_factory):
    """CDM 5.3 names (renamed to 5.4 ones by pre-MEDS), default options."""
    return _run(tmp_path_factory.mktemp("context_5_3"), "5.3")


@pytest.fixture(scope="module")
def no_specialty_5_4(tmp_path_factory):
    """CDM 5.4, which has the procedure end, with the event provider's specialty off."""
    return _run(
        tmp_path_factory.mktemp("context_5_4"),
        "5.4",
        "++stage_cfg.provider_specialty=false",
    )


@pytest.fixture(scope="module")
def unknown_midnights_5_4(tmp_path_factory):
    """CDM 5.4 with every visit, segment, procedure and death time at midnight, all of them unknown times."""
    return _run(
        tmp_path_factory.mktemp("context_midnight_5_4"),
        "5.4",
        "++stage_cfg.midnight_is_unknown_time=true",
        midnights=True,
    )


def _context_codes(events: pl.DataFrame) -> pl.DataFrame:
    prefixes = "^(VISIT_DETAIL_)?(ADMITTED_FROM|DISCHARGED_TO)//|^DEATH_CAUSE//"
    return events.filter(pl.col("code").str.contains(prefixes))


def test_admission_source_at_the_start_and_discharge_destination_at_the_end(
    default_5_3,
):
    events, codes, staged = default_5_3
    first, second, third = staged["visit_ids"][:3]
    visits = events.filter(pl.col("table_name") == "visit_occurrence")

    def time_of(code: str, visit: int) -> datetime:
        return visits.filter(
            (pl.col("code") == code) & (pl.col("visit_occurrence_id") == visit)
        )["time"].item()

    def visit_time(visit: int, suffix: str) -> datetime:
        return visits.filter(
            pl.col("code").str.ends_with(suffix)
            & (pl.col("visit_occurrence_id") == visit)
        )["time"].item()

    context = _context_codes(visits)
    assert sorted(context.select("visit_occurrence_id", "code").rows()) == sorted(
        [
            (first, "ADMITTED_FROM//Visit//ER"),
            (first, "DISCHARGED_TO//CMS Place of Service//21"),
            (second, "ADMITTED_FROM//admitted_from_source_value//Transfer"),
            (third, "DISCHARGED_TO//discharged_to_source_value//Hospice"),
        ]
    )
    # Every admission source at its visit's (segment's) start and every destination at its end, as the post-check
    # checks real builds: neither before (a leak) nor after its anchor.
    anchored = context_counts(events.lazy())
    assert {p: c["n"] for p, c in anchored.items()} == {
        "ADMITTED_FROM": 2,
        "DISCHARGED_TO": 2,
        "VISIT_DETAIL_ADMITTED_FROM": 1,
        "VISIT_DETAIL_DISCHARGED_TO": 1,
    }
    for prefix, counts in anchored.items():
        assert counts["before"] == counts["after"] == counts["unanchored"] == 0, prefix
    discharge = time_of("DISCHARGED_TO//CMS Place of Service//21", first)
    assert discharge > visit_time(first, "//start")

    details = _context_codes(events.filter(pl.col("table_name") == "visit_detail"))
    segment = events.filter(
        (pl.col("table_name") == "visit_detail")
        & (
            pl.col("visit_occurrence_id")
            == staged["segments"]["visit_occurrence_id"][0]
        )
    )
    assert sorted(details["code"]) == [
        "VISIT_DETAIL_ADMITTED_FROM//Visit//ER",
        "VISIT_DETAIL_DISCHARGED_TO//discharged_to_source_value//Ward",
    ]
    assert set(segment["code"]) >= set(details["code"])

    described = dict(codes.select("code", "description").iter_rows())
    assert described["ADMITTED_FROM//Visit//ER"] == "Emergency Room - Hospital"
    assert (
        described["VISIT_DETAIL_ADMITTED_FROM//Visit//ER"]
        == "Emergency Room - Hospital"
    )
    assert described["DISCHARGED_TO//CMS Place of Service//21"] == "Inpatient Hospital"


def test_the_previous_visit_is_on_the_visit_start(default_5_3):
    events, _, staged = default_5_3
    first, second = staged["visit_ids"][:2]
    linked = events.filter(pl.col("preceding_visit_occurrence_id").is_not_null())
    assert linked.select(
        "visit_occurrence_id", "preceding_visit_occurrence_id", "table_name"
    ).rows() == [(second, first, "visit_occurrence")]
    assert linked["code"].str.ends_with("//start").all()
    assert events.schema["preceding_visit_occurrence_id"] == pl.Int64


def test_the_cause_of_death_at_the_death_time(default_5_3):
    events, codes, _ = default_5_3
    causes = events.filter(pl.col("code").str.starts_with("DEATH_CAUSE//"))
    assert sorted(causes["code"]) == [
        "DEATH_CAUSE//SNOMED//233604007",
        "DEATH_CAUSE//cause_source_value//I21.9",
    ]
    assert death_cause_counts(events.lazy()) == {
        "n": 2,
        "before": 0,
        "after": 0,
        "no_death": 0,
    }
    described = dict(codes.select("code", "description").iter_rows())
    assert described["DEATH_CAUSE//SNOMED//233604007"] == "Pneumonia"


def test_events_carry_their_own_providers_specialty(default_5_3):
    events, *_ = default_5_3
    with_specialty = events.filter(pl.col("provider_specialty").is_not_null())
    assert with_specialty.group_by("table_name", "provider_specialty").len().sort(
        pl.all()
    ).rows() == [
        ("observation", "Medicare Specialty//11", 1),
        ("observation", "specialty_source_value//Cardiology", 1),
        ("procedure_occurrence", "Medicare Specialty//11", len(PROCEDURE_END)),
    ]
    # The visit's provider stays in visit_specialty; visits have no provider here.
    assert events["visit_specialty"].null_count() == events.height


def test_a_5_3_procedure_has_no_end(default_5_3):
    events, *_ = default_5_3
    procedures = events.filter(pl.col("table_name") == "procedure_occurrence")
    assert procedures["code"].to_list() == ["SNOMED//80146002"] * len(PROCEDURE_END)


@pytest.mark.parametrize("run", ["default_5_3", "no_specialty_5_4"])
def test_events_carry_their_visit_detail_id(run, request):
    events, _, staged = request.getfixturevalue(run)
    assert events.schema["visit_detail_id"] == pl.Int64
    procedures = events.filter(pl.col("table_name") == "procedure_occurrence")
    assert set(procedures["visit_detail_id"]) == set(
        staged["procedures"]["visit_detail_id"]
    )
    details = events.filter(pl.col("table_name") == "visit_detail")
    assert details["visit_detail_id"].null_count() == 0
    assert set(details["visit_detail_id"]) == set(
        staged["segments"]["visit_detail_id"].cast(pl.Int64)
    )


def test_a_procedure_end_at_its_end_time(default_5_3, no_specialty_5_4):
    events, codes, _ = no_specialty_5_4
    procedures = events.filter(pl.col("table_name") == "procedure_occurrence")
    ends = procedures.filter(pl.col("code") == "SNOMED//80146002//end").sort("time")
    assert procedures.filter(pl.col("code") == "SNOMED//80146002").height == len(
        PROCEDURE_END
    )
    assert ends["time"].to_list() == [
        datetime(2150, 1, 2, 10, 30),
        datetime(2150, 1, 3, 23, 59, 59),
    ]
    assert (
        dict(codes.select("code", "description").iter_rows())["SNOMED//80146002//end"]
        == "Appendectomy"
    )
    assert events["provider_specialty"].null_count() == events.height

    # The renamed 5.3 columns give the same admission, discharge and death cause events as 5.4.
    default, *_ = default_5_3
    columns = ["subject_id", "time", "code", "visit_occurrence_id"]
    assert (
        _context_codes(events)
        .select(columns)
        .sort(pl.all())
        .equals(_context_codes(default).select(columns).sort(pl.all()))
    )


def test_unknown_times_never_place_context_before_it_is_known(unknown_midnights_5_4):
    """With only dates known, the context lands at the end of its date, never before what it describes.

    The visit and segment starts fall back to 00:00 (anchors), but their admission source to 23:59:59; the
    discharge destination stays with the visit (segment) end, the procedure end and the cause of death at the end
    of their dates, the cause at the death itself.
    """
    events, *_ = unknown_midnights_5_4
    end_of_day = pl.col("time").dt.time() == time(23, 59, 59)
    context = _context_codes(events)
    procedure_ends = events.filter(
        (pl.col("table_name") == "procedure_occurrence")
        & pl.col("code").str.ends_with("//end")
    )
    deaths = events.filter(pl.col("code") == "MEDS_DEATH")
    # The staged context, at least one event of each kind.
    assert context["code"].str.extract(r"^([A-Z_]+)//").unique().sort().to_list() == [
        "ADMITTED_FROM",
        "DEATH_CAUSE",
        "DISCHARGED_TO",
        "VISIT_DETAIL_ADMITTED_FROM",
        "VISIT_DETAIL_DISCHARGED_TO",
    ]
    assert procedure_ends.height == 2
    for kind in (context, procedure_ends, deaths):
        assert kind.filter(~end_of_day).height == 0

    def anchors(table: str, suffix: str) -> pl.DataFrame:
        key = "visit_detail_id" if table == "visit_detail" else "visit_occurrence_id"
        return events.filter(
            (pl.col("table_name") == table) & pl.col("code").str.ends_with(suffix)
        ).select(key, anchor="time")

    # The same checks as the post-check's on real builds (OMOP_MEDS.postcheck).
    anchored = context_counts(events.lazy())
    for table, prefix in (("visit_occurrence", ""), ("visit_detail", "VISIT_DETAIL_")):
        key = "visit_detail_id" if table == "visit_detail" else "visit_occurrence_id"
        admitted = context.filter(
            pl.col("code").str.starts_with(f"{prefix}ADMITTED_FROM//")
        )
        discharged = context.filter(
            pl.col("code").str.starts_with(f"{prefix}DISCHARGED_TO//")
        )
        starts = admitted.join(anchors(table, "//start"), on=key)
        assert (
            starts.height
            == admitted.height
            == anchored[f"{prefix}ADMITTED_FROM"]["n"]
            > 0
        )
        assert discharged.height == anchored[f"{prefix}DISCHARGED_TO"]["n"] > 0
        # The start anchor at 00:00, its admission source at the end of the same date: after it, never before.
        assert (starts["anchor"].dt.time() == time(0)).all()
        assert (starts["time"].dt.date() == starts["anchor"].dt.date()).all()
        assert anchored[f"{prefix}ADMITTED_FROM"]["before"] == 0
        # The discharge destination exactly at the end, never earlier.
        assert anchored[f"{prefix}DISCHARGED_TO"]["before"] == 0
        assert anchored[f"{prefix}DISCHARGED_TO"]["after"] == 0

    assert death_cause_counts(events.lazy())["n"] == 2
    assert death_cause_counts(events.lazy())["before"] == 0
    assert death_cause_counts(events.lazy())["after"] == 0
    assert procedure_ends["time"].dt.date().sort().to_list() == [
        date(2150, 1, 2),
        date(2150, 1, 3),
    ]
