"""visit_detail segments (ICU stays, ward transfers) become `VISIT_DETAIL//...//start` and `//end` events."""

from datetime import time

import polars as pl
import pytest
from helpers import CARE_SITES, VISIT_DETAIL_SEGMENTS

from OMOP_MEDS.omop_versions import SUPPORTED_OMOP_VERSIONS
from OMOP_MEDS.postcheck import read_events

ICU = "VISIT_DETAIL//Visit//OMOP4822460"


@pytest.mark.parametrize("version", SUPPORTED_OMOP_VERSIONS)
def test_visit_detail_segments_become_start_and_end_events(visit_details_run, version):
    # The run of `stage_visit_details(version)` as `version`, shared with test_omop_versions.
    run = visit_details_run(version)
    raw, cohort = run.raw, run.out
    segments = pl.read_csv(raw / "visit_detail.csv", infer_schema=False).with_columns(
        pl.col("visit_occurrence_id", "person_id").cast(pl.Int64)
    )
    events = read_events(cohort)

    details = events.filter(pl.col("table_name") == "visit_detail")
    starts = details.filter(pl.col("code").str.ends_with("//start"))
    ends = details.filter(pl.col("code").str.ends_with("//end"))
    assert details["code"].str.starts_with("VISIT_DETAIL//").all()
    assert starts.height == len(VISIT_DETAIL_SEGMENTS)
    assert ends.height == sum(ended for *_, ended in VISIT_DETAIL_SEGMENTS)
    assert details["time"].null_count() == 0
    assert details["visit_occurrence_id"].null_count() == 0
    assert set(details["visit_occurrence_id"]) == set(segments["visit_occurrence_id"])

    assert starts.filter(pl.col("code") == f"{ICU}//start").height == 2
    assert ends.filter(pl.col("code") == f"{ICU}//end").height == 2
    assert starts.filter(pl.col("code") == "VISIT_DETAIL//Visit//IP//start").height == 2
    # Concept 0 keeps its event, under the table's fallback vocabulary.
    unmapped = "VISIT_DETAIL//OMOP_visit_detail//UNK"
    assert details.filter(pl.col("code").str.starts_with(unmapped)).height == 2
    # A segment coded IP is no admission: Visit//IP//start counts the IP visits only.
    n_ip_visits = (
        pl.read_csv(raw / "visit_occurrence.csv", infer_schema=False)
        .filter(pl.col("visit_concept_id") == "9201")
        .height
    )
    assert n_ip_visits > 0
    assert events.filter(pl.col("code") == "Visit//IP//start").height == n_ip_visits

    # The care site's name on the start; null for a care site missing from care_site.
    assert sorted(starts["text_value"].drop_nulls()) == sorted(
        CARE_SITES[care_site]
        for _, care_site, *_ in VISIT_DETAIL_SEGMENTS
        if care_site in CARE_SITES
    )
    assert starts["text_value"].null_count() == 1
    assert ends["text_value"].null_count() == ends.height

    # The date-only segment starts at the start of its date, as visits do, and ends at the end of its end date.
    date_only = segments.filter(pl.col("visit_detail_start_datetime").is_null())
    date_only_events = details.join(
        date_only.select("visit_occurrence_id"), on="visit_occurrence_id"
    )
    assert date_only_events.height == 2
    assert dict(
        date_only_events.select(
            pl.col("code").str.extract(r"//(start|end)$"), pl.col("time").dt.time()
        ).iter_rows()
    ) == {"start": time(0), "end": time(23, 59, 59)}

    codes = pl.read_parquet(cohort / "metadata" / "codes.parquet")
    described = dict(
        codes.filter(pl.col("tables").list.contains("visit_detail"))
        .select("code", "description")
        .iter_rows()
    )
    assert described[f"{ICU}//start"] == "Intensive Care"
    assert described[f"{ICU}//end"] == "Intensive Care"
    assert described["VISIT_DETAIL//Visit//IP//start"] == "Inpatient Visit"
