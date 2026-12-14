"""`convert_in_process`: a few persons converted in one process have the events the batch build gave them.

The order of events of a subject at the same time follows the pre-MEDS tables' row order, which differs between two
batch runs of the same input too (observation, death and note rows): the events are compared in their order by
subject and time, and as a whole."""

from pathlib import Path

import polars as pl
from helpers import run_pre_meds_stage

from OMOP_MEDS.in_process import convert_in_process
from OMOP_MEDS.postcheck import shard_files


def _subset(raw: Path, subset: Path, persons: list[int], vocabulary: bool) -> None:
    """Copy `raw` to `subset` with only the rows of `persons`, and without the concept tables unless `vocabulary`."""
    subset.mkdir()
    for fp in raw.glob("*.csv"):
        if not vocabulary and fp.stem in ("concept", "concept_relationship"):
            continue
        df = pl.read_csv(fp, infer_schema=False)
        if "person_id" in df.columns:
            df = df.filter(pl.col("person_id").cast(pl.Int64).is_in(persons))
        df.write_csv(subset / fp.name)


def test_a_few_persons_converted_in_one_process_have_the_batch_events(
    tmp_path, local_demo_run
):
    batch = pl.concat([pl.read_parquet(fp) for fp in shard_files(local_demo_run.out)])
    reference = local_demo_run.out / "metadata" / "dataset.json"
    # The pre-MEDS vocabulary the batch build wrote (its intermediate outputs are deleted): the same stage, alone.
    vocabulary = run_pre_meds_stage(local_demo_run.raw, tmp_path / "pre_meds")
    most_events = (
        batch.group_by("subject_id")
        .len()
        .sort("len", "subject_id", descending=[True, False])
    )
    persons = most_events["subject_id"][:3].to_list()

    for n, vocabulary_dir in ((1, vocabulary), (3, None)):
        subset = tmp_path / f"subset_{n}"
        _subset(
            local_demo_run.raw, subset, persons[:n], vocabulary=vocabulary_dir is None
        )
        events = convert_in_process(
            subset,
            reference,
            vocabulary_dir=vocabulary_dir,
            work_dir=tmp_path / "work",
            options={"reference_strict": True},
        )
        # A shard is sorted by subject and time; a person's events are in one shard.
        expected = batch.filter(pl.col("subject_id").is_in(persons[:n])).sort(
            "subject_id", maintain_order=True
        )
        assert events.schema == expected.schema
        assert events.height > 0
        assert events.select("subject_id", "time").equals(
            expected.select("subject_id", "time")
        )
        assert events.sort(events.columns, nulls_last=True).equals(
            expected.sort(events.columns, nulls_last=True)
        ), n
    assert not any((tmp_path / "work").iterdir())
