"""Convert a small OMOP input, such as a few persons, to MEDS events in one process (`convert_in_process`).

`meds-extract-run spec=OMOP` runs every stage as a process of its own and splits and shards the subjects: on a
few persons it takes seconds of process start-up for well under a second of work, and its default split needs at
least three subjects. `convert_in_process` runs the same code in this process: the `omop_pre_meds` stage's pre-MEDS
conversion (`OMOP_MEDS.pre_meds.main`), MEDS-Extract's event extraction of the spec (`TableConfig.apply_join` and
`TableConfig.extract_events`), its merge (`merge_subdirs_and_sort`'s deduplication and sort) and its final schema
(`meds.DataSchema.align`), and the changes `omop_codes_metadata` makes to the events. It writes no splits, shards or
metadata, and runs no suMEDS enrichment.

It always builds with the settings of a reference build (`reference_dataset`, see `OMOP_MEDS.reference`): its
options, `midnight_is_unknown_time: auto` decisions and kept source values, and the visit columns and left-out
columns of its `omop_codes_metadata` stage. The events of a person are then those the reference's batch build
gives them.
"""

from __future__ import annotations

import argparse
import logging
import os
import tempfile
from collections.abc import Mapping
from pathlib import Path
from typing import Any

import polars as pl

logger = logging.getLogger(__name__)

#: The pre-MEDS vocabulary files of a build (`OMOP_MEDS.pre_meds_utils.set_up_metadata`), which `vocabulary_dir`
#: holds: the input's concept and concept_relationship tables, and the code metadata made of them.
VOCABULARY_FILES = ("concept.parquet", "concept_relationship.parquet", "codes.parquet")
#: MEDS-Extract's internal columns, which its merge stage drops.
INTERNAL_COLUMNS = ("code_components", "metadata_components")


def convert_in_process(
    input_dir: Path | str,
    reference_dataset: Path | str,
    *,
    vocabulary_dir: Path | str | None = None,
    spec: Path | str | None = None,
    pre_meds_config: Path | str | None = None,
    work_dir: Path | str | None = None,
    options: Mapping[str, Any] | None = None,
) -> pl.DataFrame:
    """Convert the OMOP tables in `input_dir`, typically of a few persons, to MEDS events in this process, as the
    batch build `reference_dataset` converted its persons.

    The events are those `meds-extract-run` writes for these persons with the reference's settings, in one frame:
    `subject_id`, `time`, `code`, `numeric_value`, `text_value` and the spec's extension columns, with the MEDS
    schema's types, sorted by `subject_id` and `time` as in a MEDS data shard. For small inputs only: everything is
    read into memory; convert a whole dataset with `meds-extract-run spec=OMOP`.

    Args:
        input_dir: The OMOP tables (as for `meds-extract-run ... input_dir=`): any format the ETL reads.
        reference_dataset: The `metadata/dataset.json` of the batch build (or its directory) whose settings to
            convert with (the `omop_pre_meds` option `reference_dataset`); with `reference_strict` in `options`,
            a differing vocabulary version, configs or OMOP_MEDS version is an error.
        vocabulary_dir: The pre-MEDS vocabulary of the reference build (`concept.parquet`,
            `concept_relationship.parquet` and `codes.parquet` of its `omop_pre_meds` output; keep that with
            `"overrides=['cleanup_intermediates=false']"`). Used instead of the input's concept tables, which the
            input then needs not have, and not rewritten: converting a full vocabulary is most of the work on a
            small input.
        spec: The MESSY spec (a registered name, `pkg://` reference or path); default the packaged `OMOP`. Its
            `omop_pre_meds` options apply, as in a batch run.
        pre_meds_config: A site's pre-MEDS config, as the `omop_pre_meds` option of that name (which a reference
            does not set).
        work_dir: Where the temporary pre-MEDS tables are written; a new temporary directory by default. They are
            deleted when done.
        options: Further `omop_pre_meds` options (e.g. `reference_strict`, `limit_subjects`); an option left at
            its default takes the reference's value. For live use on an ongoing admission, pass
            `{"open_visit_known_at_end": "query_time", "query_time": "now"}` once those options are in (PR #144),
            so rows known only at the end of a visit without an end are placed at the query time.

    Returns:
        The MEDS events of the persons of `input_dir`.

    Raises:
        ValueError: On an unknown option, an option that contradicts the reference's data-derived settings, or
            (with `reference_strict`) a mismatch with the reference.
    """
    from MEDS_extract.config import MessyConfig
    from omegaconf import OmegaConf

    from .pre_meds import main as pre_meds_main
    from .reference import load_reference
    from .stages import PRE_MEDS_DEFAULTS, PRE_MEDS_STAGE, _apply_reference
    from .stages import pre_meds_config as make_pre_meds_config

    messy = MessyConfig.load(str(spec or "OMOP"))
    spec_options = {s.name: s.options for s in messy.etl.pre_stages}.get(
        PRE_MEDS_STAGE, {}
    )
    run_options = {**PRE_MEDS_DEFAULTS, **spec_options, **(options or {})}
    if unknown := sorted(set(run_options) - set(PRE_MEDS_DEFAULTS)):
        raise ValueError(
            f"Unknown {PRE_MEDS_STAGE} option(s) {unknown}; known: {sorted(PRE_MEDS_DEFAULTS)}"
        )
    run_options["reference_dataset"] = str(Path(reference_dataset).expanduser())
    if pre_meds_config is not None:
        run_options["pre_meds_config"] = str(Path(pre_meds_config).expanduser())
    for key in ("tables_to_ignore", "pre_meds_chunked_tables"):
        run_options[key] = list(run_options[key])
    reference = load_reference(run_options["reference_dataset"])
    input_dir = Path(input_dir).expanduser()
    if work_dir is not None:
        Path(work_dir).mkdir(parents=True, exist_ok=True)
    with tempfile.TemporaryDirectory(
        prefix="omop_meds_in_process_", dir=work_dir
    ) as tmp:
        tmp = Path(tmp)
        pre_meds_dir = tmp / PRE_MEDS_STAGE
        pre_meds_dir.mkdir()
        if vocabulary_dir is not None:
            input_dir = _with_vocabulary(
                input_dir, Path(vocabulary_dir).expanduser(), tmp / "input"
            )
            for name in VOCABULARY_FILES:
                if (fp := Path(vocabulary_dir).expanduser() / name).is_file():
                    os.symlink(fp.resolve(), pre_meds_dir / name)
        run_options = _apply_reference(
            OmegaConf.create({"input_dir": str(input_dir)}),
            pre_meds_dir,
            run_options,
            messy,
        )
        join_keys: dict[str, list[list[str]]] = {}
        for table in messy.event_tables:
            for join in table.joins:
                join_keys.setdefault(join.input_prefix, []).append(list(join.right_on))
        pre_meds_main(
            make_pre_meds_config(
                input_dir,
                pre_meds_dir,
                required_tables=messy.needed_source_columns(),
                join_keys=join_keys,
                **run_options,
            )
        )
        events = extract_events(messy, input_dir, pre_meds_dir, tmp / "parquet")
    return finish_events(events, reference.record)


def _with_vocabulary(input_dir: Path, vocabulary_dir: Path, view_dir: Path) -> Path:
    """A directory of links to the OMOP tables of `input_dir`, plus `vocabulary_dir`'s concept and
    concept_relationship tables where the input has none: pre-MEDS then sees the vocabulary as in the reference
    build (e.g. whether there is a concept_relationship table)."""
    from omop_schema.utils import get_table_path

    from .pre_meds import DEMO_FILE_PREFIX, find_omop_root

    view_dir.mkdir()
    for entry in find_omop_root(input_dir).iterdir():
        os.symlink(entry.resolve(), view_dir / entry.name)
    for table in ("concept", "concept_relationship"):
        fp = vocabulary_dir / f"{table}.parquet"
        has_table = get_table_path(view_dir, table) or get_table_path(
            view_dir, DEMO_FILE_PREFIX + table
        )
        if fp.is_file() and not has_table:
            os.symlink(fp.resolve(), view_dir / fp.name)
    return view_dir


def extract_events(
    messy: Any, input_dir: Path, pre_meds_dir: Path, parquet_dir: Path
) -> pl.DataFrame:
    """The MEDS events the MESSY spec `messy` extracts from the pre-MEDS tables in `pre_meds_dir` (else, per table,
    from `input_dir`), for every subject, merged and sorted as MEDS-Extract's stages do, in the MEDS schema.

    Each stage's step, in this process and without splits: `convert_to_parquet` (a CSV table converted into
    `parquet_dir` with `MEDS_extract.io.convert_csv_to_parquet`, a Parquet one linked there, each read projected to
    the columns the spec reads), `convert_to_subject_sharded` (the table's joins, the rows with a subject),
    `convert_to_MEDS_events` (`TableConfig.extract_events`), `merge_to_MEDS_cohort` (its tables in the spec's order,
    without MEDS-Extract's internal columns, unique rows, stably sorted by subject and time) and
    `finalize_MEDS_data` (`meds.DataSchema.align`). Each table is read into memory.
    """
    from meds import DataSchema
    from MEDS_extract.io import (
        convert_csv_to_parquet,
        resolve_raw_source_files,
        scan_source,
    )

    needed = messy.needed_source_columns()
    for prefix, columns in needed.items():
        root, fps = resolve_raw_source_files(input_dir, prefix, [pre_meds_dir])
        for fp in fps:
            dest = parquet_dir / Path(fp).relative_to(root)
            dest.parent.mkdir(parents=True, exist_ok=True)
            if dest.name.lower().endswith((".parquet", ".par")):
                os.symlink(Path(fp).resolve(), dest)
            else:
                name = dest.name.removesuffix(".gz").removesuffix(".csv")
                convert_csv_to_parquet(
                    fp, dest.with_name(f"{name}.parquet"), columns or None
                )
    # `merge_to_MEDS_cohort`'s default (`unique_by: "*"`) and `convert_to_MEDS_events`'s (with the spec's etl option).
    do_dedup = bool(messy.etl.stage_options.get("do_dedup_text_and_numeric", True))
    events = []
    for table in messy.iter_tables():
        df = scan_source(table.source_files(parquet_dir))
        if columns := needed.get(table.input_prefix):
            df = df.select(columns)
        df = table.apply_join(df, parquet_dir).filter(
            table.subject_id_polars_expr.is_not_null()
        )
        rows = table.extract_events(
            df.collect().lazy(), do_dedup_text_and_numeric=do_dedup
        ).collect()
        events.append(rows.drop(INTERNAL_COLUMNS, strict=False).lazy())
    merged = (
        pl.concat(events, how="diagonal_relaxed")
        .unique(maintain_order=True)
        .sort("subject_id", "time", maintain_order=True)
        .collect()
    )
    return pl.from_arrow(DataSchema.align(merged.to_arrow()))


def finish_events(events: pl.DataFrame, record: Mapping[str, Any]) -> pl.DataFrame:
    """`events` changed as the `omop_codes_metadata` stage of the build that recorded `record` (the `omop_meds`
    block of its `metadata/dataset.json`) changed its data: every event of a visit given the visit's values of its
    `visit_columns_on_all_events` (`OMOP_MEDS.data_shards.with_visit_columns`, as for the data shards), and its
    `columns_left_out` dropped.

    Examples:
        >>> from datetime import datetime
        >>> events = pl.DataFrame({
        ...     "subject_id": [1, 1], "time": [datetime(2020, 1, 1), datetime(2020, 1, 2)],
        ...     "code": ["Visit//IP//start", "LOINC//1"], "visit_occurrence_id": [7, 7],
        ...     "visit_specialty": ["NUCC//X", None], "record_type": [None, None],
        ...     "source_block": ["visit_occurrence/visit", "measurement/measurement"],
        ... })
        >>> record = {"visit_columns_on_all_events": ["visit_specialty"], "columns_left_out": ["record_type"]}
        >>> out = finish_events(events, record)
        >>> out.columns, out["visit_specialty"].to_list()
        (['subject_id', 'time', 'code', 'visit_occurrence_id', 'visit_specialty', 'source_block'], ['NUCC//X', 'NUCC//X'])
    """
    from .data_shards import visit_columns_present, with_visit_columns

    columns = list(record.get("visit_columns_on_all_events") or [])
    events, _ = with_visit_columns(
        events, visit_columns_present(events.schema, columns)
    )
    return events.drop(record.get("columns_left_out") or [], strict=False)


def main(argv: list[str] | None = None) -> None:
    parser = argparse.ArgumentParser(
        prog="omop-meds-convert-in-process",
        description="Convert a small OMOP input (e.g. a few persons) to MEDS events in one process, with the "
        "settings of a reference build. For whole datasets, use meds-extract-run spec=OMOP.",
    )
    parser.add_argument(
        "--input-dir", required=True, type=Path, help="The OMOP tables."
    )
    parser.add_argument(
        "--reference",
        required=True,
        type=Path,
        help="The metadata/dataset.json of the reference build.",
    )
    parser.add_argument(
        "--out",
        required=True,
        type=Path,
        help="The Parquet file to write the events to.",
    )
    parser.add_argument(
        "--vocabulary-dir",
        type=Path,
        help="The reference build's pre-MEDS vocabulary (concept, concept_relationship, codes .parquet).",
    )
    parser.add_argument("--spec", help="The MESSY spec (default: OMOP).")
    parser.add_argument("--pre-meds-config", type=Path, help="A site pre-MEDS config.")
    parser.add_argument("--work-dir", type=Path, help="Where temporary files go.")
    args = parser.parse_args(argv)
    logging.basicConfig(level=logging.INFO)
    events = convert_in_process(
        args.input_dir,
        args.reference,
        vocabulary_dir=args.vocabulary_dir,
        spec=args.spec,
        pre_meds_config=args.pre_meds_config,
        work_dir=args.work_dir,
    )
    args.out.parent.mkdir(parents=True, exist_ok=True)
    events.write_parquet(args.out)
    logger.info(
        f"Wrote {events.height:,} events of {events['subject_id'].n_unique():,} subjects to {args.out}."
    )
