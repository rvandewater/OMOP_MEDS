from pathlib import Path

import polars as pl
import pyarrow as pa
import pyarrow.parquet as pq

import OMOP_MEDS.pre_meds_data_loader as loader_module
from OMOP_MEDS.pre_meds_data_loader import ShardedTableDataLoader


class _SchemaLoaderStub:
    def __init__(self, table_schemas: dict[str, pa.Schema]):
        self._table_schemas = table_schemas

    def get_pyarrow_schema(self, table_name: str) -> pa.Schema:
        return self._table_schemas[table_name]


def _write_parquet_shards(
    base_dir: Path, table_name: str, row_counts: list[int]
) -> Path:
    table_dir = base_dir / table_name
    table_dir.mkdir(parents=True, exist_ok=True)

    offset = 0
    for idx, n_rows in enumerate(row_counts):
        df = pl.DataFrame(
            {
                "person_id": list(range(offset, offset + n_rows)),
                "value": list(range(n_rows)),
            }
        )
        df.write_parquet(table_dir / f"part_{idx:04d}.parquet")
        offset += n_rows

    return table_dir


def _build_loader(
    chunked_tables: list[str],
    batching_row_threshold: int,
    batch_mode: str = "auto",
    batch_size_shards: int = 1,
    batch_input_rows: int = 0,
) -> ShardedTableDataLoader:
    schema_loader = _SchemaLoaderStub(
        {
            "measurement": pa.schema(
                [
                    pa.field("person_id", pa.int64()),
                    pa.field("value", pa.int64()),
                ]
            )
        }
    )
    return ShardedTableDataLoader(
        schema_loader=schema_loader,
        selector=pl.selectors.all(),
        chunked_tables=chunked_tables,
        batching_row_threshold=batching_row_threshold,
        batch_mode=batch_mode,
        batch_size_shards=batch_size_shards,
        batch_input_rows=batch_input_rows,
    )


def test_should_batch_uses_metadata_row_estimate(tmp_path: Path):
    table_dir = _write_parquet_shards(
        tmp_path, "measurement", [300_000, 400_000, 500_000]
    )
    loader = _build_loader(
        chunked_tables=["measurement"],
        batching_row_threshold=1_000_000,
        batch_mode="auto",
    )

    assert loader.estimate_rows(table_dir) == 1_200_000
    assert loader.should_batch("measurement", table_dir)


def test_should_batch_false_for_non_chunked_table(tmp_path: Path):
    table_dir = _write_parquet_shards(tmp_path, "measurement", [10, 20])
    loader = _build_loader(
        chunked_tables=["observation"],
        batching_row_threshold=1,
        batch_mode="auto",
    )

    assert not loader.should_batch("measurement", table_dir)


def test_iter_table_batches_per_shard_mode(tmp_path: Path):
    table_dir = _write_parquet_shards(tmp_path, "measurement", [3, 4, 5])
    loader = _build_loader(
        chunked_tables=["measurement"],
        batching_row_threshold=1,
        batch_mode="per_shard",
    )

    batches = list(loader.iter_table_batches("measurement", table_dir))
    assert len(batches) == 3
    assert [b.select(pl.len()).collect().item(0, 0) for b in batches] == [3, 4, 5]


def test_mixed_directory_uses_csv_with_batching_enabled(tmp_path: Path):
    table_dir = _write_parquet_shards(tmp_path, "measurement", [3, 4])
    (table_dir / "export.CSV").write_text("person_id,value\n42,7\n")
    loader = _build_loader(["measurement"], batching_row_threshold=0)

    assert not loader.should_batch("measurement", table_dir)
    (batch,) = loader.iter_table_batches("measurement", table_dir)
    assert batch.collect().rows() == [(42, 7)]


def test_iter_table_batches_by_shards_mode(tmp_path: Path):
    table_dir = _write_parquet_shards(tmp_path, "measurement", [2, 2, 2, 2, 2])
    loader = _build_loader(
        chunked_tables=["measurement"],
        batching_row_threshold=1,
        batch_mode="by_shards",
        batch_size_shards=2,
    )

    batches = list(loader.iter_table_batches("measurement", table_dir))
    assert len(batches) == 3
    assert [b.select(pl.len()).collect().item(0, 0) for b in batches] == [4, 4, 2]


def test_iter_table_batches_auto_prefers_row_target(tmp_path: Path):
    table_dir = _write_parquet_shards(tmp_path, "measurement", [3, 4, 2])
    loader = _build_loader(
        chunked_tables=["measurement"],
        batching_row_threshold=1,
        batch_mode="auto",
        batch_size_shards=3,
        batch_input_rows=5,
    )

    batches = list(loader.iter_table_batches("measurement", table_dir))
    assert len(batches) == 2
    assert [b.select(pl.len()).collect().item(0, 0) for b in batches] == [7, 2]


def test_shard_row_counts_are_read_once_per_loader(tmp_path: Path, monkeypatch):
    # On a shared filesystem every footer read waits for the file server: deciding to batch, estimating and
    # building the batches share one read of each shard's row count.
    from OMOP_MEDS import pre_meds_data_loader

    reads: list[Path] = []
    rows = pre_meds_data_loader._parquet_rows
    monkeypatch.setattr(
        pre_meds_data_loader,
        "_parquet_rows",
        lambda path: reads.append(path) or rows(path),
    )
    table_dir = _write_parquet_shards(tmp_path, "measurement", [3, 4, 2, 5])
    loader = _build_loader(
        chunked_tables=["measurement"],
        batching_row_threshold=1,
        batch_mode="by_rows",
        batch_input_rows=5,
    )

    assert loader.estimate_rows(table_dir) == 14
    assert loader.estimate_batches(table_dir) == 2
    batches = list(loader.iter_table_batches("measurement", table_dir))

    assert [b.select(pl.len()).collect().item() for b in batches] == [7, 7]
    assert sorted(reads) == sorted(table_dir.glob("*.parquet"))


def _write_single_file(
    base_dir: Path, table_name: str, n_rows: int, row_group_size: int
) -> Path:
    fp = base_dir / f"{table_name}.parquet"
    pl.DataFrame(
        {"person_id": list(range(n_rows)), "value": list(range(n_rows))}
    ).write_parquet(fp, row_group_size=row_group_size)
    return fp


def test_single_parquet_file_is_batched_in_row_ranges(tmp_path: Path):
    # A Redivis download writes each table as one file, which file grouping cannot split (MEDS-DEV #503).
    fp = _write_single_file(tmp_path, "measurement", 1_050, row_group_size=100)
    loader = _build_loader(
        chunked_tables=["measurement"], batching_row_threshold=500, batch_input_rows=400
    )

    assert loader.should_batch("measurement", fp)
    assert loader.estimate_batches(fp) == 3
    frames = list(loader.iter_table_batches("measurement", fp))
    # Each range is a slice inside the Parquet scan, so it reads only its row groups. A row-dependent step
    # before the slice (a filter, unique, row index) would make every range read the whole file again.
    for frame in frames:
        plan = frame.explain()
        assert "SLICE" in plan[plan.index("Parquet SCAN") :]
    batches = [lf.collect() for lf in frames]
    assert [b.height for b in batches] == [400, 400, 250]
    # The ranges are consecutive and together are the unbatched read, row for row.
    assert pl.concat(batches).equals(loader.load_table(fp).collect())


def test_single_parquet_file_below_threshold_is_read_whole(tmp_path: Path):
    fp = _write_single_file(tmp_path, "measurement", 300, row_group_size=100)
    loader = _build_loader(
        chunked_tables=["measurement"], batching_row_threshold=500, batch_input_rows=100
    )

    assert not loader.should_batch("measurement", fp)
    batches = list(loader.iter_table_batches("measurement", fp))
    assert len(batches) == 1 and batches[0].collect().height == 300


def test_single_parquet_file_uses_threshold_without_row_budget(tmp_path: Path):
    fp = _write_single_file(tmp_path, "measurement", 1_000, row_group_size=100)
    loader = _build_loader(
        chunked_tables=["measurement"],
        batching_row_threshold=300,
        batch_mode="per_shard",
    )

    assert [
        b.collect().height for b in loader.iter_table_batches("measurement", fp)
    ] == [
        300,
        300,
        300,
        100,
    ]


def test_single_parquet_file_not_batched_for_non_chunked_table(tmp_path: Path):
    fp = _write_single_file(tmp_path, "measurement", 1_000, row_group_size=100)
    loader = _build_loader(
        chunked_tables=[], batching_row_threshold=100, batch_input_rows=100
    )

    assert not loader.should_batch("measurement", fp)
    assert len(list(loader.iter_table_batches("measurement", fp))) == 1


def test_large_footer_is_rewritten_in_a_child_process_and_reused(
    tmp_path: Path, monkeypatch
):
    raw = tmp_path / "raw"
    raw.mkdir()
    large = _write_single_file(raw, "measurement", 1_000, row_group_size=10)
    small = _write_single_file(raw, "observation", 1_000, row_group_size=1_000)
    (raw / "person.csv").write_text("person_id\n1\n")
    # Only measurement's footer (100 row groups) is above the threshold.
    monkeypatch.setattr(
        loader_module, "LARGE_FOOTER_BYTES", loader_module.footer_bytes(small)
    )
    view = tmp_path / "view"

    assert (
        loader_module.rewrite_large_footers(
            raw, view, ["measurement", "observation", "person"]
        )
        == view
    )
    rewritten = view / "measurement.parquet"
    assert not rewritten.is_symlink()
    assert (
        pq.ParquetFile(rewritten).metadata.num_row_groups
        < pq.ParquetFile(large).metadata.num_row_groups
    )
    assert pl.read_parquet(rewritten).equals(pl.read_parquet(large))
    assert (view / "observation.parquet").resolve() == small.resolve()
    assert (view / "person.csv").is_symlink()

    # A resumed run reads the earlier rewrite.
    mtime = rewritten.stat().st_mtime_ns
    loader_module.rewrite_large_footers(
        raw, view, ["measurement", "observation", "person"]
    )
    assert rewritten.stat().st_mtime_ns == mtime
