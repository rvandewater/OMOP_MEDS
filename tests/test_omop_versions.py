"""OMOP CDM versions: the per-version pre-MEDS configs and what each version produces.

The configs are checked against the CDM tables and fields of `omop_schema`'s schemas, which its own tests hold
to the official CDM specification, not only against each other: a configured column that is no CDM field is
left out, so a wrong field name drops data (with a warning).
"""

from pathlib import Path

import polars as pl
import pytest
from omegaconf import OmegaConf
from helpers import (
    CDM,
    CONFIGS,
    N_SPECIMENS,
    VISIT_COLUMNS_RENAMED_IN_5_4,
    stage_demo_as,
)

from OMOP_MEDS.omop_versions import (
    EXTENSION_COLUMNS,
    SUPPORTED_OMOP_VERSIONS,
    configured_columns,
    get_schema_loader,
    load_pre_meds_config,
    load_pre_meds_tables,
    normalize_omop_version,
    pre_meds_config_path,
)
from OMOP_MEDS import PRE_MEDS_COMMON_CFG
from OMOP_MEDS.pre_meds import main as pre_meds_main
from OMOP_MEDS.stages import pre_meds_config
from OMOP_MEDS.postcheck import read_events

CONSECUTIVE_VERSIONS = list(zip(SUPPORTED_OMOP_VERSIONS, SUPPORTED_OMOP_VERSIONS[1:]))


# --- versions ----------------------------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("given", "expected"),
    [(5.3, "5.3"), ("5.4", "5.4"), ("v5.4.2", "5.4"), (" 5.5 ", "5.5"), (5.50, "5.5")],
)
def test_normalize_omop_version(given, expected):
    assert normalize_omop_version(given) == expected


@pytest.mark.parametrize("given", ["5.2", "6.0", "5", "five", "", None])
def test_unsupported_omop_versions_are_rejected(given):
    with pytest.raises(
        ValueError,
        match="supported versions: 5.3, 5.4, 5.5. Set OMOP_VERSION to one of them.",
    ):
        normalize_omop_version(given)


@pytest.mark.parametrize("version", SUPPORTED_OMOP_VERSIONS)
def test_every_supported_version_has_a_config_and_a_schema(version):
    assert pre_meds_config_path(version).is_file()
    assert get_schema_loader(version).version == version


# --- per-version configs against the CDM -------------------------------------------------------------------


@pytest.mark.parametrize("version", SUPPORTED_OMOP_VERSIONS)
def test_configured_tables_and_columns_are_cdm_fields(version):
    # Under their CDM 5.4 name, for fields in the block's column_renames.
    unknown = {
        table: sorted(
            set().union(*configured_columns(block).values())
            - {
                block.get("column_renames", {}).get(c, c)
                for c in CDM[version].get(table, {})
            }
            - EXTENSION_COLUMNS.get(table, set())
        )
        for table, block in CONFIGS[version].items()
    }

    assert set(CONFIGS[version]) <= set(CDM[version])
    assert {table: cols for table, cols in unknown.items() if cols} == {}


@pytest.mark.parametrize("version", SUPPORTED_OMOP_VERSIONS)
def test_column_renames_are_fields_cdm_5_4_renamed(version):
    renames = {
        table: block["column_renames"]
        for table, block in CONFIGS[version].items()
        if "column_renames" in block
    }

    for table, table_renames in renames.items():
        for old, new in table_renames.items():
            assert old in CDM[version][table] and old not in CDM["5.4"][table]
            assert new in CDM["5.4"][table] and new not in CDM[version][table]
            assert CDM[version][table][old] == CDM["5.4"][table][new]
    # Every field CDM 5.4 renamed in a configured table.
    expected = {} if version != "5.3" else {"visit_occurrence": 4, "visit_detail": 5}
    assert {t: len(r) for t, r in renames.items()} == expected


def _renamed(version: str, table: str) -> tuple[dict, dict]:
    """A table's CDM fields under the names its block's `column_renames` gives them, and its block without them."""
    block = dict(CONFIGS[version][table])
    renames = block.pop("column_renames", {})
    return {renames.get(c, c): t for c, t in CDM[version][table].items()}, block


@pytest.mark.parametrize(("older", "newer"), CONSECUTIVE_VERSIONS)
def test_tables_the_cdm_left_unchanged_are_configured_alike(older, newer):
    # A fix made in one version's file must be made in the others too. Tables whose fields CDM 5.4 only renamed
    # (visit_occurrence, visit_detail) count as unchanged once the older block's column_renames are applied.
    common = set(CONFIGS[older]) & set(CONFIGS[newer])
    old = {t: _renamed(older, t) for t in common}
    new = {t: _renamed(newer, t) for t in common}
    unchanged = [t for t in common if old[t][0] == new[t][0]]

    assert {"visit_occurrence", "visit_detail"} <= set(unchanged)
    assert {t: new[t][1] for t in unchanged} == {t: old[t][1] for t in unchanged}


def test_omop_5_5_config_is_the_5_4_config_plus_fields_new_in_5_5():
    def without_5_5_fields(table: str, block: dict) -> dict:
        new = set(CDM["5.5"][table]) - set(CDM["5.4"].get(table, {}))
        return {
            k: [c for c in v if c not in new] if isinstance(v, list) else v
            for k, v in block.items()
        }

    stripped = {t: without_5_5_fields(t, b) for t, b in CONFIGS["5.5"].items()}

    assert stripped == CONFIGS["5.4"]
    assert {
        "value_as_date",
        "value_as_source_concept_id",
        "unit_source_concept_id",
    } <= set(CONFIGS["5.5"]["observation"]["output_data_cols"])
    assert {"visit_occurrence_id", "visit_detail_id"} <= set(
        CONFIGS["5.5"]["specimen"]["output_data_cols"]
    )


@pytest.mark.parametrize(
    ("yaml_text", "match"),
    [
        pytest.param(
            "observation:\n  '5.4':\n    reference_cols: [observation_concept_id]\n",
            r"`observation` must be a table block .* got unknown keys \['5.4'\]",
            id="nested_version_block",
        ),
        pytest.param(
            "subject_id: person_id\n",
            "`subject_id` must be a table block .* got 'person_id'. Shared settings belong in common.yaml",
            id="shared_setting",
        ),
    ],
)
def test_config_blocks_that_are_not_table_blocks_fail_loudly(
    tmp_path: Path, monkeypatch, yaml_text, match
):
    (tmp_path / "omop_5.4.yaml").write_text(yaml_text)
    monkeypatch.setattr("OMOP_MEDS.omop_versions.PRE_MEDS_CFG_DIR", tmp_path)

    with pytest.raises(ValueError, match=match):
        load_pre_meds_tables("5.4")


SITE_MEASUREMENT = {"output_data_cols": ["measurement_date", "xtn_lab_site"]}


def test_a_site_config_replaces_its_tables_and_settings_and_inherits_the_rest(
    tmp_path: Path,
):
    site = tmp_path / "site.yaml"
    OmegaConf.save({"measurement": SITE_MEASUREMENT, "known_at_visit_end": {}}, site)

    tables, common = load_pre_meds_config("5.4", site)

    packaged_common = OmegaConf.to_container(OmegaConf.load(str(PRE_MEDS_COMMON_CFG)))
    assert OmegaConf.to_container(tables) == {
        **CONFIGS["5.4"],
        "measurement": SITE_MEASUREMENT,
    }
    assert OmegaConf.to_container(common) == {
        **packaged_common,
        "known_at_visit_end": {},
    }
    assert OmegaConf.to_container(load_pre_meds_config("5.4")[1]) == packaged_common


@pytest.mark.parametrize(
    ("key", "value"),
    [
        # It never dropped a column (#87).
        ("metadata_cols_to_drop", {"columns": [], "patterns": ["(?i)xtn_"]}),
        # Removed: enabled, it broke every table (#116).
        ("nlp_features", {"enabled": True, "text_column": "note_text"}),
    ],
)
def test_a_site_config_with_a_deprecated_setting_warns_and_ignores_it(
    tmp_path: Path, caplog, key, value
):
    # Site configs written for these keys keep working.
    site = tmp_path / "site.yaml"
    OmegaConf.save({"measurement": SITE_MEASUREMENT, key: value}, site)

    with caplog.at_level("WARNING", logger="OMOP_MEDS.omop_versions"):
        tables, common = load_pre_meds_config("5.4", site)

    assert key not in common
    assert (
        list(tables.measurement.output_data_cols)
        == SITE_MEASUREMENT["output_data_cols"]
    )
    assert f"site.yaml: `{key}` is deprecated and ignored" in caplog.text


def test_the_packaged_config_has_no_setting_that_drops_or_selects_columns_for_every_table():
    common = OmegaConf.load(str(PRE_MEDS_COMMON_CFG))
    assert not {"metadata_cols_to_drop", "output_data_cols"} & set(common)


@pytest.mark.parametrize(
    ("site", "match"),
    [
        pytest.param(
            {"measurements": SITE_MEASUREMENT},
            r"site.yaml: `measurements` is neither a table of the OMOP 5.4 pre-MEDS config \[.*'measurement'",
            id="unknown_table",
        ),
        pytest.param(
            {"subject_id": "pid"},
            r"site.yaml: `subject_id` is neither .* nor a shared setting \['known_at_visit_end', 'placeholder_ids', 'placeholder_values'\]",
            id="setting_read_on_import",
        ),
        pytest.param(
            # It would select columns for every table at once, and used to invert the selection (#87).
            {"output_data_cols": ["xtn_lab_site"]},
            r"site.yaml: a top-level `output_data_cols` is not supported: columns are kept per table",
            id="top_level_output_data_cols",
        ),
        pytest.param(
            {"measurement": {"output_data_col": ["xtn_lab_site"]}},
            r"site.yaml: `measurement` must be a table block .* got unknown keys \['output_data_col'\]",
            id="unknown_block_key",
        ),
        pytest.param(
            {"measurement": ["xtn_lab_site"]},
            r"site.yaml: `measurement` must be a table block .* got \[",
            id="not_a_block",
        ),
    ],
)
def test_a_site_config_with_unknown_tables_or_keys_fails_naming_them(
    tmp_path: Path, site: dict, match: str
):
    OmegaConf.save(site, tmp_path / "site.yaml")

    with pytest.raises(ValueError, match=match):
        load_pre_meds_config("5.4", tmp_path / "site.yaml")


# --- pre-MEDS and MEDS output per version ------------------------------------------------------------------


def _main_cfg(raw: Path, root: Path):
    return pre_meds_config(raw, root / "pre_MEDS", do_overwrite=True)


def _non_null_counts(df: pl.DataFrame, columns: list[str]) -> dict[str, int]:
    return {c: df.height - df[c].null_count() for c in columns}


@pytest.mark.parametrize("version", SUPPORTED_OMOP_VERSIONS)
def test_pre_meds_keeps_each_versions_cdm_columns(tmp_path: Path, monkeypatch, version):
    raw = stage_demo_as(version, tmp_path / "raw")
    monkeypatch.setenv("OMOP_VERSION", version)

    pre_meds_main(_main_cfg(raw, tmp_path / "out"))

    pre = tmp_path / "out" / "pre_MEDS"
    # Every version gives the CDM 5.4 names (OMOP 5.3's are renamed).
    admission = list(VISIT_COLUMNS_RENAMED_IN_5_4.values())
    persons = pl.read_csv(raw / "person.csv").select("person_id")
    raw_visits = (
        pl.read_csv(raw / "visit_occurrence.csv")
        .join(persons, on="person_id", how="semi")
        .rename(VISIT_COLUMNS_RENAMED_IN_5_4, strict=False)
    )
    visits = pl.read_parquet(pre / "visit_occurrence.parquet")
    assert _non_null_counts(visits, admission) == _non_null_counts(
        raw_visits, admission
    )
    assert not set(VISIT_COLUMNS_RENAMED_IN_5_4) & set(visits.columns)
    assert "preferred_time" in pl.read_parquet(pre / "note.parquet").columns

    specimens = pl.read_parquet(pre / "specimen.parquet")
    observations = pl.read_parquet(pre / "observation.parquet")
    assert specimens.height == N_SPECIMENS
    if version == "5.5":
        new = ["value_as_date", "unit_source_concept_id", "value_as_source_concept_id"]
        raw_observations = pl.read_csv(raw / "observation.csv", infer_schema=False)
        assert _non_null_counts(observations, new) == _non_null_counts(
            raw_observations, new
        )
        assert observations.schema["value_as_date"] == pl.Date
        assert observations.schema["value_as_source_concept_id"] == pl.Int64
        assert specimens["visit_occurrence_id"].null_count() == 0
        assert specimens.schema["visit_occurrence_id"] == pl.Int64
    else:
        assert "value_as_date" not in observations.columns
        assert "visit_occurrence_id" not in specimens.columns


def test_the_same_export_in_each_versions_layout_gives_the_same_meds_events(
    visit_details_run,
):
    """The demo with visit_detail segments (`helpers.stage_visit_details`, which adds the specimens of
    `stage_demo_as`) in each version's column layout; the version given as the stage option, which takes
    precedence over OMOP_VERSION (5.3). The runs are shared (`conftest.visit_details_run`)."""
    events = {}
    for version in SUPPORTED_OMOP_VERSIONS:
        df = read_events(visit_details_run(version).out)
        events[version] = df.sort(df.columns, nulls_last=True)

    assert (
        events["5.3"].filter(pl.col("table_name") == "specimen").height == N_SPECIMENS
    )
    assert events["5.3"].filter(pl.col("table_name") == "visit_detail").height > 0
    assert events["5.4"].equals(events["5.3"])
    assert events["5.5"].equals(events["5.3"])
