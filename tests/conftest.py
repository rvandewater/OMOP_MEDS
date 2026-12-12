"""ETL runs that several test modules read, made once per test session.

A full ETL run (`meds-extract-run spec=OMOP`, `omop_run.run_omop`) takes 10-30 s, most of the suite's time.
Modules that convert the same staged input with the same options read one shared run instead of making their
own. Under pytest-xdist every worker is a process of its own, with its own session fixtures: the first worker
that asks for a run makes it, under a file lock, in a directory all workers of the session share, and the others
wait for it and read it. Its input and output are made read-only: copy them (`helpers.writable_copy`) to change
anything.

Under `--dist loadfile`, the modules that run the ETL also start first (`pytest_collection_modifyitems`).
"""

import fcntl
import json
import os
import shutil
from collections.abc import Callable
from dataclasses import dataclass
from functools import partial
from pathlib import Path

import pytest
from helpers import stage_local_demo_omop, stage_visit_details
from omop_run import run_omop


@dataclass(frozen=True)
class SharedRun:
    """A shared ETL run: its staged OMOP input and its MEDS output, both read-only."""

    raw: Path
    out: Path


def _make_read_only(root: Path) -> None:
    for path in sorted(root.rglob("*"), reverse=True):
        path.chmod(0o555 if path.is_dir() else 0o444)
    root.chmod(0o555)


@pytest.fixture(scope="session")
def shared_etl_run(tmp_path_factory) -> Callable[..., SharedRun]:
    """`shared_etl_run(name, stage, *args, env=None)`: `stage(raw)` stages the input, then `run_omop(out, raw,
    *args, env=env)` converts it; once per session and `name`, which must always come with the same arguments."""
    base = tmp_path_factory.getbasetemp()
    # pytest-xdist gives each worker the basetemp `<session basetemp>/popen-gwN`: their parent is the session's.
    root = (
        base.parent if os.environ.get("PYTEST_XDIST_WORKER") else base
    ) / "shared_etl_runs"
    root.mkdir(exist_ok=True)

    def run(
        name: str,
        stage: Callable[[Path], object],
        *args: str,
        env: dict[str, str] | None = None,
    ) -> SharedRun:
        run_dir = root / name
        done = root / f"{name}.done"
        key = json.dumps({"args": args, "env": env or {}}, sort_keys=True)
        with open(root / f"{name}.lock", "w") as lock:
            fcntl.flock(lock, fcntl.LOCK_EX)
            if not done.is_file():
                # A worker whose run failed leaves its partial output: start over.
                shutil.rmtree(run_dir, ignore_errors=True)
                stage(run_dir / "raw")
                run_omop(run_dir / "out", run_dir / "raw", *args, env=env)
                _make_read_only(run_dir)
                done.write_text(key)
            assert done.read_text() == key, (
                f"The shared run {name} was made with other arguments: {done.read_text()}"
            )
        return SharedRun(run_dir / "raw", run_dir / "out")

    return run


@pytest.fixture(scope="session")
def local_demo_run(shared_etl_run) -> SharedRun:
    """The checked-in demo resources (`helpers.stage_local_demo_omop`, OMOP 5.3) with the default options."""
    return shared_etl_run(
        "local_demo", stage_local_demo_omop, "skip_stages=[sumeds_enrich]"
    )


@pytest.fixture(scope="session")
def visit_details_run(shared_etl_run) -> Callable[[str], SharedRun]:
    """`visit_details_run(version)`: the demo with visit_detail segments (`helpers.stage_visit_details`) in the
    column layout of `version`, converted as that version with the default options. The version is the stage
    option `omop_version`, over `OMOP_VERSION=5.3`, which it takes precedence over."""

    def run(version: str) -> SharedRun:
        return shared_etl_run(
            f"visit_details_{version}",
            partial(stage_visit_details, version),
            "skip_stages=[sumeds_enrich]",
            f"overrides=['++stage_cfg.omop_version={version}']",
            env={"OMOP_VERSION": "5.3"},
        )

    return run


# --- scheduling under pytest-xdist --------------------------------------------------------------------------------

#: The fixtures that run the ETL (or wait for a shared run).
ETL_FIXTURES = {"shared_etl_run", "local_demo_run", "visit_details_run"}
#: The modules that run the ETL most (three to five runs each), heaviest first: they start first. Other modules
#: that run it follow, then the rest. A module missing here only starts later.
HEAVIEST_MODULES = (
    "test_end_before_start.py",
    "test_run_with_enrichment.py",
    "test_record_type_leak_guard.py",
    "test_spec_joins.py",
    "test_stages.py",
    "test_unknown_midnight.py",
    "test_visit_specialty.py",
    "test_visit_context.py",
)


def _runs_the_etl(item: pytest.Item) -> bool:
    if not isinstance(item, pytest.Function):  # doctests
        return False
    return (
        hasattr(item.module, "run_omop")
        or bool(ETL_FIXTURES & set(item.fixturenames))
        or hasattr(item.cls, "run_etl")
    )


def pytest_configure(config):
    # `--dist loadfile` hands out the modules with the most tests first; the modules that run the ETL, with few
    # tests but most of the time, would come last and keep a few workers busy long after the others are done.
    # Keep the collection order instead, which `pytest_collection_modifyitems` starts with those modules.
    if getattr(config.option, "dist", "no") == "loadfile":
        config.option.loadscopereorder = False


def pytest_collection_modifyitems(items: list[pytest.Item]) -> None:
    etl_modules = {item.path for item in items if _runs_the_etl(item)}

    def rank(item: pytest.Item) -> int:
        if item.path.name in HEAVIEST_MODULES:
            return HEAVIEST_MODULES.index(item.path.name)
        return len(HEAVIEST_MODULES) + (item.path not in etl_modules)

    # Stable: each module's tests keep their order.
    items.sort(key=rank)
