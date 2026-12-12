"""ETL runs that several test modules read, made once per test session.

A full ETL run (`meds-extract-run spec=OMOP`, `omop_run.run_omop`) takes 10-30 s, most of the suite's time.
Modules that convert the same staged input with the same options read one shared run instead of making their
own. Under pytest-xdist every worker is a process of its own, with its own session fixtures: the first worker
that asks for a run makes it, under a file lock, in a directory all workers of the session share, and the others
wait for it and read it. Its input and output are made read-only: copy them (`helpers.writable_copy`) to change
anything.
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
