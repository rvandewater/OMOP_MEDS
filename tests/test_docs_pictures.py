"""The README's pictures (docs/assets/*.svg) are drawn by docs/omop_timeline.py and docs/omop_tables.py, the table
map from event_configs.yaml and omop_schema: a change to either that is not redrawn fails here."""

import sys
from pathlib import Path

import pytest

DOCS = Path(__file__).parents[1] / "docs"


@pytest.mark.parametrize("name", ["omop_timeline", "omop_tables"])
def test_picture_is_current(name, monkeypatch):
    monkeypatch.syspath_prepend(str(DOCS))
    module = __import__(name)
    try:
        committed = (DOCS / "assets" / f"{name}.svg").read_text(encoding="utf-8")
        assert module.draw() == committed, (
            f"docs/assets/{name}.svg is out of date: run python docs/{name}.py"
        )
    finally:
        sys.modules.pop(name, None)
