# Contributing

Contributions are welcome: open an [issue](https://github.com/rvandewater/OMOP_MEDS/issues) or a
[pull request](https://github.com/rvandewater/OMOP_MEDS/pulls). This is clinical-data infrastructure: correctness,
reproducibility, privacy and scalability matter more than cleverness. The full project rules for people and coding
agents are in [`AGENTS.md`](https://github.com/rvandewater/OMOP_MEDS/blob/main/AGENTS.md).

## Set up

```bash
git clone https://github.com/rvandewater/OMOP_MEDS && cd OMOP_MEDS
python -m venv .venv && source .venv/bin/activate
pip install -e '.[dev,tests,docs]'
pre-commit install
```

Python `>=3.11.4,<3.14`; CI runs 3.11, 3.12 and 3.13, so keep the code 3.11-compatible.

## Tests

Run routine tests (skipping the two end-to-end tests that download data; drop `-m` to run everything):

```bash
pytest -q -m 'not physionet and not synthea'
```

The CI command also runs the doctests in `src/`:

```bash
HYDRA_FULL_ERROR=1 pytest src/ tests/ --doctest-modules -m 'not physionet and not synthea'
```

The two end-to-end tests run the full ETL over downloaded data:

- `pytest -m synthea` uses OHDSI's [Synthea27Nj](https://github.com/OHDSI/EunomiaDatasets) sample: 28 synthetic
    subjects in OMOP CDM 5.4 (Apache-2.0), pinned and SHA-256 verified, cached in `~/.cache/OMOP_MEDS/test-data`
    (override with `SYNTHEA_OMOP_CACHE_DIR`). CI runs it in its own job on every pull request.
- `pytest -m physionet` downloads the MIMIC-IV OMOP demo (OMOP CDM 5.3) from PhysioNet. CI runs it on pushes to
    `main`, nightly and on demand, but not on pull requests, because PhysioNet is slow and unreliable from CI runners.

`tests/e2e_demo_test.py::test_local_e2e_demo_resources` runs the whole ETL offline over the checked-in
`tests/demo_resources`; prefer it as a smoke test. Which tests fit which change is listed in `AGENTS.md`.

## Code quality

```bash
pre-commit run --all-files
```

The hooks run Ruff (format and lint), Prettier on YAML, mdformat on Markdown, codespell, and security checks such
as `detect-private-key`. If a hook changes files, review the diff and run it again.

## Documentation

This site is built with [MkDocs](https://www.mkdocs.org/) and [Material for MkDocs](https://squidfunk.github.io/mkdocs-material/).
The pages are in `docs/`; the [API reference](api/OMOP_MEDS/index.md) is generated from the docstrings by
[mkdocstrings](https://mkdocstrings.github.io/) (`docs/gen_ref_pages.py`), so document a function in its docstring
(Google style, with doctest `Examples:`) and it appears here.

```bash
mkdocs serve          # live preview at http://127.0.0.1:8000
mkdocs build --strict # what CI runs: broken links and anchors fail the build
```

Building the site never runs the ETL; doctests run in pytest, not in the docs build. The `Docs` workflow builds the
site on every pull request and publishes it to GitHub Pages from `main`.

When you change user-facing behaviour (an option, a default, a supported format), update the matching page under
[Convert your OMOP data](convert/index.md) or [Reference](reference/index.md), and link the
[OHDSI documentation](https://ohdsi.github.io/CommonDataModel/) where the behaviour follows or departs from a CDM
convention.

## Data safety

- Never commit real clinical data, credentials, tokens, local paths, generated ETL outputs or large files.
- Treat OMOP input, MEDS output, notes and patient-level identifiers as sensitive, even when files look like demos.
- Do not print or log rows from real patient tables, especially `note_text` or identifiers. Inspect data through
    schemas, column names, row counts and other aggregates.
- Build tests from tiny synthetic data or `tests/demo_resources`, in `tmp_path`.
- Keep examples on placeholder paths and the public demo.

## Releases

Releases are published to PyPI from tags by the `python-build.yaml` workflow; only maintainers make them.
