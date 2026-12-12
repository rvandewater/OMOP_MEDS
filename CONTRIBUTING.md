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
HYDRA_FULL_ERROR=1 pytest src/ tests/ --doctest-modules -n auto --dist loadfile -m 'not physionet and not synthea'
```

`-n auto --dist loadfile` (pytest-xdist, in the `tests` extra) runs the test files in parallel, one worker per core;
drop it to run them one after another.

A full ETL run takes 10-30 s, most of the suite's time, so tests share them. Tests that read the output of the same
input and options use one run per session, also across workers (`tests/conftest.py`: `local_demo_run`,
`visit_details_run`; its output is read-only). A test of behaviour that does not depend on the OMOP version runs the
whole ETL in one version and checks that the others give the same pre-MEDS tables (`assert_same_pre_meds` in
`tests/helpers.py`). Reuse these before adding a run.

The two end-to-end tests run the full ETL over downloaded data:

- `pytest -m synthea` uses OHDSI's [Synthea27Nj](https://github.com/OHDSI/EunomiaDatasets) sample: 28 synthetic
    subjects in OMOP CDM 5.4 (Apache-2.0), pinned and SHA-256 verified, cached in `~/.cache/OMOP_MEDS/test-data`
    (override with `SYNTHEA_OMOP_CACHE_DIR`). CI runs it in its own job on every pull request.
- `pytest -m physionet` downloads the MIMIC-IV OMOP demo (OMOP CDM 5.3) from PhysioNet. CI runs it in its own job on
    pushes to `main`, nightly and on demand, but not on pull requests, because PhysioNet is slow and unreliable from
    CI runners.

`tests/e2e_demo_test.py::test_local_e2e_demo_resources` runs the whole ETL offline over the checked-in
`tests/demo_resources`; prefer it as a smoke test. Which tests fit which change is listed in `AGENTS.md`.

## Code quality

```bash
pre-commit run --all-files
```

The hooks run Ruff (format and lint), Prettier on YAML, mdformat on Markdown, codespell, and security checks such
as `detect-private-key`. If a hook changes files, review the diff and run it again.

## Documentation

The [documentation site](https://rvandewater.github.io/OMOP_MEDS/) is built with [MkDocs](https://www.mkdocs.org/) and [Material for MkDocs](https://squidfunk.github.io/mkdocs-material/).
The pages are in `docs/`; the [API reference](https://rvandewater.github.io/OMOP_MEDS/api/OMOP_MEDS/) is generated from the docstrings by
[mkdocstrings](https://mkdocstrings.github.io/) (`docs/gen_ref_pages.py`), so document a function in its docstring
(Google style, with doctest `Examples:`) and it appears there.

```bash
mkdocs serve          # live preview at http://127.0.0.1:8000
mkdocs build --strict # what CI runs: broken links and anchors fail the build
```

Building the site never runs the ETL; doctests run in pytest, not in the docs build. The `Docs` workflow builds the
site on every pull request and publishes it to GitHub Pages from `main`.

When you change user-facing behaviour (an option, a default, a supported format), update the matching page under
[Convert your OMOP data](https://rvandewater.github.io/OMOP_MEDS/convert/) or [Reference](https://rvandewater.github.io/OMOP_MEDS/reference/), and link the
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

Only maintainers release. The version comes from the git tag through `setuptools_scm`, so there is no version
number to edit, and a release is a pushed tag `vX.Y.Z` on `main`. Breaking changes raise the minor version while
the package is below 1.0; fixes raise the patch version.

### Before tagging

1. Merge everything meant for the release, and check that CI on `main` is green.
2. Check that the documentation's "new in X.Y.Z" notes name this version, and add a section to
    [Upgrading](https://rvandewater.github.io/OMOP_MEDS/reference/upgrading/) (`docs/reference/upgrading.md`) for
    breaking changes: changed codes, defaults, outputs.
3. Draft the release notes from the pull requests merged since the last tag
    (`git log --oneline vLAST..origin/main`), with breaking changes first.
4. Optionally, build locally to see the version `setuptools_scm` computes: before tagging, `uvx --from build  pyproject-build` names a development version such as `0.6.1.devN`.

### Tag and push

```bash
git switch main && git pull --tags
git tag -a vX.Y.Z -m "OMOP_MEDS X.Y.Z"
git push origin vX.Y.Z
```

The push starts `.github/workflows/python-build.yaml`, which:

1. builds the wheel and the source distribution (it does this on every push);
2. on a tag only, publishes them to [PyPI](https://pypi.org/project/OMOP-MEDS/) with
    [trusted publishing](https://docs.pypi.org/trusted-publishers/): no token, through the `pypi` GitHub environment
    (approve the run in the Actions tab if that environment requires it). The PyPI project trusts this repository,
    the workflow `python-build.yaml` and the environment `pypi`; `static/pypi_trusted_publisher_example.png` shows
    the setting;
3. signs the files with [Sigstore](https://www.sigstore.dev/) and creates the GitHub release `vX.Y.Z` with them,
    with empty notes.

### After the workflow

```bash
gh release edit vX.Y.Z --notes-file notes.md   # or: --generate-notes
pip index versions OMOP-MEDS                    # the new version is listed
```

Install the new version in a fresh environment and run the
[quickstart](https://rvandewater.github.io/OMOP_MEDS/getting-started/demo/) once. Then bump pins elsewhere: MEDS-DEV
datasets built with OMOP_MEDS (e.g. `EHRShot-OMOP`, `INSPECT-OMOP`) and site configs that pin a git commit.

The documentation site deploys from `main`, not from tags, so it may describe unreleased changes; those pages mark
them "new in X.Y.Z (unreleased)".

### If something goes wrong

- **The build or PyPI step fails before publishing:** delete the tag (`git push --delete origin vX.Y.Z`,
    `git tag -d vX.Y.Z`), fix the problem on `main`, and tag again.
- **The version is already on PyPI:** PyPI never accepts the same version twice. Do not move or reuse a published
    tag. Fix the problem on `main` and release the next patch version.
