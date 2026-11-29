"""Generate the API reference: one page per module of `src/OMOP_MEDS`, rendered by mkdocstrings.

mkdocs-gen-files runs this at build time, so the reference follows the code: a new module gets a page, and every
page shows its docstrings. Nothing is imported or executed; mkdocstrings reads the source statically. The
literate-nav plugin turns the generated `api/SUMMARY.md` into the "API reference" navigation.

It also fails the build when an option of the OMOP stages (`PRE_MEDS_DEFAULTS`, `CODES_METADATA_DEFAULTS` in
`stages.py`) is missing from `docs/reference/options.md`, and copies the logo from `static/` into the site, so the image is not kept twice in the repository.
"""

import ast
from pathlib import Path

import mkdocs_gen_files

ROOT = Path(__file__).resolve().parent.parent
SRC = ROOT / "src"
PACKAGE = "OMOP_MEDS"

nav = mkdocs_gen_files.Nav()

for path in sorted((SRC / PACKAGE).rglob("*.py")):
    module_path = path.relative_to(SRC).with_suffix("")
    doc_path = path.relative_to(SRC).with_suffix(".md")
    parts = tuple(module_path.parts)

    if parts[-1] == "__init__":
        parts = parts[:-1]
        doc_path = doc_path.with_name("index.md")
    elif parts[-1] == "__main__":
        # The deprecated `OMOP_MEDS` / `MEDS_extract-OMOP` commands.
        doc_path = doc_path.with_name("cli.md")

    nav[parts] = doc_path.as_posix()
    with mkdocs_gen_files.open(Path("api", doc_path), "w") as fd:
        fd.write(f"::: {'.'.join(parts)}\n")
    mkdocs_gen_files.set_edit_path(Path("api", doc_path), path.relative_to(ROOT))

with mkdocs_gen_files.open("api/SUMMARY.md", "w") as nav_file:
    nav_file.writelines(nav.build_literate_nav())

with mkdocs_gen_files.open("assets/omop_to_meds_logo.svg", "wb") as logo:
    logo.write((ROOT / "static" / "omop_to_meds_logo.svg").read_bytes())


def stage_option_names(stages_fp: Path) -> set[str]:
    """The keys of the stage option dicts in `stages.py`, read from its source without importing it."""
    names = set()
    for node in ast.parse(stages_fp.read_text()).body:
        if isinstance(node, ast.AnnAssign) and isinstance(node.value, ast.Dict):
            if node.target.id in {"PRE_MEDS_DEFAULTS", "CODES_METADATA_DEFAULTS"}:
                names |= {
                    k.value for k in node.value.keys if isinstance(k, ast.Constant)
                }
    return names


options_page = (ROOT / "docs" / "reference" / "options.md").read_text()
if undocumented := sorted(
    o
    for o in stage_option_names(SRC / PACKAGE / "stages.py")
    if f"`{o}`" not in options_page
):
    raise ValueError(
        f"Stage options missing from docs/reference/options.md: {undocumented}"
    )
