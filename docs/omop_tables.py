"""Draw the README's table map: every OMOP CDM 5.5 table, grouped as in the OHDSI CDM diagram, and what it becomes.

What the picture says comes from the package, so it follows the code:

- the tables: ``omop_schema``'s CDM 5.5 table list (a table missing from ``SECTIONS``, or one ``SECTIONS`` names
  that the CDM lacks, stops the script);
- which tables become events, their code patterns and the MEDS fields they fill: the event blocks of
  ``src/OMOP_MEDS/configs/event_configs.yaml`` (a code ``{$x}`` is drawn as ``<x>``; a ``//start`` and ``//end``
  pair as one line);
- which tables add columns to other tables' events: ``COMPUTED``, the columns ``omop_pre_meds`` joins in from
  another table, and the event fields of the spec that read them.

Hand-written are only the groups (``SECTIONS``, as in https://ohdsi.github.io/CommonDataModel/), the spec tables
``omop_pre_meds`` assembles from several CDM tables (``SPEC_TABLES``) and the ``metadata/`` files a table goes to
(``METADATA_FILES``). Colours and badges come from ``omop_timeline.py``. Run ``python docs/omop_tables.py`` (with
the package installed) to rewrite ``docs/assets/omop_tables.svg``; ``tests/test_docs_pictures.py`` fails when the
committed picture is out of date.
"""

import re
from pathlib import Path
from xml.sax.saxutils import escape

import yaml
from omop_schema.versions import get_schema_loader
from omop_timeline import MONO, MUTED, SANS, TABLES, TEXT, badge

SPEC = (
    Path(__file__).parents[1] / "src" / "OMOP_MEDS" / "configs" / "event_configs.yaml"
)
CDM_VERSION = "5.5"

# (title, title colour, panel colour, column, tables), in the OHDSI CDM diagram's order.
SECTIONS = [
    (
        "Standardized clinical data",
        "#17607f",
        "#e6f0f5",
        0,
        [
            "person",
            "observation_period",
            "death",
            "visit_occurrence",
            "visit_detail",
            "condition_occurrence",
            "drug_exposure",
            "procedure_occurrence",
            "device_exposure",
            "measurement",
            "observation",
            "note",
            "note_nlp",
            "episode",
            "specimen",
            "episode_event",
            "fact_relationship",
        ],
    ),
    ("Standardized metadata", "#a3369a", "#f8e8f5", 0, ["cdm_source", "metadata"]),
    (
        "Standardized health system",
        "#c2561a",
        "#fdeee3",
        1,
        ["location", "care_site", "provider"],
    ),
    (
        "Standardized health economics",
        "#5b8a1e",
        "#eff6e4",
        1,
        ["cost", "payer_plan_period"],
    ),
    (
        "Standardized derived elements",
        "#0b7bb5",
        "#e2f2fb",
        1,
        ["condition_era", "drug_era", "dose_era", "cohort", "cohort_definition"],
    ),
    (
        "Standardized vocabularies",
        "#3f7d1f",
        "#e8f3e1",
        1,
        [
            "concept",
            "vocabulary",
            "domain",
            "concept_class",
            "concept_synonym",
            "concept_relationship",
            "relationship",
            "concept_ancestor",
            "source_to_concept_map",
            "drug_strength",
            "pack_content",
            "concept_metadata",
            "concept_relationship_metadata",
        ],
    ),
]

# Spec tables that omop_pre_meds assembles from CDM tables: spec table -> {event block: CDM table}, None for the
# other blocks.
SPEC_TABLES: dict[str, dict] = {}
# Columns omop_pre_meds joins in from another CDM table (pre_meds.py), so that table feeds the events that read them.
COMPUTED = {"care_site_name": "care_site", "visit_specialty": "provider"}
# Tables read for metadata/ (pre_meds.METADATA_TABLES, utils.py; stages.py records the dataset.json ones):
# table -> (file, what it gives).
METADATA_FILES = {
    "concept": ("codes.parquet", "every code's description, domain and class"),
    "concept_relationship": ("codes.parquet", 'parent_codes ("Maps to")'),
    "vocabulary": ("dataset.json", "vocabulary version"),
    "cdm_source": ("dataset.json", "source, release date, CDM version"),
    "metadata": ("dataset.json", "cdm_metadata"),
}
# Fields every event has, or nearly every one: named in the footer, not per table.
COMMON_FIELDS = {"code", "time", "subject_id", "source_block", "visit_occurrence_id"}
# Badges of event tables that have no lane in the timeline.
BADGES = {
    **TABLES,
    "condition_era": ("CE", "#dc2626", True),
    "drug_era": ("DE", "#9333ea", True),
    "dose_era": ("DO", "#9333ea", True),
    "payer_plan_period": ("PP", "#5b8a1e", False),
    "note_nlp": ("NL", "#4f46e5", True),
    "episode": ("EP", "#be123c", False),
}
# Tables converted only when their omop_pre_meds option is on (pre_meds.OPTIONAL_TABLES): noted on the map.
OPTIONAL = {
    "payer_plan_period",
    "note_nlp",
    "episode",
    "condition_era",
    "drug_era",
    "dose_era",
}
METADATA = "#475569"
NAMES = {"cdm_source": "CDM_source", "note_nlp": "Note_NLP"}

WIDTH, COLUMN_X, COLUMN_W = 1100, (12, 562), 526
BOX_W, BOX_H, LINE, GREY_ROW, PAIR_GAP = 172, 24, 13, 30, 8
CODE_CHARS, NOTE_CHARS = 46, 58
GREY = "#9ca3af"


def code_pattern(expression: str) -> str:
    """A code expression of the spec as a pattern: ``f"{$preferred_vocabulary_name ?? 'UNK'}//x"`` -> ``<vocab>//x``.

    >>> code_pattern('f"VISIT_SPECIALTY//{$visit_specialty}"')
    'VISIT_SPECIALTY//<visit_specialty>'
    >>> code_pattern("MEDS_DEATH")
    'MEDS_DEATH'

    Fallbacks after the first f-string (``?? f"...//UNK"``) are left out:

    >>> code_pattern('f"PAYER//{$preferred_vocabulary_name}//x" ?? f"PAYER//src//{$payer_source_value}"')
    'PAYER//<vocab>//x'
    """
    text = str(expression).strip()
    if text.startswith('f"'):
        text = text[2 : text.index('"', 2)]
    names = {"preferred_vocabulary_name": "vocab", "preferred_concept_name": "code"}
    return re.sub(r"\{\$(\w+)[^}]*\}", lambda m: f"<{names.get(m[1], m[1])}>", text)


def events_by_table() -> dict[str, list[tuple[str, dict]]]:
    """The spec's event blocks per CDM table: ``{table: [(block name, block), ...]}``."""
    spec = yaml.safe_load(SPEC.read_text(encoding="utf-8"))
    out: dict[str, list[tuple[str, dict]]] = {}
    for spec_table, blocks in spec.items():
        if (
            spec_table.startswith("_")
            or spec_table in ("etl", "sources")
            or not isinstance(blocks, dict)
        ):
            continue
        for name, block in blocks.items():
            if (
                name.startswith("_")
                or not isinstance(block, dict)
                or "code" not in block
            ):
                continue
            routes = SPEC_TABLES.get(spec_table, {})
            table = routes.get(name, routes.get(None, spec_table))
            out.setdefault(table, []).append((name, block))
    return out


def codes_of(blocks: list[tuple[str, dict]]) -> list[str]:
    """The table's code patterns, a //start and //end pair as one; static codes (no time) marked."""
    patterns: list[str] = []
    for _, block in blocks:
        pattern = code_pattern(block["code"]) + (
            " (static)" if block.get("time") is None else ""
        )
        stem, _, suffix = pattern.rpartition("//")
        if suffix == "end" and f"{stem}//start" in patterns:
            patterns[patterns.index(f"{stem}//start")] = f"{stem}//start, //end"
        else:
            patterns.append(pattern)
    return patterns


def fields_of(blocks: list[tuple[str, dict]]) -> list[str]:
    """The MEDS fields the table's events fill, beyond the common ones, in the spec's order."""
    fields: list[str] = []
    for _, block in blocks:
        fields += [f for f in block if f not in COMMON_FIELDS and f not in fields]
    return fields


def reads(value: object) -> set[str]:
    """The ``$columns`` a spec expression reads."""
    return set(re.findall(r"\$(\w+)", str(value)))


def pack(items: list[str], width: int, sep: str) -> list[str]:
    """Items joined by ``sep`` into lines of at most ``width`` characters (an item longer than that alone)."""
    lines: list[str] = []
    for item in items:
        if lines and len(lines[-1]) + len(sep) + len(item) <= width:
            lines[-1] += sep + item
        else:
            lines.append(item)
    return lines


def outputs() -> dict[str, tuple[str, list[str], list[str]]]:
    """What each converted table becomes: ``{table: (arrow colour, code lines, note lines)}``."""
    events = events_by_table()
    out = {}
    for table, blocks in events.items():
        if table not in BADGES:
            raise SystemExit(
                f"{table} has events in {SPEC.name} but no badge: add it to TABLES or BADGES"
            )
        fields = fields_of(blocks)
        notes = (
            pack(["+ " + fields[0], *fields[1:]], NOTE_CHARS, ", ") if fields else []
        )
        if table in OPTIONAL:
            notes = [*notes, f"off by default; on with {table}=true"]
        out[table] = (BADGES[table][1], pack(codes_of(blocks), CODE_CHARS, "; "), notes)
    for column, source in COMPUTED.items():
        users = [
            t
            for t, blocks in events.items()
            for _, b in blocks
            if any(column in reads(v) for v in b.values())
        ]
        if not users:
            continue
        targets = list(dict.fromkeys(users))
        used = [
            code_pattern(b["code"]) if field == "code" else field
            for t in targets
            for _, b in events[t]
            for field, value in b.items()
            if column in reads(value)
        ]
        colour = BADGES[targets[0]][1]
        code = pack([f"on {', '.join(targets)} events"], CODE_CHARS, "")
        out[source] = (colour, code, pack(list(dict.fromkeys(used)), NOTE_CHARS, "; "))
    for table, (file, note) in METADATA_FILES.items():
        out.setdefault(table, (METADATA, [f"metadata/{file}"], [note]))
    return out


def table_box(x: float, y: float, table: str, converted: bool, with_badge: bool) -> str:
    """A white table box (grey and dashed when not converted), with its timeline badge if it has events."""
    name = NAMES.get(table, table.capitalize())
    stroke, ink, dash = (
        (TEXT, TEXT, "") if converted else (GREY, MUTED, ' stroke-dasharray="3 2"')
    )
    out = [
        f'<rect x="{x}" y="{y}" width="{BOX_W}" height="{BOX_H}" rx="3" fill="#fff" stroke="{stroke}"{dash}/>',
        f'<text x="{x + (24 if with_badge else 8)}" y="{y + BOX_H / 2}" dy="0.35em" '
        f'font-size="{12 if len(name) < 24 else 10.5}" fill="{ink}" font-family="{SANS}">{escape(name)}</text>',
    ]
    if with_badge:
        out.append(badge(x + 12, y + BOX_H / 2, table, palette=BADGES))
    return "".join(out)


def output(x: float, y: float, colour: str, codes: list[str], notes: list[str]) -> str:
    """The arrow out of a table and what it becomes: codes or a file (monospace), then grey notes, a line each."""
    out = [
        f'<line x1="{x}" y1="{y + BOX_H / 2}" x2="{x + 22}" y2="{y + BOX_H / 2}" stroke="{colour}" '
        f'stroke-width="2" marker-end="url(#tip-{colour[1:]})"/>'
    ]
    lines = [(c, colour, MONO, 10.5) for c in codes] + [
        (n, MUTED, SANS, 10) for n in notes
    ]
    top = y + BOX_H / 2 - (len(lines) - 1) * LINE / 2 if len(lines) <= 2 else y + 6
    for i, (text, ink, font, size) in enumerate(lines):
        out.append(
            f'<text x="{x + 30}" y="{top + i * LINE:.1f}" dy="0.35em" font-size="{size}" font-family="{font}" '
            f'fill="{ink}">{escape(text)}</text>'
        )
    return "".join(out)


def check_tables() -> None:
    """Every CDM table is in one section, and every section table is a CDM table."""
    cdm = set(get_schema_loader(CDM_VERSION).get_table_names())
    drawn = [t for *_, tables in SECTIONS for t in tables]
    missing, extra = cdm - set(drawn), set(drawn) - cdm
    if missing or extra or len(drawn) != len(set(drawn)):
        raise SystemExit(
            f"SECTIONS vs CDM {CDM_VERSION}: missing {sorted(missing)}, not in the CDM {sorted(extra)}"
        )


def draw() -> str:
    """The whole SVG: the sections in two columns, each table with its arrow and output."""
    check_tables()
    made = outputs()
    body, colours = [], set()
    y_col = [70.0, 70.0]
    for title, title_colour, panel, col, tables in SECTIONS:
        x0, y0 = COLUMN_X[col], y_col[col]
        parts, y = [], y0 + 34
        # The clinical tables keep the CDM diagram's order; elsewhere grey tables go in pairs after the rest.
        in_order = col == 0
        ordered = tables if in_order else [t for t in tables if t in made]
        for table in ordered:
            if table not in made:
                parts.append(table_box(x0 + 14, y, table, False, False))
                y += GREY_ROW
                continue
            colour, codes, notes = made[table]
            colours.add(colour)
            parts.append(
                table_box(
                    x0 + 14,
                    y,
                    table,
                    True,
                    table in BADGES and table not in COMPUTED.values(),
                )
            )
            parts.append(output(x0 + 14 + BOX_W + 4, y, colour, codes, notes))
            y += max(BOX_H + 16, (len(codes) + len(notes)) * LINE + 14)
        grey = [] if in_order else [t for t in tables if t not in made]
        for i, table in enumerate(grey):
            parts.append(
                table_box(
                    x0 + 14 + (i % 2) * (BOX_W + PAIR_GAP), y, table, False, False
                )
            )
            if i % 2 or i == len(grey) - 1:
                y += GREY_ROW
        height = y - y0 + 4
        body.append(
            f'<rect x="{x0}" y="{y0}" width="{COLUMN_W}" height="{height}" rx="8" fill="{panel}"/>'
            f'<text x="{x0 + 14}" y="{y0 + 22}" font-size="13.5" font-weight="700" fill="{title_colour}">'
            f"{escape(title)}</text>" + "".join(parts)
        )
        y_col[col] = y0 + height + 12
    height = max(y_col) + 34
    markers = "".join(
        f'<marker id="tip-{c[1:]}" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="6" markerHeight="6" '
        f'orient="auto"><path d="M0,0 L8,4 L0,8 z" fill="{c}"/></marker>'
        for c in sorted(colours)
    )
    lines = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {height}" width="{WIDTH}" height="{height}" '
        f'font-family="{SANS}" role="img" aria-label="OMOP CDM tables and what OMOP_MEDS makes of each">',
        f"<defs>{markers}</defs>",
        f'<rect x="0.5" y="0.5" width="{WIDTH - 1}" height="{height - 1}" rx="12" fill="#fff" stroke="#d1d5db"/>',
        f'<text x="{COLUMN_X[0] + 10}" y="30" font-size="15" font-weight="700" fill="{TEXT}">'
        "What OMOP_MEDS makes of each OMOP CDM table</text>",
        f'<text x="{COLUMN_X[0] + 10}" y="49" font-size="11.5" fill="{MUTED}">Grouped as in the OHDSI CDM '
        f"{CDM_VERSION} diagram. A badge marks a table whose rows become events, in the colours of the timeline "
        "above; + lists the MEDS fields they fill.</text>",
        *body,
        f'<text x="{COLUMN_X[0] + 10}" y="{height - 16}" font-size="11" fill="{MUTED}">Grey dashed: not converted. '
        "Every event also has subject_id, time, source_block (its table and event) and, where the row has one, visit_occurrence_id.</text>",
        "</svg>",
    ]
    return "\n".join(lines) + "\n"


if __name__ == "__main__":
    Path(__file__).with_name("assets").joinpath("omop_tables.svg").write_text(
        draw(), encoding="utf-8"
    )
