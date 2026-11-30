"""Draw the README's table map: the OMOP CDM 5.5 tables, grouped as in the OHDSI CDM diagram, and what each becomes.

The groups and tables follow https://ohdsi.github.io/CommonDataModel/ (``cdm55.png``). A table that becomes MEDS
events has its timeline badge (``TABLES`` in ``omop_timeline.py``, so both pictures share colours) and an arrow to
its codes; a table that adds columns or metadata has an arrow to where they go; a table OMOP_MEDS does not convert
is grey. Edit ``GROUPS`` and run ``python docs/omop_tables.py`` to rewrite ``docs/assets/omop_tables.svg``.
"""

from pathlib import Path
from xml.sax.saxutils import escape

from omop_timeline import MONO, MUTED, SANS, TABLES, TEXT, badge

# Badges of event tables that have no lane in the timeline.
BADGES = {**TABLES, "dose_era": ("DO", "#9333ea", True)}
METADATA = "#475569"

# (group title, title colour, panel colour, column, rows). A row is (table, badge table or None, arrow colour or
# None, output code, note); arrow colour None means the table is not converted.
GROUPS = [
    (
        "Standardized clinical data",
        "#17607f",
        "#e6f0f5",
        0,
        [
            (
                "Person",
                "person",
                "",
                "MEDS_BIRTH; GENDER//…, RACE//…, ETHNICITY//…",
                "birth time; the others static",
            ),
            (
                "Observation_period",
                "observation_period",
                "",
                "<vocab>//<code>//start, //end",
                "of its period type",
            ),
            ("Death", "death", "", "MEDS_DEATH", ""),
            (
                "Visit_occurrence",
                "visit_occurrence",
                "",
                "Visit//<code>//start, //end",
                "+ VISIT_SPECIALTY//…",
            ),
            (
                "Visit_detail",
                "visit_detail",
                "",
                "VISIT_DETAIL//Visit//<code>//start, //end",
                "",
            ),
            (
                "Condition_occurrence",
                "condition_occurrence",
                "",
                "<vocab>//<code>//start, //end",
                "",
            ),
            (
                "Drug_exposure",
                "drug_exposure",
                "",
                "<vocab>//<code>//start, //end",
                "quantity, route, stop reason",
            ),
            (
                "Procedure_occurrence",
                "procedure_occurrence",
                "",
                "<vocab>//<code>",
                "quantity",
            ),
            (
                "Device_exposure",
                "device_exposure",
                "",
                "<vocab>//<code>//start, //end",
                "quantity",
            ),
            (
                "Measurement",
                "measurement",
                "",
                "<vocab>//<code>",
                "value, unit, text, reference range",
            ),
            ("Observation", "observation", "", "<vocab>//<code>", "value, unit, text"),
            (
                "Note",
                "note",
                "",
                "<vocab>//<code> of its note class",
                "title; at its last edit",
            ),
            ("Note_NLP", None, None, "", ""),
            ("Episode", None, None, "", ""),
            ("Specimen", "specimen", "", "<vocab>//<code>", "quantity, unit"),
            ("Episode_event", None, None, "", ""),
            ("Fact_relationship", None, None, "", ""),
        ],
    ),
    (
        "Standardized health system",
        "#c2561a",
        "#fdeee3",
        1,
        [
            ("Location", None, None, "", ""),
            (
                "Care_site",
                None,
                TABLES["visit_occurrence"][1],
                "on visit starts: text_value",
                "care site name",
            ),
            (
                "Provider",
                None,
                TABLES["visit_occurrence"][1],
                "on visit starts: visit_specialty",
                "its specialty",
            ),
        ],
    ),
    (
        "Standardized health economics",
        "#5b8a1e",
        "#eff6e4",
        1,
        [("Cost", None, None, "", ""), ("Payer_plan_period", None, None, "", "")],
    ),
    (
        "Standardized derived elements",
        "#0b7bb5",
        "#e2f2fb",
        1,
        [
            (
                "Condition_era",
                "condition_era",
                "",
                "CONDITION_ERA//<vocab>//<code>//start, //end",
                "",
            ),
            ("Drug_era", "drug_era", "", "DRUG_ERA//<vocab>//<code>//start, //end", ""),
            ("Dose_era", "dose_era", "", "DOSE_ERA//<vocab>//<code>//start, //end", ""),
            ("Cohort", None, None, "", ""),
            ("Cohort_definition", None, None, "", ""),
        ],
    ),
    (
        "Standardized vocabularies",
        "#3f7d1f",
        "#e8f3e1",
        1,
        [
            (
                "Concept",
                None,
                METADATA,
                "every <vocab>//<code>; codes.parquet",
                "description, domain, class",
            ),
            ("Vocabulary", None, METADATA, "dataset.json", "vocabulary version"),
            (
                "Concept_relationship",
                None,
                METADATA,
                "codes.parquet: parent_codes",
                '"Maps to"',
            ),
            *(
                (name, None, None, "", "")
                for name in (
                    "Domain",
                    "Concept_class",
                    "Concept_synonym",
                    "Relationship",
                    "Concept_ancestor",
                    "Source_to_concept_map",
                    "Drug_strength",
                    "Pack_content",
                    "Concept_metadata",
                    "Concept_relationship_metadata",
                )
            ),
        ],
    ),
    (
        "Standardized metadata",
        "#a3369a",
        "#f8e8f5",
        0,
        [
            (
                "CDM_source",
                None,
                METADATA,
                "dataset.json",
                "source, release date, CDM version",
            ),
            ("Metadata", None, METADATA, "dataset.json", ""),
        ],
    ),
]

WIDTH, COLUMN_X, COLUMN_W = 1100, (12, 562), 526
BOX_W, BOX_H, ROW, GREY_ROW, PAIR_GAP = 172, 24, 40, 30, 8
GREY = "#9ca3af"


def table_box(x: float, y: float, name: str, table: str | None, converted: bool) -> str:
    """A white table box (grey and dashed when not converted), with its timeline badge if it has events."""
    stroke, ink, dash = (
        (TEXT, TEXT, "") if converted else (GREY, MUTED, ' stroke-dasharray="3 2"')
    )
    out = [
        f'<rect x="{x}" y="{y}" width="{BOX_W}" height="{BOX_H}" rx="3" fill="#fff" stroke="{stroke}"{dash}/>',
        f'<text x="{x + (24 if table else 8)}" y="{y + BOX_H / 2}" dy="0.35em" '
        f'font-size="{12 if len(name) < 24 else 10.5}" fill="{ink}" '
        f'font-family="{SANS}">{escape(name)}</text>',
    ]
    if table:
        out.append(badge(x + 12, y + BOX_H / 2, table, palette=BADGES))
    return "".join(out)


def output(x: float, y: float, colour: str, code: str, note: str) -> str:
    """The arrow out of a table and what it becomes: codes or a file (monospace), and a short note (grey)."""
    out = [
        f'<line x1="{x}" y1="{y}" x2="{x + 22}" y2="{y}" stroke="{colour}" stroke-width="2" '
        f'marker-end="url(#tip-{colour[1:]})"/>',
        f'<text x="{x + 30}" y="{y}" dy="{"-0.15em" if note else "0.35em"}" font-size="10.5" font-family="{MONO}" '
        f'fill="{colour}">{escape(code)}</text>',
    ]
    if note:
        out.append(
            f'<text x="{x + 30}" y="{y}" dy="1.05em" font-size="10" fill="{MUTED}" font-family="{SANS}">'
            f"{escape(note)}</text>"
        )
    return "".join(out)


def draw() -> str:
    """The whole SVG: the groups in two columns, each table with its arrow and output."""
    body, colours = [], {METADATA, TABLES["visit_occurrence"][1]}
    y_col = [70.0, 70.0]
    for title, title_colour, panel, col, rows in GROUPS:
        x0, y0 = COLUMN_X[col], y_col[col]
        parts, y = [], y0 + 34
        converted = [r for r in rows if r[2] is not None]
        grey = [r for r in rows if r[2] is None]
        # Keep the CDM diagram's order in the clinical group; elsewhere grey tables go in pairs after the rest.
        ordered = rows if title == "Standardized clinical data" else converted
        for name, table, colour, code, note in ordered:
            if colour is None:
                parts.append(table_box(x0 + 14, y, name, None, False))
                y += GREY_ROW
                continue
            colour = colour or BADGES[table][1]
            colours.add(colour)
            parts.append(table_box(x0 + 14, y, name, table, True))
            parts.append(output(x0 + 14 + BOX_W + 4, y + BOX_H / 2, colour, code, note))
            y += ROW
        if ordered is converted:
            for i, (name, *_) in enumerate(grey):
                parts.append(
                    table_box(
                        x0 + 14 + (i % 2) * (BOX_W + PAIR_GAP), y, name, None, False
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
    return (
        "\n".join(
            [
                f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {height}" width="{WIDTH}" '
                f'height="{height}" font-family="{SANS}" role="img" aria-label="OMOP CDM tables and what OMOP_MEDS '
                'makes of each">',
                f"<defs>{markers}</defs>",
                f'<rect x="0.5" y="0.5" width="{WIDTH - 1}" height="{height - 1}" rx="12" fill="#fff" stroke="#d1d5db"/>',
                f'<text x="{COLUMN_X[0] + 10}" y="30" font-size="15" font-weight="700" fill="{TEXT}">What OMOP_MEDS '
                "makes of each OMOP CDM table</text>",
                f'<text x="{COLUMN_X[0] + 10}" y="49" font-size="11.5" fill="{MUTED}">Grouped as in the OHDSI CDM 5.5 '
                "diagram. A badge marks a table whose rows become events, in the colours of the timeline above; "
                "metadata/ files in grey.</text>",
                *body,
                f'<text x="{COLUMN_X[0] + 10}" y="{height - 16}" font-size="11" fill="{MUTED}">Grey dashed: not '
                "converted. codes.parquet and dataset.json are in metadata/; every event also has table_name.</text>",
                "</svg>",
            ]
        )
        + "\n"
    )


if __name__ == "__main__":
    Path(__file__).with_name("assets").joinpath("omop_tables.svg").write_text(
        draw(), encoding="utf-8"
    )
