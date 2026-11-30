"""Draw the README's timeline: one made-up subject's events, a lane per OMOP table, merged into one MEDS stream.

Edit ``TABLES`` (a lane's badge and colour) or ``EVENTS`` (one MEDS event each), then run
``python docs/omop_timeline.py`` to rewrite ``docs/assets/omop_timeline.svg``. Standard library only.
"""

from datetime import datetime
from pathlib import Path
from xml.sax.saxutils import escape

# Lanes, top to bottom: OMOP table -> (badge letters, colour, hollow badge).
TABLES = {
    "person": ("PE", "#475569", False),
    "visit_occurrence": ("V", "#15803d", False),
    "visit_detail": ("VD", "#65a30d", False),
    "condition_occurrence": ("C", "#dc2626", False),
    "procedure_occurrence": ("PR", "#ea580c", False),
    "measurement": ("M", "#2563eb", False),
    "drug_exposure": ("D", "#9333ea", False),
    "device_exposure": ("DV", "#a16207", False),
    "observation": ("O", "#0891b2", False),
    "specimen": ("S", "#db2777", False),
    "note": ("N", "#4f46e5", False),
    "condition_era": ("CE", "#dc2626", True),
    "drug_era": ("DE", "#9333ea", True),
    "observation_period": ("OP", "#0d9488", False),
    "death": ("†", "#111827", False),
}

# One MEDS event each: (table, time, code, note, label side). Time "static" has no time; "birth" is MEDS_BIRTH,
# drawn left of the axis break. A note starting with "from " draws a hollow badge at that time with an arrow
# (the note's note_datetime, moved to its last edit). Side "r" or "l" of the badge.
EVENTS = [
    ("person", "static", "", "", "r"),
    ("person", "static", "", "", "r"),
    ("person", "static", "", "", "r"),
    ("person", "birth", "", "", "r"),
    ("visit_occurrence", "2023-03-02 08:10", "Visit//ERIP//start", "", "r"),
    ("visit_occurrence", "2023-03-05 14:30", "Visit//ERIP//end", "", "l"),
    ("visit_occurrence", "2023-03-07 00:00", "Visit//OP//start", "", "l"),
    ("visit_occurrence", "2023-03-07 23:59:59", "Visit//OP//end", "", "r"),
    (
        "visit_detail",
        "2023-03-02 13:00",
        "VISIT_DETAIL//Visit//OMOP4822460//start",
        "",
        "r",
    ),
    (
        "visit_detail",
        "2023-03-05 06:00",
        "VISIT_DETAIL//Visit//OMOP4822460//end",
        "ICU",
        "r",
    ),
    (
        "condition_occurrence",
        "2023-03-02 23:59:59",
        "SNOMED//233604007//start",
        "date only → 23:59:59",
        "r",
    ),
    ("condition_occurrence", "2023-03-05 23:59:59", "SNOMED//233604007//end", "", "r"),
    (
        "procedure_occurrence",
        "2023-03-02 09:30",
        "SNOMED//399208008",
        "chest X-ray",
        "r",
    ),
    ("measurement", "2023-03-02 08:45", "LOINC//1988-5", "182 mg/L", "r"),
    ("measurement", "2023-03-04 06:00", "LOINC//1988-5", "40 mg/L", "r"),
    ("drug_exposure", "2023-03-02 10:15", "RxNorm//1665021//start", "", "r"),
    ("drug_exposure", "2023-03-05 10:15", "RxNorm//1665021//end", "", "r"),
    ("device_exposure", "2023-03-02 13:00", "HCPCS//A4615//start", "", "r"),
    ("device_exposure", "2023-03-05 06:00", "HCPCS//A4615//end", "", "r"),
    ("observation", "2023-03-02 09:00", "LOINC//72166-2", "Never smoker", "r"),
    ("specimen", "2023-03-02 08:40", "SNOMED//119297000", "blood", "r"),
    (
        "note",
        "2023-03-05 18:20",
        "LOINC//18842-5",
        "from 2023-03-05 09:00: at its last edit",
        "r",
    ),
    (
        "condition_era",
        "2023-03-02 23:59:59",
        "CONDITION_ERA//SNOMED//233604007//start",
        "",
        "r",
    ),
    (
        "condition_era",
        "2023-03-05 23:59:59",
        "CONDITION_ERA//SNOMED//233604007//end",
        "",
        "r",
    ),
    ("drug_era", "2023-03-02 23:59:59", "DRUG_ERA//RxNorm//2193//start", "", "r"),
    ("drug_era", "2023-03-05 23:59:59", "DRUG_ERA//RxNorm//2193//end", "", "r"),
    (
        "observation_period",
        "2023-03-02 00:00",
        "Type Concept//OMOP4976890//start",
        "date only → 00:00",
        "r",
    ),
    (
        "observation_period",
        "2023-03-08 23:59:59",
        "Type Concept//OMOP4976890//end",
        "",
        "l",
    ),
    ("death", "2023-03-08 23:59:59", "MEDS_DEATH", "date only → 23:59:59", "l"),
]
PERSON_LABEL = "MEDS_BIRTH (1958-04-12) · static, no time: GENDER//Female, RACE//<id>, ETHNICITY//<id>"
BIRTH_TICK = "12 Apr 1958"

DAY0, DAYS = datetime(2023, 3, 2), 7
WIDTH, X_LABEL, X_STATIC, X_BIRTH, X_BREAK, X0, X1 = 1040, 22, 208, 250, 275, 300, 1000
LANE, Y_LANES, R = 30, 78, 8
SANS = "-apple-system, BlinkMacSystemFont, 'Segoe UI', Helvetica, Arial, sans-serif"
MONO = "ui-monospace, SFMono-Regular, Menlo, Consolas, monospace"
GRID, MUTED, TEXT = "#e5e7eb", "#6b7280", "#1f2937"


def x_of(time: str) -> float:
    """Horizontal position of an event time; static events and birth sit left of the axis break."""
    if time in ("static", "birth"):
        return X_STATIC if time == "static" else X_BIRTH
    days = (datetime.fromisoformat(time) - DAY0).total_seconds() / 86400
    return X0 + days * (X1 - X0) / DAYS


def badge(
    x: float, y: float, table: str, ghost: bool = False, palette: dict | None = None
) -> str:
    """A circle with the table's letters (from ``palette``, else ``TABLES``); hollow for eras, dashed for a time an
    event was moved from."""
    letters, colour, hollow = (palette or TABLES)[table]
    fill, ink = ("#fff", colour) if hollow or ghost else (colour, "#fff")
    dash = ' stroke-dasharray="2 2"' if ghost else ""
    return (
        f'<circle cx="{x:.1f}" cy="{y:.1f}" r="{R}" fill="{fill}" stroke="{colour}" stroke-width="1.5"{dash}/>'
        f'<text x="{x:.1f}" y="{y:.1f}" dy="0.35em" text-anchor="middle" font-size="7.5" font-weight="700" '
        f'fill="{ink}" font-family="{SANS}">{escape(letters)}</text>'
    )


def zigzag(x: float, y0: float, y1: float) -> str:
    """A vertical zigzag at x from y0 to y1: the axis break between birth and the shown week."""
    points, y, step = [], y0, 6
    while y <= y1:
        points.append(f"{x + (3 if len(points) % 2 else -3):.1f},{y:.1f}")
        y += step
    return f'<polyline points="{" ".join(points)}" fill="none" stroke="#9ca3af" stroke-width="1.2"/>'


def label(x: float, y: float, side: str, code: str, note: str) -> str:
    """The event's code (monospace) and a short note (grey), beside its badge."""
    anchor, dx = ("start", R + 5) if side == "r" else ("end", -R - 5)
    parts = (
        [f'<tspan font-family="{MONO}" fill="{TEXT}">{escape(code)}</tspan>']
        if code
        else []
    )
    if note:
        parts.append(
            f'<tspan fill="{MUTED}">{" · " if code else ""}{escape(note)}</tspan>'
        )
    return (
        f'<text x="{x + dx:.1f}" y="{y:.1f}" dy="0.35em" text-anchor="{anchor}" font-size="10.5" '
        f'font-family="{SANS}">{"".join(parts)}</text>'
    )


def stacks(
    xs_tables: list[tuple[float, str]], gap: float = 2 * R + 4
) -> list[tuple[float, list[str]]]:
    """Group the time-sorted events into stacks of events closer than ``gap`` pixels, at the first one's x."""
    groups: list[tuple[float, list[str]]] = []
    for x, table in xs_tables:
        if groups and x - groups[-1][0] < gap:
            groups[-1][1].append(table)
        else:
            groups.append((x, [table]))
    return groups


def draw() -> str:
    """The whole SVG: header, one lane per table, then the merged stream on one axis."""
    y_lanes_end = Y_LANES + LANE * len(TABLES)
    events = [(x_of(t), table) for table, t, *_ in EVENTS]
    order = {"static": 0, "birth": 1}
    timed = sorted(events, key=lambda e: (order.get(e[1], 2) if e[0] < X0 else 2, e[0]))
    groups = stacks(timed)
    tallest = max(len(tables) for _, tables in groups)
    y_title2 = y_lanes_end + 30
    y_axis = y_title2 + 22 + tallest * (2 * R + 2) + 6
    height = y_axis + 70
    out = [
        f'<svg xmlns="http://www.w3.org/2000/svg" viewBox="0 0 {WIDTH} {height}" width="{WIDTH}" height="{height}" '
        f'font-family="{SANS}" role="img" aria-label="OMOP tables merged into one MEDS timeline">',
        f'<rect x="0.5" y="0.5" width="{WIDTH - 1}" height="{height - 1}" rx="12" fill="#fff" stroke="#d1d5db"/>',
        f'<text x="{X_LABEL}" y="30" font-size="15" font-weight="700" fill="{TEXT}">'
        "Each OMOP table adds events to one subject’s timeline</text>",
        f'<text x="{X_LABEL}" y="49" font-size="11.5" fill="{MUTED}">One circle is one MEDS event, placed at '
        "its time; the letters and colour show the table it comes from.</text>",
    ]
    # Day grid, labelled once per day, down through the lanes to the merged axis.
    for d in range(DAYS + 1):
        x = X0 + d * (X1 - X0) / DAYS
        out.append(
            f'<line x1="{x:.1f}" y1="{Y_LANES - 6}" x2="{x:.1f}" y2="{y_axis}" stroke="{GRID}"/>'
        )
        if d < DAYS:
            day = DAY0.replace(day=DAY0.day + d)
            xm = x + (X1 - X0) / DAYS / 2
            out.append(
                f'<text x="{xm:.1f}" y="{Y_LANES - 10}" text-anchor="middle" font-size="11" fill="{MUTED}">'
                f"{day:%a} {day.day} {day:%b}</text>"
            )
    for x, text in ((X_STATIC, "static"), (X_BIRTH, "birth")):
        out.append(
            f'<text x="{x}" y="{Y_LANES - 10}" text-anchor="middle" font-size="11" fill="{MUTED}">{text}</text>'
        )
    # Lanes.
    for i, (table, (_, colour, _)) in enumerate(TABLES.items()):
        y = Y_LANES + i * LANE + LANE / 2
        if i % 2 == 0:
            out.append(
                f'<rect x="10" y="{y - LANE / 2:.1f}" width="{WIDTH - 20}" height="{LANE}" fill="#f8fafc"/>'
            )
        out.append(badge(X_LABEL + R, y, table))
        out.append(
            f'<text x="{X_LABEL + 2 * R + 7}" y="{y:.1f}" dy="0.35em" font-size="12" font-family="{MONO}" '
            f'fill="{colour}" font-weight="600">{table}</text>'
        )
    lane_y = {table: Y_LANES + i * LANE + LANE / 2 for i, table in enumerate(TABLES)}
    for table, time, code, note, side in EVENTS:
        x, y = x_of(time), lane_y[table]
        if note.startswith("from "):
            moved_from, note = note[5:].split(": ", 1)
            xg = x_of(moved_from)
            out.append(badge(xg, y, table, ghost=True))
            out.append(
                f'<line x1="{xg + R + 1:.1f}" y1="{y:.1f}" x2="{x - R - 3:.1f}" y2="{y:.1f}" '
                f'stroke="{TABLES[table][1]}" stroke-width="1.2" marker-end="url(#arrow)"/>'
            )
        out.append(badge(x, y, table))
        if code or note:
            out.append(label(x, y, side, code, note))
    out.append(label(X0, lane_y["person"], "r", "", PERSON_LABEL))
    # The axis break: birth is decades before the week shown.
    out.append(zigzag(X_BREAK - 3, Y_LANES - 4, y_lanes_end + 4))
    out.append(zigzag(X_BREAK + 3, Y_LANES - 4, y_lanes_end + 4))
    # The merged stream.
    out.append(
        f'<text x="{X_LABEL}" y="{y_title2}" font-size="13" font-weight="700" fill="{TEXT}">'
        '▼ In MEDS: all of them in one stream per subject (<tspan font-family="'
        + MONO
        + '">data/</tspan>), '
        "sorted by time</text>"
    )
    out.append(
        f'<text x="{X_LABEL}" y="{y_title2 + 17}" font-size="11.5" fill="{MUTED}">Events at nearly the same time '
        "are stacked, earliest nearest the axis.</text>"
    )
    out.append(
        f'<line x1="{X_BIRTH}" y1="{y_axis}" x2="{X_BREAK - 9}" y2="{y_axis}" stroke="{TEXT}" stroke-width="2"/>'
        f'<line x1="{X_BREAK + 9}" y1="{y_axis}" x2="{X1 + 22}" y2="{y_axis}" stroke="{TEXT}" stroke-width="2" '
        'marker-end="url(#head)"/>'
        f'<circle cx="{X_BIRTH}" cy="{y_axis}" r="5" fill="{TEXT}"/>'
    )
    for dx in (-6, 4):
        out.append(
            f'<line x1="{X_BREAK + dx - 3}" y1="{y_axis + 8}" x2="{X_BREAK + dx + 3}" y2="{y_axis - 8}" '
            f'stroke="{TEXT}" stroke-width="1.5"/>'
        )
    for d in range(DAYS + 1):
        x = X0 + d * (X1 - X0) / DAYS
        out.append(
            f'<line x1="{x:.1f}" y1="{y_axis - 5}" x2="{x:.1f}" y2="{y_axis + 5}" stroke="{TEXT}"/>'
        )
        if d < DAYS:
            day = DAY0.replace(day=DAY0.day + d)
            xm = x + (X1 - X0) / DAYS / 2
            out.append(
                f'<text x="{xm:.1f}" y="{y_axis + 20}" text-anchor="middle" font-size="11" fill="{MUTED}">'
                f"{day.day} {day:%b}</text>"
            )
    out.append(
        f'<text x="{X_BIRTH}" y="{y_axis + 20}" text-anchor="middle" font-size="10" fill="{MUTED}">{BIRTH_TICK}'
        f'</text><text x="{X_STATIC}" y="{y_axis + 20}" text-anchor="end" font-size="10" fill="{MUTED}">no time'
        "</text>"
    )
    for x, tables in groups:
        for k, table in enumerate(tables):
            out.append(badge(x, y_axis - R - 6 - k * (2 * R + 2), table))
        if x >= X_BIRTH:
            out.append(
                f'<line x1="{x:.1f}" y1="{y_axis - 6:.1f}" x2="{x:.1f}" y2="{y_axis}" stroke="{TEXT}"/>'
            )
    out.append(
        f'<text x="{X_LABEL}" y="{height - 16}" font-size="11" fill="{MUTED}">A //start and //end pair is two '
        "events. Dashed circle: the note’s note_datetime; the event is placed at its last edit instead.</text>"
    )
    out.insert(
        1,
        '<defs><marker id="arrow" viewBox="0 0 8 8" refX="7" refY="4" markerWidth="7" markerHeight="7" '
        'orient="auto"><path d="M0,0 L8,4 L0,8 z" fill="#4f46e5"/></marker>'
        '<marker id="head" viewBox="0 0 10 10" refX="9" refY="5" markerWidth="9" markerHeight="9" '
        f'orient="auto"><path d="M0,0 L10,5 L0,10 z" fill="{TEXT}"/></marker></defs>',
    )
    out.append("</svg>")
    return "\n".join(out) + "\n"


if __name__ == "__main__":
    Path(__file__).with_name("assets").joinpath("omop_timeline.svg").write_text(
        draw(), encoding="utf-8"
    )
