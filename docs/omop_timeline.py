"""Draw the README's timeline picture, ``docs/assets/omop_timeline.svg``.

The picture shows one made-up subject in three parts:

1. **One lane per OMOP table** (``TABLES``), with that table's MEDS events of the subject (``EVENTS``) as circles
   at their times. A ``//start`` and ``//end`` pair is two circles.
2. **Under each table name, the OMOP columns each MEDS field is read from**, e.g.
   ``code: condition_concept_id | condition_source_concept_id`` (``a | b``: ``a``, else ``b``). These lines are
   not written by hand: ``lane_fields`` derives them from the spec, ``src/OMOP_MEDS/configs/event_configs.yaml``,
   and the pre-MEDS config of ``OMOP_VERSION``, ``src/OMOP_MEDS/configs/pre_MEDS/omop_<version>.yaml`` (see
   "How the field lines are derived" below). Re-running the script after a config change updates them.
3. **The merged stream**: all events on one time axis, as MEDS keeps them in ``data/``.

Run it from the repository root, in an environment with this package installed (``pip install -e .``; it reads
the configs through ``OMOP_MEDS``), and commit the SVG it rewrites::

    python docs/omop_timeline.py

What to edit:

- ``EVENTS``: the example subject, one MEDS event per line. Codes and times are made up but must follow the spec
  (a date-only time where the spec uses 23:59:59 or 00:00, etc.); the field lines do not depend on them.
- ``TABLES``: the lanes, top to bottom, with their badge letters and colour. A lane is named after the spec block
  it shows, except the lanes in ``LANE_EVENTS``.
- ``LANE_EVENTS``: lanes that show some events of another spec block (``person`` and ``death`` both come from
  ``person_birth_death``).
- ``COMPUTED``: pre-MEDS columns that ``omop_pre_meds`` computes in Python rather than from a config entry, with
  the OMOP columns they come from. The script stops with an error naming the column when the spec reads a
  pre-MEDS column it cannot trace to an OMOP column; add that column here.

How the field lines are derived (``lane_fields``): for every event of the lane's spec block, each field (``code``,
``time``, ``numeric_value``, ...) is a dftly expression; the ``$columns`` it reads, in order of appearance, are
pre-MEDS columns, traced to OMOP columns by ``omop_columns``:

- ``preferred_vocabulary_name`` / ``preferred_concept_name``: the table's ``reference_cols`` (the concept join;
  the mapped concept, else the source concept);
- ``<x>_concept_code``, ``<x>_concept_name``, ``<x>_code``: their ``concept_lookup_cols`` entry ``<x>_concept_id``
  (``<x>_code`` also falls back to ``<x>_source_value``);
- ``preferred_time``: the ``datetime_resolver`` columns (the primary time, or the last edit when it is later);
- ``COMPUTED`` columns as listed there, and any other column as itself (an OMOP column kept in ``output_data_cols``).

Fields are named by role: ``code``; ``start``, ``end`` or ``time`` for the time of a ``//start``, ``//end`` or
point event; ``value`` (``numeric_value``), ``text`` (``text_value``), ``unit``, and any other extension column by
its name. A field found on only the start or the end event of a table that has both is marked ``(start)`` or
``(end)``, so it is visible when, e.g., a drug's stop reason is only on its end. When the events of one lane read
different columns for the same role (e.g. ``GENDER//`` and ``RACE//`` codes), each is named after its code's
literal prefix. A column is listed once per event: a column one field already reads (``value_as_number`` as the
value) is left out of later fields that only test it. ``table_name``, ``subject_id`` and ``visit_occurrence_id``
(the visit link, on almost every event) are left out.

Standard library only for the drawing; ``omegaconf`` (a dependency of this package) for the configs.
"""

import re
from datetime import datetime
from pathlib import Path
from xml.sax.saxutils import escape

from omegaconf import OmegaConf

from OMOP_MEDS import EVENT_CFG
from OMOP_MEDS.omop_versions import load_pre_meds_tables

#: The OMOP CDM version whose pre-MEDS config the field lines are traced through.
OMOP_VERSION = "5.4"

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
#: Lanes that show events of another spec block: lane -> [(spec block, event names, or None for all)].
LANE_EVENTS = {
    "person": [("person_birth_death", ("age", "gender")), ("person", None)],
    "death": [("person_birth_death", ("death_time",))],
}
#: Pre-MEDS columns that `omop_pre_meds` computes in Python (src/OMOP_MEDS/pre_meds.py, pre_meds_utils.py), not
#: from a config entry: column -> the OMOP columns it comes from, in order of preference (`<table>.<column>` for a
#: column of another table, joined on its id).
COMPUTED = {
    "date_of_birth": ["birth_datetime", "year/month/day_of_birth"],
    "gender": ["gender_concept_id", "gender_source_concept_id"],
    "date_of_death": ["death_datetime", "death_date"],
    "care_site_name": ["care_site.care_site_name"],
    "visit_specialty": [
        "provider.specialty_concept_id",
        "provider.specialty_source_value",
    ],
}
#: Event fields left out of the field lines.
SKIPPED_FIELDS = {"table_name", "subject_id", "visit_occurrence_id"}
#: Short names of the MEDS fields; `code` and `time` are named by `role`.
FIELD_NAMES = {"numeric_value": "value", "text_value": "text"}
COLUMN_REF = re.compile(r"\$([A-Za-z_][A-Za-z0-9_]*)")

PERSON_LABEL = "MEDS_BIRTH (1958-04-12) · static, no time: GENDER//Female, RACE//<id>, ETHNICITY//<id>"
BIRTH_TICK = "12 Apr 1958"

DAY0, DAYS = datetime(2023, 3, 2), 7
WIDTH, X_LABEL, X_STATIC, X_BIRTH, X_BREAK, X0, X1 = 1040, 22, 208, 250, 275, 300, 1000
LANE, Y_LANES, R = 30, 78, 8
# Field lines under a lane's name: line height, monospace character width (both at FIELD_FONT px), first x.
FIELD_FONT, FIELD_LINE, FIELD_CHAR, X_FIELDS = 9.5, 12, 5.75, 38
SANS = "-apple-system, BlinkMacSystemFont, 'Segoe UI', Helvetica, Arial, sans-serif"
MONO = "ui-monospace, SFMono-Regular, Menlo, Consolas, monospace"
GRID, GRID_DARK, MUTED, TEXT = "#e5e7eb", "#9ca3af", "#6b7280", "#1f2937"


def omop_columns(column: str, block) -> list[str]:
    """The OMOP columns the pre-MEDS ``column`` of a table (its pre-MEDS config ``block``) comes from, in order of
    preference.

    Raises:
        ValueError: If ``column`` is not derived from a config entry, not in ``COMPUTED`` and not an OMOP column the
            pre-MEDS config keeps.
    """
    block = block or {}
    if column in ("preferred_vocabulary_name", "preferred_concept_name"):
        return list(block.get("reference_cols", []))
    if column in COMPUTED:
        return list(COMPUTED[column])
    kept = set(block.get("output_data_cols", [])) | set(block.get("reference_cols", []))
    for concept_col, field in (block.get("concept_lookup_cols") or {}).items():
        stem = concept_col.removesuffix("_concept_id")
        if field in ("concept_code", "concept_name") and column == f"{stem}_{field}":
            return [concept_col]
        if field == "code" and column == f"{stem}_code":
            fallback = f"{stem}_source_value"
            return [concept_col] + ([fallback] if fallback in kept else [])
    if column in kept:
        return [column]
    raise ValueError(
        f"Cannot tell which OMOP column the pre-MEDS column {column!r} comes from (OMOP {OMOP_VERSION}). If "
        "omop_pre_meds computes it in Python, add it to COMPUTED in docs/omop_timeline.py."
    )


def lane_events(lane: str, spec) -> list[tuple[str, str, dict]]:
    """The events a lane shows: (spec block, event name, event) for every event of the lane's spec block, or of
    the blocks ``LANE_EVENTS`` names for it."""
    events = []
    for block, names in LANE_EVENTS.get(lane, [(lane, None)]):
        for name, event in spec[block].items():
            if names is None or name in names:
                events.append((block, name, event))
    return events


def event_kind(code: str) -> str:
    """``start``, ``end`` or ``point``: which kind of event a code template makes."""
    code = code.rstrip('"')
    return (
        "start"
        if code.endswith("//start")
        else "end"
        if code.endswith("//end")
        else "point"
    )


def code_prefix(code: str) -> str | None:
    """The literal start of a code template (``GENDER`` of ``f"GENDER//{$gender}"``, ``MEDS_BIRTH``), if any."""
    match = re.match(r'(?:f")?([A-Z][A-Z_]*)(?://|"|$)', code)
    return match.group(1) if match else None


def lane_fields(lane: str, spec, pre_meds) -> list[tuple[str, list[str]]]:
    """The fields of a lane's events and the OMOP columns each is read from: [(field name, columns)], in the order
    of the spec. See the module docstring for the rules."""
    entries = []  # [role, columns, event kind, code prefix]
    for block, _, event in lane_events(lane, spec):
        table_cfg = pre_meds.get(block)
        code = str(event.get("code", ""))
        kind, prefix = event_kind(code), code_prefix(code)
        used: set[str] = set()
        for field, expr in event.items():
            if field in SKIPPED_FIELDS or expr is None:
                continue
            if field == "time":
                role = (prefix if "{" not in code else None) or (
                    "time" if kind == "point" else kind
                )
            else:
                role = FIELD_NAMES.get(field, field)
            columns: list[str] = []
            later: list[str] = []
            for column in COLUMN_REF.findall(str(expr)):
                if column in used:
                    continue
                used.add(column)
                if column == "preferred_time":
                    # A note is timed at its note_datetime (else date), or at its last edit when that is later.
                    resolver = table_cfg["datetime_resolver"]
                    columns += [
                        resolver["primary_datetime_col"],
                        resolver["primary_date_col"],
                    ]
                    later = [
                        c
                        for c in (
                            resolver.get("override_datetime_col"),
                            resolver.get("override_date_col"),
                        )
                        if c
                    ]
                    continue
                columns += [
                    c for c in omop_columns(column, table_cfg) if c not in columns
                ]
            if columns:
                entries.append([role, columns, kind, prefix])
            if later:
                entries.append(["last edit, if later", later, kind, prefix])

    # One role read from different columns by different events: the columns most of them read (a code that the
    # start and end events share) keep the role's name, the others are named after their code's prefix.
    for role in {e[0] for e in entries}:
        same = [e for e in entries if e[0] == role]
        counts: dict[tuple[str, ...], int] = {}
        for e in same:
            counts[tuple(e[1])] = counts.get(tuple(e[1]), 0) + 1
        if len(counts) > 1:
            top = max(counts.values())
            main = [c for c, n in counts.items() if n == top]
            for e in same:
                if len(main) > 1 or tuple(e[1]) != main[0]:
                    e[0] = e[3] or role
    # Merge equal fields; mark one found on only the start or only the end of a lane that has both.
    kinds_in_lane = {e[2] for e in entries}
    merged: dict[tuple[str, tuple[str, ...]], set[str]] = {}
    for role, columns, kind, _ in entries:
        merged.setdefault((role, tuple(columns)), set()).add(kind)
    fields: dict[tuple[str, ...], list[str]] = {}
    for (role, columns), kinds in merged.items():
        if (
            {"start", "end"} <= kinds_in_lane
            and role not in ("code", "start", "end")
            and len(kinds) == 1
        ):
            if kinds <= {"start", "end"}:
                role = f"{role} ({next(iter(kinds))})"
        fields.setdefault(columns, []).append(role)
    out = []
    for columns, roles in fields.items():
        if "time" in roles and ({"start", "end"} & set(roles)):
            roles.remove("time")
        out.append((", ".join(roles), list(columns)))
    return out


def x_of(time: str) -> float:
    """Horizontal position of an event time; static events and birth sit left of the axis break."""
    if time in ("static", "birth"):
        return X_STATIC if time == "static" else X_BIRTH
    days = (datetime.fromisoformat(time) - DAY0).total_seconds() / 86400
    return X0 + days * (X1 - X0) / DAYS


def badge(x: float, y: float, table: str, ghost: bool = False) -> str:
    """A circle with the table's letters; hollow for eras, dashed for a time an event was moved from."""
    letters, colour, hollow = TABLES[table]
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


def wrap_fields(fields: list[tuple[str, list[str]]]) -> list[list[tuple[str, str]]]:
    """Lay a lane's fields out in lines that fit the picture's width: [[(field name, its columns joined)]]."""
    max_chars = int((WIDTH - 12 - X_FIELDS) / FIELD_CHAR)
    lines: list[list[tuple[str, str]]] = [[]]
    used = 0
    for name, columns in fields:
        segment = (name, " | ".join(columns))
        n = len(name) + 2 + len(segment[1]) + (3 if lines[-1] else 0)
        if lines[-1] and used + n > max_chars:
            lines.append([])
            used, n = 0, n - 3
        lines[-1].append(segment)
        used += n
    return lines if lines[0] else []


def field_line(y: float, segments: list[tuple[str, str]], colour: str) -> str:
    """One line of fields: each field's name in the lane's colour, then the OMOP columns it is read from."""
    parts = []
    for i, (name, columns) in enumerate(segments):
        sep = f'<tspan fill="{GRID_DARK}"> · </tspan>' if i else ""
        parts.append(
            f'{sep}<tspan fill="{colour}" font-weight="600">{escape(name)}:</tspan>'
            f'<tspan fill="{MUTED}"> {escape(columns)}</tspan>'
        )
    return (
        f'<text x="{X_FIELDS}" y="{y:.1f}" font-size="{FIELD_FONT}" font-family="{MONO}" xml:space="preserve">'
        f"{''.join(parts)}</text>"
    )


def lane_layout() -> list[tuple[str, float, float, list[list[tuple[str, str]]]]]:
    """Every lane, top to bottom: (table, y of its events, its height, its field lines), from the configs."""
    spec = OmegaConf.to_container(OmegaConf.load(EVENT_CFG))
    pre_meds = OmegaConf.to_container(load_pre_meds_tables(OMOP_VERSION))
    lanes, y_top = [], Y_LANES
    for table in TABLES:
        lines = wrap_fields(lane_fields(table, spec, pre_meds))
        height = LANE + FIELD_LINE * len(lines)
        lanes.append((table, y_top + LANE / 2, height, lines))
        y_top += height
    return lanes


def draw() -> str:
    """The whole SVG: header, one lane per table, then the merged stream on one axis."""
    lanes = lane_layout()
    y_lanes_end = lanes[-1][1] - LANE / 2 + lanes[-1][2]
    events = [(x_of(t), table) for table, t, *_ in EVENTS]
    order = {"static": 0, "birth": 1}
    timed = sorted(events, key=lambda e: (order.get(e[1], 2) if e[0] < X0 else 2, e[0]))
    groups = stacks(timed)
    tallest = max(len(tables) for _, tables in groups)
    y_title2 = y_lanes_end + 30
    y_axis = y_title2 + 22 + tallest * (2 * R + 2) + 6
    height = y_axis + 88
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
    for i, (table, y, lane_height, lines) in enumerate(lanes):
        colour = TABLES[table][1]
        if i % 2 == 0:
            out.append(
                f'<rect x="10" y="{y - LANE / 2:.1f}" width="{WIDTH - 20}" height="{lane_height}" fill="#f8fafc"/>'
            )
        for k, segments in enumerate(lines):
            out.append(field_line(y + LANE / 2 + 2 + k * FIELD_LINE, segments, colour))
        out.append(badge(X_LABEL + R, y, table))
        out.append(
            f'<text x="{X_LABEL + 2 * R + 7}" y="{y:.1f}" dy="0.35em" font-size="12" font-family="{MONO}" '
            f'fill="{colour}" font-weight="600">{table}</text>'
        )
    lane_y = {table: y for table, y, _, _ in lanes}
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
    # The axis break: birth is decades before the week shown. Drawn through each lane's events, not its fields.
    for _, y, _, _ in lanes:
        out.append(zigzag(X_BREAK - 3, y - LANE / 2 + 2, y + LANE / 2 - 4))
        out.append(zigzag(X_BREAK + 3, y - LANE / 2 + 2, y + LANE / 2 - 4))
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
        f'<text x="{X_LABEL}" y="{height - 34}" font-size="11" fill="{MUTED}">A //start and //end pair is two '
        "events. Dashed circle: the note’s note_datetime; the event is placed at its last edit instead.</text>"
    )
    out.append(
        f'<text x="{X_LABEL}" y="{height - 16}" font-size="11" fill="{MUTED}">Under each table: the OMOP columns '
        "each MEDS field is read from (a | b: a, else b; care_site.…: joined from that table), from "
        f"event_configs.yaml and the OMOP {OMOP_VERSION} pre-MEDS config.</text>"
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
