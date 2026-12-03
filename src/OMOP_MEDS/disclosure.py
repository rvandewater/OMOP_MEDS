"""What the pre-check's and the post-check's reports show of their counts: everything, or what can be shared.

Both reports hold aggregates only. The default applies small-cell suppression to individual metrics. Comparing
totals across metrics or reports can still reveal small counts. An exact report (`--exact`) shows every count.
"""

from __future__ import annotations

import re
from collections.abc import Mapping, Sequence
from typing import Any

#: Text a code, record type or status can carry from the export: `<column>_source_value//<text>`, and the codes
#: `source_value_fallback` builds, `OMOP_<table>_SOURCE//<text>[//start|//end]`.
#: The smallest count a shareable report shows: smaller ones are suppressed (the common small-cell rule).
MIN_CELL = 11

SOURCE_TEXT = re.compile(r"(_source_value|_SOURCE)//.*$", re.DOTALL)


class Disclosure:
    """Small-cell suppression and masking of free text, or none of it (`exact`).

    Shareable: a count from 1 to `min_cell - 1` shows as `"<min_cell"`; a count whose complement would reveal one
    shows as a bound; a share of fewer than `min_cell` rows (or of all but fewer, or of a whole of fewer) shows as
    such; the text of source values (`<column>_source_value//<text>`, `OMOP_<table>_SOURCE//<text>`) shows as
    `<text>`; and only codes in `described` (built from a concept) that hold no source value are listed by name.

    Examples:
        >>> d = Disclosure()
        >>> d.count(5), d.count(12), d.share(5, 1000), d.share(995, 1000), d.share(500, 1000), d.share(1, 4)
        ('<11', 12, '<11 rows', 'all but <11 rows', 0.5, '<11 rows')
        >>> d.label("record_type_source_value//Dr. X's billing")
        'record_type_source_value//<text>'
        >>> d.label("VISIT_DETAIL//OMOP_visit_detail_SOURCE//Dr. X's ward//start")
        'VISIT_DETAIL//OMOP_visit_detail_SOURCE//<text>'
        >>> Disclosure(described={"OMOP_note_SOURCE//x", "LOINC//1"}).listable("OMOP_note_SOURCE//x")
        False
        >>> e = Disclosure(exact=True)
        >>> e.count(5), e.share(5, 1000), e.label("x_source_value//y"), e.counts({"nulls": 39}, 40)
        (5, 0.005, 'x_source_value//y', {'nulls': 39})
    """

    def __init__(
        self,
        exact: bool = False,
        min_cell: int = MIN_CELL,
        described: set[str] | None = None,
    ) -> None:
        self.exact = exact
        self.min_cell = 0 if exact else min_cell
        self.described = described or set()

    def _small(self, n: float) -> bool:
        return 0 < n < self.min_cell

    def count(self, n: float) -> int | str:
        n = int(n)
        return f"<{self.min_cell}" if self._small(n) else n

    def counts(self, counts: Mapping[str, int], rows: int) -> dict[str, int | str]:
        """Disjoint counts of `rows`, none of which reveals a small count: a small one as `"<min_cell"`; one whose
        complement `rows - n` is small as `">{rows - min_cell}"`; and, if the rest (`rows` minus all the counts) is
        small and every count is shown, the largest as a bound too. A bound is computed from shown numbers only.

        Examples:
            >>> d = Disclosure()
            >>> d.counts({"nulls": 39_999_997}, 40_000_000)
            {'nulls': '>39999989'}
            >>> d.counts({"nulls": 20, "zeros": 17}, 40)  # the rest, 3, is neither null nor 0
            {'nulls': '>12', 'zeros': 17}
        """
        m = self.min_cell
        shown: dict[str, int | str] = {k: self.count(n) for k, n in counts.items()}
        for k, n in counts.items():
            if shown[k] == n and self._small(rows - n):
                shown[k] = f">{rows - m}"
        rest = rows - sum(counts.values())
        top = max(counts, key=counts.__getitem__) if counts else None
        if (
            top is not None
            and self._small(rest)
            and shown == dict(counts)
            and counts[top]
        ):
            shown[top] = f">{counts[top] + rest - m}"
        return shown

    def counted(self, counts: Mapping[str, int], rows: int) -> dict[str, Any]:
        """`counts` (as `counts` shows them) and their shares of `rows` (`<key>_share`); a suppressed count has
        no share (None), which would reveal it."""
        shown = self.counts(counts, rows)
        out: dict[str, Any] = {}
        for k, n in counts.items():
            out[k] = shown[k]
            out[f"{k}_share"] = self.share(n, rows) if shown[k] == n else None
        return out

    def share(self, a: float, b: float) -> float | str | None:
        """`a / b`, or how it is suppressed; None without a whole."""
        if not b:
            return None
        m = self.min_cell
        if b < m or self._small(a):
            return f"<{m} rows"
        if self._small(b - a):
            return f"all but <{m} rows"
        return round(a / b, 4)

    def label(self, text: str | None) -> str | None:
        """`text`, with the text of a source value replaced by `<text>` unless exact."""
        return (
            text if self.exact or text is None else SOURCE_TEXT.sub(r"\1//<text>", text)
        )

    def listable(self, code: str) -> bool:
        """Whether a code may be named: exact, or built from a concept (`described`) and holding no source value
        (`codes.parquet` describes those too)."""
        return self.exact or (code in self.described and not SOURCE_TEXT.search(code))

    def describe(self, also: Sequence[str] = ()) -> str:
        """One line on what the report shows; `also` adds what a report hides beyond the counts."""
        if self.exact:
            return (
                "exact: exact counts and all names and text. Keep it where the data is; do not share it or paste it "
                "into outside services. Without --exact, small-cell suppression applies."
            )
        m = self.min_cell
        hidden = [
            f"counts 1-{m - 1} shown as '<{m}'",
            f"shares of fewer than {m} rows hidden",
            *also,
        ]
        return (
            f"shareable: {', '.join(hidden)}. Related totals can reveal suppressed counts. "
            "Check your data use agreement before sharing."
        )
