"""When the input was queried from its source database: the time `open_visit_known_at_end=query_time` places the
rows of a visit without an end at, and that `open_visit_stale_days` measures a visit's age against.

A row known only at its visit's end (a billing code, a discharge diagnosis) whose visit has no end yet was in the
database when its table was queried: it is known at the latest at that time. Placing it there keeps it out of every
prediction earlier in the stay, without losing it.

The query time comes, in this order, from the `omop_pre_meds` option `query_time` (an ISO 8601 datetime in the
data's local time, or `now`), from the export's manifest (`MANIFEST_FILE` in the input directory, written by
export-omop-db: `tables.<table>.queried_until` per table, the time of the last query that fetched its rows), or from
a `dataset_version` that is a date (`YYYY-MM-DD`, the end of that day). The data's timestamps are naive local times;
the manifest's carry the export machine's UTC offset, which is dropped: the local wall-clock time is taken, on the
assumption that the export machine and the database share a time zone.
"""

import json
import logging
import re
from collections.abc import Iterable, Mapping
from dataclasses import dataclass, field
from datetime import date, datetime, time
from pathlib import Path

logger = logging.getLogger(__name__)

#: The exporter's manifest in the input directory.
MANIFEST_FILE = "_manifest.json"


def local_naive(value: str, what: str) -> datetime:
    """`value` (ISO 8601) as a naive local time, as the data's timestamps are: an offset is dropped, so the
    wall-clock time as written is taken.

    Examples:
        >>> local_naive("2026-12-13T09:15:02+01:00", "q")
        datetime.datetime(2026, 12, 13, 9, 15, 2)
        >>> local_naive("2026-06-03 14:30", "q")
        datetime.datetime(2026, 6, 3, 14, 30)
        >>> local_naive("June 3", "query_time")
        Traceback (most recent call last):
            ...
        ValueError: query_time is not an ISO 8601 datetime: 'June 3'.
    """
    try:
        return datetime.fromisoformat(str(value)).replace(tzinfo=None)
    except ValueError:
        raise ValueError(f"{what} is not an ISO 8601 datetime: {value!r}.") from None


@dataclass
class QueryTimes:
    """The query time of each table (`for_table`) and its source: `option`; `manifest` (the table's own
    `queried_until`), `manifest_finished` (the export's `finished`, for a table without one), `dataset_version`
    (the end of the day it names) or `manifest_latest` (the latest `queried_until`)."""

    source: str
    default: datetime
    tables: dict[str, datetime] = field(default_factory=dict)

    def for_table(self, table: str) -> tuple[datetime, str]:
        """The time `table` was queried and its source."""
        if table in self.tables:
            return self.tables[table], "manifest"
        return self.default, self.source

    def record(self, tables: Iterable[str]) -> dict[str, dict[str, str]]:
        """What `metadata/dataset.json` records: the query time and its source of each of `tables`.

        Examples:
            >>> QueryTimes("option", datetime(2026, 6, 3, 10)).record(["observation"])
            {'observation': {'query_time': '2026-06-03T10:00:00', 'source': 'option'}}
        """
        out = {}
        for t in sorted(set(tables)):
            qt, source = self.for_table(t)
            out[t] = {"query_time": qt.isoformat(), "source": source}
        return out


def read_manifest(
    input_dirs: Iterable[Path],
) -> tuple[Path, dict[str, datetime], datetime | None] | None:
    """The `queried_until` of each table of the first `MANIFEST_FILE` in `input_dirs` (by lower-case table name)
    and its `finished`, as naive local times (`local_naive`); None without a manifest. A table without
    `queried_until` (empty, or an older manifest) is left out."""
    for d in input_dirs:
        fp = Path(d) / MANIFEST_FILE
        if not fp.is_file():
            continue
        manifest = json.loads(fp.read_text())
        tables = manifest.get("tables") or {}
        times = {
            str(name).rsplit(".", 1)[-1].lower(): local_naive(
                entry["queried_until"], f"{MANIFEST_FILE} tables.{name}.queried_until"
            )
            for name, entry in tables.items()
            if isinstance(entry, Mapping) and entry.get("queried_until")
        }
        finished = manifest.get("finished")
        return (
            fp,
            times,
            local_naive(finished, f"{MANIFEST_FILE} finished") if finished else None,
        )
    return None


def resolve_query_times(
    query_time: str | None,
    input_dirs: Iterable[Path],
    dataset_version: str | None,
) -> QueryTimes | None:
    """The query times: `query_time` (`now` is the machine's local time now), else the manifest's, else the end of
    the day `dataset_version` names; None if there is none. A table the manifest has no `queried_until` for gets
    the manifest's `finished`, else the end of the day `dataset_version` names, else the latest `queried_until`.

    Examples:
        >>> resolve_query_times("2026-06-03T10:00", [], None).for_table("observation")
        (datetime.datetime(2026, 6, 3, 10, 0), 'option')
        >>> resolve_query_times(None, [], "2026-06-03").for_table("observation")
        (datetime.datetime(2026, 6, 3, 23, 59, 59), 'dataset_version')
        >>> resolve_query_times(None, [], "unknown:0.8.0") is None
        True
    """
    if query_time is not None and str(query_time).strip():
        text = str(query_time).strip()
        if text.lower() == "now":
            return QueryTimes("option", datetime.now().replace(microsecond=0))
        return QueryTimes("option", local_naive(text, "query_time"))
    version_day = None
    version = str(dataset_version or "")
    if re.fullmatch(r"\d{4}-\d{2}-\d{2}", version):
        try:
            version_day = datetime.combine(
                date.fromisoformat(version), time(23, 59, 59)
            )
        except ValueError:
            pass
    manifest = read_manifest(input_dirs)
    if manifest is not None:
        fp, times, finished = manifest
        # A table without queried_until has no rows (or the manifest is older): every row was in by `finished`.
        if finished is not None:
            default, source = finished, "manifest_finished"
        elif version_day is not None:
            default, source = version_day, "dataset_version"
        elif times:
            default, source = max(times.values()), "manifest_latest"
        else:
            default = None
        if default is not None:
            logger.info(
                f"Query times from {fp.name}: queried_until of {len(times)} tables; other tables: {source} "
                f"({default.isoformat()})."
            )
            return QueryTimes(source, default, times)
        logger.warning(f"{fp} has no queried_until and no finished: not used.")
    if version_day is not None:
        logger.warning(
            f"Query time from dataset_version={version}: the end of that day, {version_day}, as no query_time is "
            f"given and the input has no {MANIFEST_FILE}. It is precise to the day only."
        )
        return QueryTimes("dataset_version", version_day)
    return None
