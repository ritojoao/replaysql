"""Read the MySQL slow query log (8.0 and 8.4 file format) into replayable events."""

from __future__ import annotations

import datetime as dt
import re
from collections import Counter
from collections.abc import Iterable, Iterator
from dataclasses import dataclass
from pathlib import Path

from .capture import Capture, Event, shape

_TIME = re.compile(r"# Time: (\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{6})(Z|[+-]\d\d:\d\d)\n")
_USER = re.compile(r"# User@Host: .*?\[(.*?)\] @ (.*?) \[(.*?)\]  Id: +(\d+)\n")
_COST = re.compile(r"# Query_time: (\d+)\.(\d{6}) +Lock_time: [\d.]+ +Rows_sent: (\d+) .*\n")
_ERRNO = re.compile(r" Errno: (\d+) ")
_BANNER = re.compile(r".*, Version: .* started with:\n")
_USE = re.compile(r"use (.*);\n")
_STAMP = re.compile(r"SET (?:\w+=\d+,)*timestamp=\d+;\n")
_ADMIN = re.compile(r"# administrator command: ([^\n]*);\n")
_LOSSY = re.compile(r"prepare\s+\S+\s+from\s+\.\.\.$|(deallocate|drop)\s+prepare\b", re.I)
# Part of every connection, or already covered by the statement that follows.
_SILENT = {"Quit", "Ping", "Prepare", "Close stmt", "Reset stmt", "Init DB"}
_RESET = {"Reset Connection", "Change user"}
_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)
_PARTIAL_US = 1000


@dataclass
class _Entry:
    end_us: int
    duration_us: int
    user: str
    client: str
    thread: str
    rows: int
    errno: int | None
    schema: str
    body: str


def is_slow_log(path: Path) -> bool:
    with path.open(encoding="utf-8", errors="surrogateescape", newline="\n") as handle:
        for line in handle:
            if line.strip():
                return line.startswith("# ") or _BANNER.fullmatch(line) is not None
    return False


def load_slow_log(paths: Iterable[Path], username: str | None = None) -> Capture:
    capture = Capture(needs_source=True)
    notes = capture.notes
    files = [list(_entries(path, notes)) for path in paths]
    # Rotated files share connections, so they have to be read in the order they were written.
    files.sort(key=lambda entries: entries[0].end_us if entries else 0)
    ended: Counter[str] = Counter()
    busy_until: dict[str, int] = {}
    for entry in (entry for entries in files for entry in entries):
        thread = f"{entry.user}@{entry.client}#{entry.thread}"
        session = f"{thread}.{ended[thread]}"
        # The log holds the end of each statement. Its own Start field follows SET TIMESTAMP.
        start = max(entry.end_us - entry.duration_us, busy_until.get(session, 0))
        busy_until[session] = max(start, entry.end_us)
        admin = _ADMIN.fullmatch(entry.body)
        if admin and admin[1] == "Quit":
            ended[thread] += 1
        if username is not None and entry.user != username:
            notes["other user"] += 1
            continue
        sql = entry.body[:-2]
        if admin:
            if admin[1] not in _RESET:
                if admin[1] not in _SILENT:
                    notes[f"ignored command {admin[1]}"] += 1
                continue
            # A reset ends the open transaction. Without this its locks would stay.
            notes["connection reset, replayed as ROLLBACK only"] += 1
            sql = "ROLLBACK"
        elif _LOSSY.match(sql):
            notes["skipped: text PREPARE, its EXECUTE is replayed as a full statement"] += 1
            continue
        if entry.errno is None:
            notes["original error unknown, log_slow_extra was off"] += 1
        capture.events.append(
            Event(
                id=len(capture.events),
                session=session,
                start_us=start,
                duration_us=entry.duration_us,
                schema=entry.schema,
                digest=shape(sql),
                sql=sql,
                prepared=False,  # the server logs prepared statements with their values in place
                params=(),
                errno=entry.errno or 0,
                rows=None if admin else entry.rows,
            )
        )
    if capture.events and min(e.duration_us for e in capture.events) >= _PARTIAL_US:
        notes["log looks partial: no statement under 1 ms, check long_query_time"] = 1
    capture.events.sort(key=lambda event: event.start_us)
    return capture


def _entries(path: Path, notes: Counter[str]) -> Iterator[_Entry]:
    """Split one file. The schema is written only when it changes, for the file as a whole."""
    header: tuple[re.Match[str], re.Match[str], re.Match[str]] | None = None
    lines: list[str] = []
    schema = ""

    def finish() -> _Entry | None:
        nonlocal schema
        if header is None:
            return None
        body = lines
        used = _USE.fullmatch(body[0]) if body else None
        if used and len(body) > 1 and _STAMP.fullmatch(body[1]):
            schema = used[1]
            body = body[1:]
        if not body or not _STAMP.fullmatch(body[0]):
            notes["unreadable entry"] += 1
            return None
        text = "".join(body[1:])
        if not text.endswith(";\n"):
            # Never run a cut statement: it may have lost its WHERE.
            notes["unfinished statement"] += 1
            return None
        return _entry(header, schema, text)

    with path.open(encoding="utf-8", errors="surrogateescape", newline="\n") as handle:
        for line in handle:
            lines.append(line)
            if line.startswith("# Query_time: ") and (cost := _COST.fullmatch(line)):
                time = _TIME.fullmatch(lines[-3]) if len(lines) > 2 else None
                user = _USER.fullmatch(lines[-2]) if len(lines) > 2 else None
                if time and user:
                    del lines[-3:]
                    if header and not (lines and lines[-1].endswith(";\n")):
                        lines += [time[0], user[0], line]  # text inside a statement
                        continue
                    if entry := finish():
                        yield entry
                    header = (time, user, cost)
                else:  # another format: what follows is not part of the statement before it
                    notes["unreadable entry"] += 1
                    header = None
                lines = []
            elif line.startswith("Time  ") and len(lines) > 2 and _BANNER.fullmatch(lines[-3]):
                del lines[-3:]
                if entry := finish():
                    yield entry
                header, lines, schema = None, [], ""
            elif header is None and len(lines) > 3:
                del lines[0]
    if entry := finish():
        yield entry


def _entry(
    header: tuple[re.Match[str], re.Match[str], re.Match[str]], schema: str, body: str
) -> _Entry:
    time, user, cost = header
    zone = "+00:00" if time[2] == "Z" else time[2]
    end = dt.datetime.fromisoformat(time[1] + zone)
    errno = _ERRNO.search(cost[0])
    return _Entry(
        end_us=(end - _EPOCH) // dt.timedelta(microseconds=1),
        duration_us=int(cost[1]) * 1_000_000 + int(cost[2]),
        user=user[1],
        client=user[2] or user[3],
        thread=user[4],
        rows=int(cost[3]),
        errno=int(errno[1]) if errno else None,
        schema=schema,
        body=body,
    )
