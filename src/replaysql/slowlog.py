"""Read the MySQL slow query log (8.0 and 8.4 file format) into replayable events."""

from __future__ import annotations

import datetime as dt
import json
import re
from collections import Counter
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from pathlib import Path

from .capture import Capture, Event, open_log, shape
from .window import _units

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
_SYNTAX_ERROR = "1064"
_CARRIED = "\0"  # the schema is the one at the end of the file before
_QUOTES = ("", "'", '"', "`", "/*")
_Header = tuple[re.Match[str], re.Match[str], re.Match[str]]
UNKNOWN_ERRORS = "original error unknown, log_slow_extra was off"


@dataclass
class _Entry:
    end_us: int
    duration_us: int
    user: str
    client: str
    thread: str
    rows: int
    errno: int | None
    schema: str | None  # None when it cannot be known
    body: str
    banner: bool  # a server start banner is before it


def is_slow_log(path: Path) -> bool | None:
    """Look at the content, which may begin in the middle of an entry. None for an empty file."""
    begin = ""
    with open_log(path) as handle:
        for line in handle:
            if not begin and line.strip():
                begin = line
                if _is_json(line):
                    return False
            if _COST.fullmatch(line) or _BANNER.fullmatch(line):
                return True
    if begin and not begin.startswith("{"):
        raise ValueError(f"{path} is not a slow log or a ProxySQL JSON log")
    return False if begin else None


def _is_json(line: str) -> bool:
    try:
        return isinstance(json.loads(line), dict)
    except ValueError:
        return False


def load_slow_log(paths: Iterable[Path], username: str | None = None) -> Capture:
    capture = Capture(needs_source=True)
    notes = capture.notes
    chunks = [list(_chunks(path, notes)) for path in paths]
    readings = _readings([chunk for own in chunks for chunk in own])
    files = [(_first_end(own), *_entries(own, readings, notes)) for own in chunks]
    # Rotated files share connections, so they have to be read in the order they were written.
    files.sort(key=lambda file: file[1][0].end_us if file[1] else file[0])
    # A file without a banner goes on from the file before it, and so does its schema.
    schema: str | None = _CARRIED
    banner = False  # one that no entry followed in its file
    for _, entries, last_schema, last_banner in files:
        if entries:
            entries[0].banner |= banner
            banner = False
        banner |= last_banner
        for entry in entries:
            if entry.schema == _CARRIED:
                entry.schema = schema
        if last_schema != _CARRIED:
            schema = last_schema
    ended: Counter[str] = Counter()
    busy_until: dict[str, int] = {}
    banners = 0
    banners_before: list[int] = []  # for each event
    for entry in (entry for _, entries, _, _ in files for entry in entries):
        banners += entry.banner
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
        if entry.schema is None and not admin:
            notes["skipped: schema not known"] += 1
            continue
        if entry.errno is None:
            notes[UNKNOWN_ERRORS] += 1
        if entry.schema == _CARRIED and not admin:
            notes[
                "no banner and no 'use' yet, replayed without a default database "
                "(start the capture with FLUSH SLOW LOGS)"
            ] += 1
        banners_before.append(banners)
        capture.events.append(
            Event(
                id=len(capture.events),
                session=session,
                start_us=start,
                duration_us=entry.duration_us,
                schema="" if entry.schema == _CARRIED else entry.schema or "",
                digest=shape(sql),
                sql=sql,
                prepared=False,  # the server logs prepared statements with their values in place
                params=(),
                errno=entry.errno or 0,
                rows=None if admin else entry.rows,
            )
        )
    if notes["unreadable entry"] and not any(entries for _, entries, _, _ in files):
        raise ValueError(
            f"no entry could be read ({notes['unreadable entry']} unreadable). "
            "Only the slow log file format of MySQL 8.0 and 8.4 is tested"
        )
    if spanning := _spanning(capture, banners_before):
        notes[
            "transaction spans a server start banner: after a crash, the replay can commit "
            "what the server rolled back"
        ] = spanning
    if capture.events and min(e.duration_us for e in capture.events) >= _PARTIAL_US:
        notes["log looks partial: no statement under 1 ms, check long_query_time"] = 1
    capture.events.sort(key=lambda event: event.start_us)
    return capture


def _spanning(capture: Capture, banners_before: list[int]) -> int:
    """Count the transactions with a server start banner inside.

    The server writes it after a restart, and also after FLUSH SLOW LOGS or a rotation.
    """
    if len(set(banners_before)) < 2:
        return 0
    count = 0
    for own in capture.sessions().values():
        seen: dict[int, set[int]] = {}
        transactions = set()
        for started, in_transaction, event in _units(own):
            seen.setdefault(started, set()).add(banners_before[event.id])
            if in_transaction:
                transactions.add(started)
        count += sum(len(seen[started]) > 1 for started in transactions)
    return count


@dataclass
class _Chunk:
    """The text between two places that look like the start of an entry."""

    header: _Header | None
    lines: list[str]  # without the header
    raw: str  # with it
    restart: bool = False  # starts with the lines that the server writes when it opens the log
    start: tuple[str, ...] = ("",)  # what may be open before it
    use: str | None = None
    stamped: bool = False
    ends: dict[tuple[str, bool, bool], str] = field(default_factory=dict)

    def __post_init__(self) -> None:
        if self.header is None:
            self.body = "".join(self.lines)
            return
        used = _USE.fullmatch(self.lines[0]) if self.lines else None
        if used and len(self.lines) > 1 and _STAMP.fullmatch(self.lines[1]):
            self.use = used[1]
            del self.lines[0]
        self.stamped = bool(self.lines and _STAMP.fullmatch(self.lines[0]))
        self.body = "".join(self.lines[self.stamped :])

    @property
    def lost_use(self) -> bool:
        """Whether it may hold a change of schema that could not be read."""
        unread = self.use is None and not self.restart
        return unread and any(_USE.fullmatch(line) for line in self.lines)

    @property
    def complete(self) -> bool:
        return self.body.endswith(";\n")

    @property
    def errno(self) -> str | None:
        errno = _ERRNO.search(self.header[2][0]) if self.header else None
        return errno[1] if errno else None

    @property
    def parsed(self) -> bool:
        """Whether the server is known to have found the end of every quote and comment."""
        return self.complete and self.errno not in (None, _SYNTAX_ERROR)

    def after(self, state: str, backslash: bool, executable: bool) -> str:
        """What is still open at the end, for one way to read the text."""
        text = self.raw if state else self.body
        key = (state, backslash and "\\" in text, executable and "/*!" in text)
        if key not in self.ends:
            self.ends[key] = _scan(text, *key)
        return self.ends[key]


_Reading = tuple[bool, bool]  # backslash escapes are on, versioned comments are run
_CODE = re.compile(r"['\"`]|/\*!?|\*/|\#[^\n]*|--(?=[\x00-\x20\x7f])[^\n]*")
_CLOSE = {
    ("'", True): re.compile(r"[^'\\]*(?:\\.[^'\\]*)*'", re.S),
    ('"', True): re.compile(r'[^"\\]*(?:\\.[^"\\]*)*"', re.S),
}


def _scan(text: str, state: str, backslash: bool, executable: bool) -> str:
    """Return what is open at the end of `text`: a quote, `/*`, and `!` first inside `/*!`."""
    inside, state = state[:1] == "!", state.lstrip("!")
    at = 0
    while True:
        if state:
            if pattern := _CLOSE.get((state, backslash)):
                match = pattern.match(text, at)
                end = match.end() if match else -1
            else:
                mark = "*/" if state == "/*" else state
                end = text.find(mark, at)
                end += len(mark) if end >= 0 else 0
            if end < 0:
                break
            at, state = end, ""
        match = _CODE.search(text, at)
        if match is None:
            break
        at = match.end()
        if match[0] == "/*!" and executable:
            inside = True
        elif match[0] == "*/":
            inside = False
        elif match[0][0] not in "#-":
            state = match[0][:2]
    return "!" * inside + state


def _readings(chunks: list[_Chunk]) -> list[_Reading]:
    """Return the ways to read the capture. The log does not say which one the server used.

    Without backslash escapes, a common literal such as 'it\\'s' looks open. So that way counts
    only when the capture shows a sign of NO_BACKSLASH_ESCAPES: its name, or a statement that is
    whole only without escapes, such as one that ends in 'c:\\'.
    """
    unescaped = any(
        "NO_BACKSLASH_ESCAPES" in chunk.body.upper()
        or chunk.complete
        and chunk.errno != _SYNTAX_ERROR
        and any(
            chunk.after("", True, run) and not chunk.after("", False, run) for run in (True, False)
        )
        for chunk in chunks
        if chunk.header
    )
    return [(escape, run) for escape in (True, False)[: 1 + unescaped] for run in (True, False)]


def _entries(
    chunks: list[_Chunk], readings: list[_Reading], notes: Counter[str]
) -> tuple[list[_Entry], str | None, bool]:
    """Read one file, and return the schema at its end and whether a banner ends it.

    The schema is written only when it changes, for the file as a whole.
    """
    entries: list[_Entry] = []
    schema: str | None = _CARRIED
    banner = False
    for first, last in _groups(chunks, readings):
        chunk = chunks[first]
        banner = banner or any(item.restart for item in chunks[first : last + 1])
        if chunk.restart:
            schema = ""
        if chunk.use is not None:
            schema = chunk.use
        if last > first or any(chunk.after(s, *r) for r in readings for s in chunk.start):
            hidden = chunks[first : last + 1]
            if lost := sum(item.header is not None for item in hidden):
                notes["skipped: cannot tell where the statement ends"] += lost
            changed = any(item.use is not None or item.restart for item in hidden[1:])
            if changed or any(item.lost_use for item in hidden):
                schema = None  # the change may be only text in a statement
            continue
        if chunk.header and chunk.stamped and chunk.complete:
            entries.append(_entry(chunk.header, schema, chunk.body, banner))
            banner = False
            continue
        if chunk.lost_use:
            schema = None
        if chunk.header is None:
            continue
        if not chunk.stamped:
            notes["unreadable entry"] += 1
        else:
            # Never run a cut statement: it may have lost its WHERE.
            notes["unfinished statement"] += 1
    return entries, schema, banner


def _chunks(path: Path, notes: Counter[str]) -> Iterator[_Chunk]:
    header: _Header | None = None
    lines: list[str] = []
    top = ""  # what the chunk starts with
    restart = False
    start = tuple(_QUOTES)  # the file may begin in the middle of a statement

    def finish() -> Iterator[_Chunk]:
        if lines or header or restart:
            raw = top + "".join(lines)
            yield _Chunk(header, lines, raw, restart, start if lines else ("",))

    with open_log(path) as handle:
        for line in handle:
            lines.append(line)
            if line.startswith("# Query_time: ") and (cost := _COST.fullmatch(line)):
                time = _TIME.fullmatch(lines[-3]) if len(lines) > 2 else None
                user = _USER.fullmatch(lines[-2]) if len(lines) > 2 else None
                if time and user:
                    if header and not (len(lines) > 3 and lines[-4].endswith(";\n")):
                        continue  # text inside a statement
                    del lines[-3:]
                    yield from finish()
                    header, top = (time, user, cost), time[0] + user[0] + line
                else:  # another format: what follows is not part of the statement before it
                    del lines[-1]
                    yield from finish()
                    notes["unreadable entry"] += 1
                    header, top = None, line
                lines, restart, start = [], False, ("",)
            elif line.startswith("Time  ") and len(lines) > 2 and _BANNER.fullmatch(lines[-3]):
                top = "".join(lines[-3:])
                del lines[-3:]
                yield from finish()
                header, lines, restart, start = None, [], True, ("",)
    yield from finish()


def _groups(chunks: list[_Chunk], readings: list[_Reading]) -> Iterator[tuple[int, int]]:
    """Yield the first and last chunk of each statement.

    A chunk is a whole statement when every reading closes its quotes and comments. If not, the
    next header may be text inside a literal, and running that would run a statement that no
    client ever sent. So nothing is run until all readings agree that a statement ended.

    A reading in which the statement never ends, up to the end of the file, is wrong or belongs
    to a statement that failed to parse. Only then it is left out.
    """
    cut = bool(chunks) and chunks[-1].header is not None and not chunks[-1].complete
    endless: set[tuple[int, int, str]] = set()  # keeps the search linear
    first = 0
    while first < len(chunks):
        chunk = chunks[first]
        ways = [(r, s) for r in range(len(readings)) for s in chunk.start]
        states = [chunk.after(s, *readings[r]) for r, s in ways]
        if not any(states):
            yield first, first
            first += 1
            continue
        # A cut file may have lost the end of the literal.
        trust = not (cut and chunk.header)
        closed: list[set[int]] = []
        alive = set(range(len(ways)))
        path: list[list[str]] = []
        at = first
        while True:
            path.append(states)
            closed.append({n for n in alive if not states[n]})
            if trust:
                alive -= {n for n in alive if (at, ways[n][0], states[n]) in endless}
            if alive <= closed[-1]:
                break
            at += 1
            if at == len(chunks):
                if trust:
                    ended = set().union(*closed) & alive
                    for n in alive - ended:
                        for offset, seen in enumerate(path):
                            endless.add((first + offset, ways[n][0], seen[n]))
                    alive = ended
                break
            states = [
                chunks[at].after(state, *readings[r])
                for (r, _), state in zip(ways, states, strict=True)
            ]
        if alive:
            last = next(
                (first + n for n, done in enumerate(closed) if alive <= done), len(chunks) - 1
            )
        else:
            last = len(chunks) - 1 if chunk.parsed else first
        yield first, last
        first = last + 1


def _end_us(time: re.Match[str]) -> int:
    zone = "+00:00" if time[2] == "Z" else time[2]
    return (dt.datetime.fromisoformat(time[1] + zone) - _EPOCH) // dt.timedelta(microseconds=1)


def _first_end(chunks: list[_Chunk]) -> int:
    return next((_end_us(chunk.header[0]) for chunk in chunks if chunk.header), 0)


def _entry(header: _Header, schema: str | None, body: str, banner: bool) -> _Entry:
    time, user, cost = header
    errno = _ERRNO.search(cost[0])
    return _Entry(
        end_us=_end_us(time),
        duration_us=int(cost[1]) * 1_000_000 + int(cost[2]),
        user=user[1],
        client=user[2] or user[3],
        thread=user[4],
        rows=int(cost[3]),
        errno=int(errno[1]) if errno else None,
        schema=schema,
        body=body,
        banner=banner,
    )
