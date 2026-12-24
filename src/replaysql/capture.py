"""Read ProxySQL JSON event logs (mysql-eventslog_format=2) into replayable events."""

from __future__ import annotations

import contextlib
import datetime as dt
import gzip
import hashlib
import json
import re
import stat
import struct
import zlib
from collections import Counter
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from decimal import Decimal
from functools import lru_cache
from pathlib import Path
from typing import IO, Any

Param = int | float | str | bytes | Decimal | dt.date | None

_INTEGER = {"TINY": 8, "SHORT": 16, "YEAR": 16, "INT24": 32, "LONG": 32, "LONGLONG": 64}
_FLOAT = {"FLOAT", "DOUBLE"}
_DECIMAL = {"DECIMAL", "NEWDECIMAL"}
_TEXT = {"VARCHAR", "JSON", "ENUM", "SET"}  # logged as they are, not in hex
_BYTES = {"STRING", "VAR_STRING", "BLOB", "TINY_BLOB", "MEDIUM_BLOB", "LONG_BLOB"}
_TIME = {"DATE", "DATETIME", "TIMESTAMP", "TIME"}


class UnsupportedParameter(ValueError):
    """A captured parameter cannot be rebuilt faithfully."""


@dataclass(frozen=True)
class Event:
    id: int
    session: str
    start_us: int
    duration_us: int
    schema: str
    digest: str
    sql: str
    prepared: bool
    params: tuple[Param, ...]
    errno: int
    rows: int | None  # rows sent to the client, when the log has it


@dataclass
class Capture:
    events: list[Event] = field(default_factory=list)
    servers: set[str] = field(default_factory=set)
    notes: Counter[str] = field(default_factory=Counter)
    needs_source: bool = False  # the log does not say which server it came from
    window: list[str | None] = field(default_factory=lambda: [None, None])  # --from and --to

    def identity(self) -> str:
        """Two results can only be compared when they come from the same events."""
        text = "\n".join(f"{e.id} {e.start_us} {e.digest} {e.params}" for e in self.events)
        return hashlib.sha256(text.encode()).hexdigest()[:16]

    def sessions(self) -> dict[str, list[Event]]:
        grouped: dict[str, list[Event]] = {}
        for event in self.events:
            grouped.setdefault(event.session, []).append(event)
        return grouped


def decode_param(kind: str, value: str | None, unsigned: bool = False) -> Param:
    """Rebuild one bound value. The type decides the decoding, never the look of the value.

    ProxySQL logs unsigned integers as signed: 200 bound as an unsigned TINY is logged as -56.
    The log does not say which one it was, so the caller has to choose with `unsigned`.
    """
    if kind == "NULL" or value is None:
        return None
    if kind in _INTEGER:
        number = int(value)
        return number + (1 << _INTEGER[kind]) if unsigned and number < 0 else number
    if kind in _FLOAT:
        return float(value)
    if kind in _DECIMAL:
        return Decimal(value)
    if kind in _TEXT:
        return value.encode("utf-8", "surrogateescape")
    if kind in _BYTES:
        return _unhex(value)
    if kind in _TIME:
        return _decode_time(kind, _unhex(value))
    raise UnsupportedParameter(kind)


def _unhex(value: str) -> bytes:
    if not value.startswith("0x"):
        raise UnsupportedParameter("string without hex encoding")
    return bytes.fromhex(value[2:])


def _decode_time(kind: str, raw: bytes) -> Param:
    # ProxySQL logs the client library's MYSQL_TIME struct as it sits in memory.
    if len(raw) < 33:
        raise UnsupportedParameter(f"{kind} with {len(raw)} bytes")
    year, month, day, hour, minute, second, micro, negative = struct.unpack_from("<6IQ?", raw)
    if kind == "TIME":
        # Sent as text because driver time types lose the sign or the day part.
        sign = "-" if negative else ""
        return f"{sign}{day * 24 + hour:02d}:{minute:02d}:{second:02d}.{micro:06d}"
    try:
        if kind == "DATE":
            return dt.date(year, month, day)
        return dt.datetime(year, month, day, hour, minute, second, micro)
    except ValueError:  # zero dates
        text = f"{year:04d}-{month:02d}-{day:02d}"
        if kind != "DATE":
            text += f" {hour:02d}:{minute:02d}:{second:02d}.{micro:06d}"
        return text


def _is_lossy(kind: str, value: str | None) -> bool:
    """ProxySQL prints floating point with six decimals, so small digits may be gone."""
    if kind not in _FLOAT or value is None:
        return False
    fraction = value.partition(".")[2]
    return len(fraction) == 6 and (float(value) == 0 or not fraction.endswith("0"))


def load(paths: Iterable[Path], username: str | None = None, unsigned: bool = False) -> Capture:
    capture = Capture()
    for raw in _lines(paths):
        try:
            entry = json.loads(raw)
        except json.JSONDecodeError:
            capture.notes["unreadable line"] += 1
            continue
        if not isinstance(entry, dict):
            capture.notes["unreadable line"] += 1
            continue
        kind = entry.get("event")
        if kind not in ("COM_QUERY", "COM_STMT_EXECUTE"):
            if kind != "COM_STMT_PREPARE":
                capture.notes[f"ignored event {kind}"] += 1
            continue
        # Before the user filter: a server is a source no matter which user was captured on it.
        if isinstance(entry.get("server"), str) and entry["server"]:
            capture.servers.add(entry["server"])
        if username is not None and entry.get("username") != username:
            capture.notes["other user"] += 1
            continue
        try:
            event = _event(entry, capture.notes, len(capture.events), unsigned)
        except (
            AttributeError,
            KeyError,
            TypeError,
            ValueError,
            OverflowError,
        ):  # missing or wrong field
            capture.notes["unreadable entry"] += 1
            continue
        if event is not None:
            capture.events.append(event)
    capture.events.sort(key=lambda event: event.start_us)
    return capture


def _event(entry: dict[str, Any], notes: Counter[str], number: int, unsigned: bool) -> Event | None:
    if not isinstance(entry["query"], str):
        raise TypeError("query is not text")
    prepared = entry["event"] == "COM_STMT_EXECUTE"
    params: list[Param] = []
    if prepared:
        captured = entry.get("parameters")
        if captured is None and "?" in entry["query"]:
            notes["execute without parameters"] += 1
            return None
        for item in captured or []:
            try:
                params.append(decode_param(item["type"], item["value"], unsigned))
            except (ValueError, TypeError, ArithmeticError):
                notes[f"unsupported parameter {item['type']}"] += 1
                return None
            if item["type"] in _INTEGER and str(item["value"]).startswith("-"):
                notes[
                    "negative integer read as unsigned (--unsigned-ints)"
                    if unsigned
                    else "negative integer, maybe a wrapped unsigned value"
                ] += 1
            if _is_lossy(item["type"], item["value"]):
                notes["possibly rounded floating point parameter"] += 1
    texts = [entry["query"]] + [
        item["value"] or "" for item in (entry.get("parameters") or []) if item["type"] in _TEXT
    ]
    if any("\ufffd" in text for text in texts):
        # ProxySQL writes this character in place of bytes that are not UTF-8.
        notes["replacement character U+FFFD, original bytes may be lost"] += 1
    start = int(entry["starttime_timestamp_us"])
    digest = entry.get("digest") or ""
    if not digest.strip("0x"):  # ProxySQL logs zero when it computed no digest
        digest = shape(entry["query"])
    end = int(entry.get("endtime_timestamp_us", start))
    return Event(
        id=number,
        session=f"{entry.get('client', '')}#{entry['thread_id']}",
        start_us=start,
        duration_us=int(entry.get("duration_us", end - start)),
        schema=entry.get("schemaname") or "",
        digest=digest,
        sql=entry["query"],
        prepared=prepared,
        params=tuple(params),
        errno=int(entry.get("errno") or 0),
        rows=entry.get("rows_sent"),
    )


@contextlib.contextmanager
def open_log(path: Path) -> Iterator[IO[str]]:
    """Open a log as text, plain or gzip."""
    if not stat.S_ISREG(path.stat().st_mode):
        # The format is detected first, and a pipe cannot be read twice.
        raise ValueError(f"{path} is not a regular file")
    with path.open("rb") as raw:
        packed = raw.read(2) == b"\x1f\x8b"
    opener: Any = gzip.open if packed else open
    # surrogateescape keeps bytes that are not UTF-8, so they can be sent back unchanged.
    with opener(path, "rt", encoding="utf-8", errors="surrogateescape", newline="\n") as handle:
        try:
            yield handle
        except (EOFError, zlib.error, gzip.BadGzipFile) as error:
            raise ValueError(f"{path} is a damaged gzip file: {error}") from error


def _lines(paths: Iterable[Path]) -> Iterator[str]:
    for path in paths:
        with open_log(path) as handle:
            yield from (line for line in handle if line.strip())


@lru_cache(maxsize=8)
def _tokens(backslash: bool, executable: bool, closing: bool) -> re.Pattern[str]:
    """One left-to-right scan, so a quote in a comment or a name never opens a string."""
    inside = r"[^{0}\\]*(?:(?:\\.|{0}{0})[^{0}\\]*)*" if backslash else r"[^{0}]*(?:{0}{0}[^{0}]*)*"
    single, double = inside.format("'"), inside.format('"')
    run = r"(?P<run>/\*!\d*)" if executable else r"(?P<run>/\*!.*?\*/)"
    return re.compile(
        r"(?P<comment>/\*(?![!+]).*?\*/|--(?=[\x00-\x20\x7f]|\Z)[^\n]*|\#[^\n]*)"
        r"|(?P<hint>/\*\+.*?\*/)"
        rf"|{run}" + (r"|(?P<end>\*/)" if closing else "") + r"|(?P<name>`[^`]*(?:``[^`]*)*`)"
        rf"|(?P<double>\"{double}\")"
        rf"|(?P<value>'{single}'|\b0x[0-9a-f]+\b|\b0b[01]+\b"
        r"|\b\d+(?:\.\d+)?(?:e[+-]?\d+)?\b)"
        r"|(?P<open>/\*(?!!).*|['\"`].*)",
        re.I | re.S,
    )


def _mask(
    sql: str, keep: tuple[str, ...], *, backslash: bool = True, executable: bool = True
) -> tuple[str, bool]:
    """Hide everything that is not code, except the kinds in `keep`.

    The second value is False when a quote or a comment is never closed. The rest of the text is
    hidden then, because there is no way to tell values from code.
    """
    closed = True

    def replace(match: re.Match[str]) -> str:
        nonlocal closed
        kind = match.lastgroup or ""
        if kind == "open":
            closed = False
            return " ? "
        if kind in keep:
            return match[0] if kind != "hint" else f"/*+{_mask(match[0][3:-2], keep)[0]}*/"
        return "?" if kind in ("name", "double", "value") else " "

    closing = executable and "/*!" in sql
    text = _tokens(backslash, executable, closing).sub(replace, sql)
    return re.sub(r"\s+", " ", text).strip(), closed


def _mask_both(sql: str, keep: tuple[str, ...]) -> str:
    """Hide what either reading of a backslash hides, so no value shows under the wrong one."""
    found = []
    for backslash in (True, False):
        for match in _tokens(backslash, True, "/*!" in sql).finditer(sql):
            kind = match.lastgroup or ""
            if kind == "hint":
                found.append((*match.span(), f"/*+{_mask(match[0][3:-2], keep)[0]}*/"))
            elif kind not in keep:
                found.append((*match.span(), "?" if kind in ("name", "double", "value") else " "))
    merged: list[tuple[int, int, str]] = []
    for start, end, mark in sorted(found):
        if merged and start < merged[-1][1]:
            first, last, other = merged[-1]
            merged[-1] = (first, max(last, end), mark if mark == other else "?")
        else:
            merged.append((start, end, mark))
    parts = []
    done = 0
    for start, end, mark in merged:
        parts += [sql[done:start], mark]
        done = end
    return re.sub(r"\s+", " ", "".join([*parts, sql[done:]])).strip()


def _impossible(sql: str, backslash: bool) -> bool:
    """A backslash left in the code (other than \\N) is a syntax error, so this reading is wrong."""
    return re.search(r"\\(?!N\b)", _mask(sql, (), backslash=backslash)[0]) is not None


def shape(sql: str) -> str:
    """The statement without its values, safe to print in a report."""
    keep = ("name", "hint", "run", "end")
    text, closed = _mask(sql, keep)
    if "\\" in sql:  # maybe written under NO_BACKSLASH_ESCAPES
        other, other_closed = _mask(sql, keep, backslash=False)
        if other_closed and not _impossible(sql, False):
            text = _mask_both(sql, keep) if closed and not _impossible(sql, True) else other
    text = re.sub(r"\((\s*\?\s*,)+\s*\?\s*\)", "(?, ...)", text)
    text = re.sub(r"(\(\?(?:, \.\.\.)?\))(\s*,\s*\(\?(?:, \.\.\.)?\))+", r"\1, ...", text)
    return text.encode("utf-8", "replace").decode()


_NEVER = re.compile(
    r"(kill|shutdown|restart|call|load|use|change|reset|purge|clone|install|uninstall|binlog|"
    r"grant|revoke|flush|rename user|(create|alter|drop) (user|role|server|resource group)|"
    r"alter instance|(start|stop) (replica|slave|group_replication)|"
    r"create (aggregate )?function .* soname)\b",
    re.I,
)
_SET_SERVER = re.compile(
    r"\b(global|persist|persist_only|password)\b|^set (default role|resource group)\b", re.I
)
_READ = re.compile(r"\(*\s*(select|show|explain|desc|describe|with|table|values)\b", re.I)
_SESSION = re.compile(r"(set|begin|start transaction|commit|rollback|savepoint|release)\b", re.I)
_WRITE_WORD = re.compile(
    # REPLACE() and INSERT() are also string functions.
    r"\b(update|delete|(insert|replace)\b(?! ?\()|into (outfile|dumpfile))\b",
    re.I,
)
_PREPARE = re.compile(r"prepare \S+ from ", re.I)
_RANK = ("read", "session", "write", "never")


def classify(sql: str) -> str:
    """Return read, session, write or never. When in doubt the answer is the stricter one.

    The log does not say if backslash escapes were on, and an executable comment runs only on
    some versions. Both change where a string ends, so every possible reading is checked.
    """
    kinds = []
    for backslash in (True, False) if "\\" in sql else (True,):
        for executable in (True, False) if "/*!" in sql else (True,):
            named, closed = _mask(
                sql, ("name", "double"), backslash=backslash, executable=executable
            )
            if not closed and not backslash:
                continue
            bare = _mask(sql, (), backslash=backslash, executable=executable)[0]
            kinds.append(_classify(named, bare))
            if not closed or "/*!" in sql:
                kinds.append("write")
    return max(kinds, key=_RANK.index)


def _classify(named: str, bare: str) -> str:
    # The text given to PREPARE is hidden here, so it could be any statement.
    if _NEVER.match(named) or _PREPARE.match(named):
        return "never"
    if re.match(r"set\b", named, re.I) and _SET_SERVER.search(named):
        return "never"
    if _SESSION.match(named):
        # These would undo the read-only session that protects the target.
        return "write" if re.search(r"read write|read_only", named, re.I) else "session"
    if _READ.match(named):
        locks = re.sub(r"\bfor update\b", "", bare, flags=re.I)
        return "write" if _WRITE_WORD.search(locks) else "read"
    return "write"


_UNSTABLE = re.compile(
    r"\b(sysdate|rand|random_bytes|uuid|uuid_short|user|"
    r"session_user|system_user|connection_id|last_insert_id|row_count|found_rows|version|sleep|"
    r"benchmark|get_lock|is_free_lock|is_used_lock|release_lock|release_all_locks) ?\(|"
    r"\bcurrent_(user|role)\b|@",
    re.I,
)
# These follow SET TIMESTAMP. SYSDATE() does not.
_CLOCK = re.compile(
    r"\b(now|curdate|curtime|unix_timestamp) ?\(|"
    r"\b(current_(date|time|timestamp)|localtime|localtimestamp|utc_(date|time|timestamp))\b",
    re.I,
)
# What the statement before left behind, and a SET in between would clear.
_LEFTOVER = re.compile(r"\brow_count ?\(|\b(warning|error)_count\b", re.I)
# DEFAULT and zero both go back to the real clock.
_OWN_CLOCK = re.compile(
    r"(?:(?<![\w@])|@@)timestamp ?:?= ?(default\b|0+(?:\.0*)?(?= ?(?:[,;]|$)))?", re.I
)
_STRING = re.compile(r"'(?:\\.|''|[^'\\])*'")
_SYSTEM_SCHEMA = re.compile(r"\b(information_schema|performance_schema|mysql|sys)`? ?\.", re.I)


def uses_clock(sql: str) -> bool:
    """Whether the text asks for the time of the statement."""
    return _CLOCK.search(_mask(sql, ())[0]) is not None


def needs_previous(sql: str) -> bool:
    """Whether the text reads a state that any statement sent before it would clear."""
    return _LEFTOVER.search(_mask(sql, ())[0]) is not None


def sets_clock(sql: str) -> bool | None:
    """True when the client sets its own time, False when it goes back to the real one."""
    # Numbers have to stay visible, and text in a string is not an assignment.
    text = _STRING.sub("?", _mask(sql, ("value",))[0])
    if not re.match(r"set\b", text, re.I) or not (found := _OWN_CLOCK.findall(text)):
        return None
    return not found[-1]


def comparable_result(sql: str) -> bool:
    """Whether two servers holding the same data must return the same rows at the same time."""
    text = _mask(sql, ())[0]
    if not re.match(r"\(*\s*(select|with|table|values)\b", text, re.I) or _UNSTABLE.search(text):
        return False
    if re.match(r"with\b", text, re.I) and classify(sql) != "read":
        return False  # WITH ... UPDATE and WITH ... DELETE return no rows, only a count
    if _SYSTEM_SCHEMA.search(_mask(sql, ("name",))[0]):
        return False
    top, inner = _levels(text)
    # LIMIT without an order picks any rows, and an order at another level does not change that.
    return all(_ORDER.search(level) for level in (top, *inner) if _LIMIT.search(level))


_ORDER = re.compile(r"\border by\b", re.I)
_LIMIT = re.compile(r"\blimit\b", re.I)


def is_ordered(sql: str) -> bool:
    """Whether the whole result has an order, not only a window or a subquery in it."""
    return _ORDER.search(_levels(_mask(sql, ())[0])[0]) is not None


def _levels(text: str) -> tuple[str, list[str]]:
    """Split masked code into its outer level and the text directly inside each parenthesis."""
    text = text.rstrip("; ")
    while whole := re.fullmatch(r"\((.*)\)((?: ?limit [^()]*)?)", text, re.I | re.S):
        depth = 0
        for char in whole[1]:
            depth += (char == "(") - (char == ")")
            if depth < 0:
                break
        if depth:
            break
        text = f"{whole[1].strip()}{whole[2]}"
    stack: list[list[str]] = [[]]
    inner = []
    for part in re.split(r"([()])", text):
        if part == "(":
            stack.append([])
        elif part == ")" and len(stack) > 1:
            inner.append(" ".join(stack.pop()))
        else:
            stack[-1].append(part)
    inner += [" ".join(level) for level in stack[1:]]
    return " ".join(stack[0]), inner
