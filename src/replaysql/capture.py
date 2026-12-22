"""Read ProxySQL JSON event logs (mysql-eventslog_format=2) into replayable events."""

from __future__ import annotations

import datetime as dt
import hashlib
import json
import re
import struct
from collections import Counter
from collections.abc import Iterable, Iterator
from dataclasses import dataclass, field
from decimal import Decimal
from pathlib import Path
from typing import Any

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
        kind = entry.get("event")
        if kind not in ("COM_QUERY", "COM_STMT_EXECUTE"):
            if kind != "COM_STMT_PREPARE":
                capture.notes[f"ignored event {kind}"] += 1
            continue
        if username is not None and entry.get("username") != username:
            capture.notes["other user"] += 1
            continue
        if entry.get("server"):
            capture.servers.add(entry["server"])
        event = _event(entry, capture.notes, len(capture.events), unsigned)
        if event is not None:
            capture.events.append(event)
    capture.events.sort(key=lambda event: event.start_us)
    return capture


def _event(entry: dict[str, Any], notes: Counter[str], number: int, unsigned: bool) -> Event | None:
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
            except (UnsupportedParameter, ValueError):
                notes[f"unsupported parameter {item['type']}"] += 1
                return None
            if item["type"] in _INTEGER and item["value"].startswith("-"):
                notes["negative integer, maybe a wrapped unsigned value"] += 1
            if _is_lossy(item["type"], item["value"]):
                notes["possibly rounded floating point parameter"] += 1
    start = int(entry["starttime_timestamp_us"])
    end = int(entry.get("endtime_timestamp_us", start))
    return Event(
        id=number,
        session=f"{entry.get('client', '')}#{entry['thread_id']}",
        start_us=start,
        duration_us=int(entry.get("duration_us", end - start)),
        schema=entry.get("schemaname") or "",
        digest=entry.get("digest") or shape(entry["query"]),
        sql=entry["query"],
        prepared=prepared,
        params=tuple(params),
        errno=int(entry.get("errno") or 0),
        rows=entry.get("rows_sent"),
    )


def _lines(paths: Iterable[Path]) -> Iterator[str]:
    for path in paths:
        # surrogateescape keeps bytes that are not UTF-8, so they can be sent back unchanged.
        with path.open(encoding="utf-8", errors="surrogateescape", newline="\n") as handle:
            yield from (line for line in handle if line.strip())


_LEADING_COMMENT = re.compile(
    r"\s*(?:/\*(?![!+]).*?\*/|--(?=\s|$)[^\n]*(?:\n|$)|#[^\n]*(?:\n|$))", re.S
)
_LITERAL = re.compile(
    r"'(?:[^'\\]|\\.|'')*'|\"(?:[^\"\\]|\\.|\"\")*\"|\b0x[0-9a-f]+\b|\b\d+(?:\.\d+)?(?:e[+-]?\d+)?\b",
    re.I | re.S,
)


_TOKEN = re.compile(
    rf"(?P<comment>/\*(?![!+]).*?\*/|--(?=\s|$)[^\n]*|#[^\n]*)|(?P<name>`[^`]*`)|{_LITERAL.pattern}",
    re.I | re.S,
)


def strip_comments(sql: str) -> str:
    """Drop ordinary comments in front of a statement. Executable comments stay."""
    while match := _LEADING_COMMENT.match(sql):
        sql = sql[match.end() :]
    return sql.strip()


def shape(sql: str) -> str:
    """The statement without its values, safe to print in a report."""
    text = _TOKEN.sub(lambda m: " " if m["comment"] else m["name"] or "?", sql)
    text = re.sub(r"\s+", " ", text).strip()
    text = re.sub(r"\((\s*\?\s*,)+\s*\?\s*\)", "(?, ...)", text)
    text = re.sub(r"(\(\?(?:, \.\.\.)?\))(\s*,\s*\(\?(?:, \.\.\.)?\))+", r"\1, ...", text)
    return text.encode("utf-8", "replace").decode()


_NEVER = re.compile(
    r"(kill|shutdown|restart|call|load|use|change|reset|purge|clone|install|uninstall|"
    r"create\s+user|alter\s+user|drop\s+user|rename\s+user|grant|revoke|start\s+replica|"
    r"stop\s+replica|start\s+slave|stop\s+slave|flush)\b",
    re.I,
)
_SET_SERVER = re.compile(r"\b(global|persist|persist_only|password)\b", re.I)
_READ = re.compile(r"\(*\s*(select|show|explain|desc|describe|with|table|values)\b", re.I)
_SESSION = re.compile(r"(set|begin|start\s+transaction|commit|rollback|savepoint|release)\b", re.I)
_WRITE_WORD = re.compile(r"\b(insert|update|delete|replace|into\s+(outfile|dumpfile))\b", re.I)


def classify(sql: str) -> str:
    """Return read, session, write or never. When in doubt the answer is write."""
    text = strip_comments(sql)
    if _NEVER.match(text):
        return "never"
    bare = _LITERAL.sub("?", text)
    if re.match(r"set\b", bare, re.I) and _SET_SERVER.search(bare):
        return "never"
    if _SESSION.match(text):
        # These would undo the read-only session that protects the target.
        return "write" if re.search(r"read\s+write|read_only", bare, re.I) else "session"
    if _READ.match(text):
        locks = re.sub(r"\bfor\s+update\b", "", bare, flags=re.I)
        return "write" if _WRITE_WORD.search(locks) or "/*!" in bare else "read"
    return "write"


_UNSTABLE = re.compile(
    r"\b(now|sysdate|curdate|curtime|current_\w+|localtime\w*|utc_\w+|unix_timestamp|rand|uuid\w*|"
    r"connection_id|last_insert_id|row_count|found_rows|version|sleep|benchmark|"
    r"information_schema|performance_schema|mysql|sys)\b|@",
    re.I,
)


def comparable_result(sql: str) -> bool:
    """Whether two servers holding the same data must return the same rows."""
    text = _LITERAL.sub("?", strip_comments(sql))
    if not re.match(r"\(*\s*(select|with|table|values)\b", text, re.I) or _UNSTABLE.search(text):
        return False
    return not (re.search(r"\blimit\b", text, re.I) and not is_ordered(text))


def is_ordered(sql: str) -> bool:
    return re.search(r"\border\s+by\b", sql, re.I) is not None
