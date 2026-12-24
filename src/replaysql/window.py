"""Keep only a time window of a capture, without cutting a transaction in half."""

from __future__ import annotations

import datetime as dt
import re
from collections import Counter
from collections.abc import Iterator
from dataclasses import replace

from .capture import Capture, Event, _mask, classify

_EPOCH = dt.datetime(1970, 1, 1, tzinfo=dt.timezone.utc)
_DEADLOCK = 1213  # the server has already rolled the transaction back
# DDL that fails with one of these has already committed the open transaction, as measured on
# MySQL 8.4. Others, such as 1286 (unknown engine) or 1115 (unknown charset), come before the
# commit, and 1074 can be either, so an error that is not listed keeps the transaction open.
_COMMITTED = frozenset(
    (1007, 1008, 1049, 1050, 1051, 1060, 1061, 1067, 1068, 1072, 1091, 1146, 1304, 1305, 1360)
    + (1396, 1410, 1701, 3730)
)
_BEGIN = re.compile(r"(begin|start transaction|xa (start|begin))\b", re.I)
_END = re.compile(r"(commit|rollback(?! (work )?to\b)|xa (commit|rollback))\b", re.I)
_CHAIN = re.compile(r"(?<!\bno )\bchain\b", re.I)
_AUTOCOMMIT = re.compile(r"(?:(?<![\w@'\"])|@@)autocommit ?:?= ?['\"]?(\w+|\?)", re.I)
# A scope word also covers the names without one that follow it. A scope after @@ does not.
_SCOPE = re.compile(r"(?<![\w@.])(global|persist|persist_only|session|local)\b", re.I)
_STRING = re.compile(r"'(?:[^'\\]|\\.)*'|\"(?:[^\"\\]|\\.)*\"")
_DOTTED = re.compile(r"@@(\w+) ?\. ?$")
_SERVER_WIDE = ("global", "persist", "persist_only")
# These commit the open transaction, and nothing after them belongs to it.
_IMPLICIT = re.compile(
    r"(create|alter|drop|rename|truncate|grant|revoke|optimize|repair|check|flush|"
    # MariaDB also has ANALYZE <statement>, which runs it and does not commit.
    r"analyze(?=\s+(?:(?:no_write_to_binlog|local)\s+)?tables?\b)|"
    r"lock (tables?|instance)|install|uninstall|cache index|load index)\b(?! temporary\b)",
    re.I,
)
# Without SESSION this is only for the next transaction, which is not the one that follows here.
_ONE_SHOT = re.compile(r"set (transaction\b|@@(transaction|tx)_)", re.I)


def parse_time(text: str) -> int:
    """Microseconds since the epoch for an ISO 8601 time. Without an offset it is UTC."""
    try:
        moment = dt.datetime.fromisoformat(re.sub(r"[zZ]$", "+00:00", text.strip()))
    except ValueError:
        raise ValueError(f"{text!r} is not a time like 2026-01-31T10:00:00Z") from None
    if moment.tzinfo is None:
        moment = moment.replace(tzinfo=dt.timezone.utc)
    return (moment - _EPOCH) // dt.timedelta(microseconds=1)


def show_time(us: int) -> str:
    moment = _EPOCH + dt.timedelta(microseconds=us)
    return moment.isoformat(timespec="milliseconds").replace("+00:00", "Z")


def peak_sessions(events: list[Event], lead_us: int = 0) -> int:
    """The most sessions open at once. Each one lasts from its first statement to its last."""
    spans: dict[str, tuple[int, int]] = {}
    for event in events:
        begin, end = spans.get(event.session, (event.start_us - lead_us, 0))
        spans[event.session] = (begin, max(end, event.start_us + event.duration_us))
    peak = now = 0
    # A session that starts when another ends counts as one more: closing takes time.
    steps = [(begin, 0) for begin, _ in spans.values()] + [(end, 1) for _, end in spans.values()]
    for _, ends in sorted(steps):
        now += -1 if ends else 1
        peak = max(peak, now)
    return peak


def cut(capture: Capture, begin: int | None, end: int | None) -> Capture:
    """Keep what starts from `begin` on and before `end`.

    A transaction is kept or dropped as a whole, by the time it started. Half of one would run
    its writes in autocommit, even when the client rolled them back. The SET statements that a
    session sent before are kept too, at the time of its first statement in the window.
    """
    if begin is not None and end is not None and begin >= end:
        raise ValueError("--from must be earlier than --to")
    notes = capture.notes.copy()
    kept: list[Event] = []
    for own in capture.sessions().values():
        settings: list[Event] = []
        inside: list[Event] = []
        for started, in_transaction, event in _units(own):
            early = begin is not None and (started if in_transaction else event.start_us) < begin
            late = end is not None and started >= end
            if not early and not late:
                inside.append(event)
            elif early and _is_setting(event) and (end is None or event.start_us < end):
                # It outlives the transaction it was sent in.
                (inside if begin is not None and event.start_us >= begin else settings).append(
                    event
                )
            elif early and in_transaction and begin is not None and event.start_us >= begin:
                notes["dropped: its transaction began before --from"] += 1
            else:
                notes["dropped: outside --from and --to"] += 1
        if inside and any(not _is_setting(event) for event in inside):
            carried = _last_of_each(settings)
            if carried:
                notes["SET from before --from, sent when the session starts"] += len(carried)
            kept += [replace(event, start_us=inside[0].start_us) for event in carried]
            kept += inside
        elif inside or settings:
            notes["dropped: outside --from and --to"] += len(inside) + len(settings)
    if not kept:
        raise ValueError(_nothing_kept(capture, notes))
    kept.sort(key=lambda event: event.start_us)
    return Capture(
        kept,
        set(capture.servers),
        notes,
        capture.needs_source,
        [None if side is None else show_time(side) for side in (begin, end)],
    )


def _nothing_kept(capture: Capture, notes: Counter[str]) -> str:
    message = "no statement to keep between --from and --to"
    if starts := [event.start_us for event in capture.events]:
        message += f"; the capture runs from {show_time(min(starts))} to {show_time(max(starts))}"
        message += " (a time without offset is UTC)"
    if dropped := notes["dropped: its transaction began before --from"]:
        message += f"; {dropped} dropped because their transaction began before --from, "
        message += "try an earlier --from"
    return message


def _units(events: list[Event]) -> Iterator[tuple[int, bool, Event]]:
    """Yield each event with the start of its transaction, or its own start outside of one.

    A statement that commits the transaction before it is not in that transaction, but it comes
    with its start. Without it, a transaction that is kept would never be committed.
    """
    autocommit = True
    opened: int | None = None
    for event in events:
        text = _mask(event.sql, ())[0]
        if event.errno == _DEADLOCK:
            yield event.start_us if opened is None else opened, opened is not None, event
            opened = None
            continue
        if event.errno:
            # It changed nothing, but it still belongs to the transaction around it. DDL is
            # different: the server can commit before it runs, even when it then fails.
            commits = event.errno in _COMMITTED and _IMPLICIT.match(text) is not None
            inside = opened is not None and not commits
            yield event.start_us if opened is None else opened, inside, event
            if commits:
                opened = None
            continue
        if (begins := _BEGIN.match(text)) or _IMPLICIT.match(text):
            yield event.start_us if opened is None else opened, False, event
            opened = event.start_us if begins else None
            continue
        if not autocommit and opened is None and classify(event.sql) in ("read", "write"):
            opened = event.start_us
        yield event.start_us if opened is None else opened, opened is not None, event
        if _END.match(text):
            opened = event.start_us if _CHAIN.search(text) else None
        elif re.match(r"set\b", text, re.I) and (value := _session_autocommit(event.sql)):
            turned_on = value.lower() in ("1", "on", "true", "default")
            if turned_on and not autocommit:
                opened = None
            autocommit = turned_on


def _session_autocommit(sql: str) -> str | None:
    """The last value that a SET gives to autocommit for its own session."""
    text = _mask(sql, ("value", "double"))[0]
    value = None
    for found in _AUTOCOMMIT.finditer(text):
        before = _STRING.sub("?", text[: found.start()])  # a word in a string is not a scope
        if dotted := _DOTTED.search(before):
            scope = dotted[1]
        elif found[0].startswith("@@"):
            scope = ""
        else:
            scope = (_SCOPE.findall(before) or [""])[-1]
        if scope.lower() not in _SERVER_WIDE:
            value = found[1]
    return value


def _is_setting(event: Event) -> bool:
    text = _mask(event.sql, ())[0]
    return (
        not event.errno
        and re.match(r"set\b", text, re.I) is not None
        and not _ONE_SHOT.match(text)
        and classify(event.sql) != "never"
    )


def _last_of_each(events: list[Event]) -> list[Event]:
    """Connection pools repeat the same SET. Only the last one of each counts."""
    last = {(event.sql, event.params): event.id for event in events}
    # A variable can depend on its own old value, so nothing with one is left out.
    return [e for e in events if "@" in e.sql or last[e.sql, e.params] == e.id]
