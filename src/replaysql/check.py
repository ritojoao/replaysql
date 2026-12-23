"""Look at a target before a replay. Nothing from the capture is run, only explained."""

from __future__ import annotations

import re
from collections import Counter

from mysql.connector.errors import Error

from .capture import Capture, Event, shape
from .replay import (
    CLIENT_ERROR,
    LEAD,
    Session,
    Target,
    addresses,
    explain,
    refuse_engine,
    refuse_unknown_source,
    select,
)
from .window import peak_sessions

OK, WARN, FAIL = "ok", "warn", "FAIL"
Line = tuple[str, str]

_MISSING = {1049: "schema does not exist", 1146: "table does not exist"}
_DENIED = {1044: "no access to the schema", 1142: "no access to the table"}
_DENIED |= {1143: "no access to a column", 1370: "no access to a routine"}
_NO_PLAN = {1345: "EXPLAIN needs SHOW VIEW"}
_CREATES = re.compile(r"create (temporary )?(table|view)\b", re.I)
_POWERFUL = re.compile(
    r"\b(ALL PRIVILEGES ON \*\.\*|SUPER|SHUTDOWN|SYSTEM_VARIABLES_ADMIN|CONNECTION_ADMIN)"
)
# read_only does not stop a user with one of these, super_read_only does.
_WRITES_ANYWAY = re.compile(r"\b(ALL PRIVILEGES ON \*\.\*|SUPER|CONNECTION_ADMIN)")


def check(
    capture: Capture,
    target: Target,
    *,
    allow_writes: bool,
    statement_timeout: float | None = None,
) -> list[Line]:
    """Return what was found. A target that must not be used raises TargetRefused."""
    refuse_unknown_source(target, capture)
    out: list[Line] = [(OK, "the target is not a server that the capture came from")]
    unresolved = [s for s in capture.servers if not addresses(s.rpartition(":")[0])]
    if unresolved:
        names = ", ".join(sorted(unresolved))
        out = [(WARN, f"{names} does not resolve here, only the names were compared")]
    skipped: Counter[str] = Counter()
    events, kinds = select(capture, allow_writes, skipped)
    out.append((OK, f"{len(events)} of {len(capture.events)} events will run"))
    out += [(WARN, f"{count} events {why}") for why, count in skipped.items()]

    # Not read-only for the same reason as in replay(): some engines fail before they are named.
    control = Session(target, allow_writes=True)
    try:
        about = control.fetch(
            "SELECT @@version, @@version_comment, @@max_connections, "
            "@@session.max_user_connections, @@global.read_only, @@global.super_read_only"
        )[0]
        refuse_engine(f"{about[0]} {about[1]}")
        out.append((OK, f"connected to {about[0]} ({about[1]})"))
        out.append(_encryption(control, target))
        # A hint, not a proof: roles are not expanded.
        grants = " ".join(str(row[0]) for row in control.fetch("SHOW GRANTS"))
        if allow_writes and about[4] != "0":
            if about[5] != "0" or not _WRITES_ANYWAY.search(grants):
                out.append((FAIL, "the target is read-only, writes would fail"))
            else:
                out.append((WARN, "the target is read_only, but this user can write to it"))
        out += _room(control, events, int(about[2]), int(about[3]), statement_timeout)
        if found := _POWERFUL.search(grants):
            text = f"the user has {found[1]}, a replay needs only the grants of the tables"
            out.append((WARN, text))
    finally:
        control.close()
    return out + _statements(target, allow_writes, capture, events, kinds)


def _encryption(control: Session, target: Target) -> Line:
    cipher = control.fetch("SHOW SESSION STATUS LIKE 'Ssl_cipher'")
    if not cipher or not cipher[0][1]:
        return WARN, "the connection is not encrypted"
    if target.ssl_ca is None:
        return WARN, "the connection is encrypted, but without --ssl-ca the server is not verified"
    return OK, "the connection is encrypted and the certificate is valid"


def _room(
    control: Session, events: list[Event], limit: int, own_limit: int, timeout: float | None
) -> list[Line]:
    extra = 0 if timeout is None else 1
    peak = peak_sessions(events, int(LEAD * 1e6))
    needed = peak + extra
    # The connection of this check goes away before a replay.
    used = int(control.fetch("SHOW GLOBAL STATUS LIKE 'Threads_connected'")[0][1]) - 1
    text = f"{needed} connections needed at once, {max(0, limit - used)} of {limit} are free"
    out: list[Line] = [(OK if needed <= limit - used else FAIL, text)]
    if own_limit and needed > own_limit:
        out.append((FAIL, f"the user is limited to {own_limit} connections"))
    return out


def _statements(
    target: Target,
    allow_writes: bool,
    capture: Capture,
    events: list[Event],
    kinds: dict[str, str],
) -> list[Line]:
    """Explain one execution of each statement that worked in the capture."""
    samples: dict[tuple[str, str], Event] = {}
    for event in events:
        if kinds[event.sql] in ("read", "write") and event.errno == 0:
            samples.setdefault((event.schema, event.digest), event)
    failed: dict[int, list[Event]] = {}
    session = Session(target, allow_writes)
    try:
        for event in samples.values():
            try:
                # EXPLAIN can run a stored function that writes, so undo it.
                session.send("START TRANSACTION")
                explain(session, event)
                session.send("ROLLBACK")
            except (Error, UnicodeError, ValueError) as error:
                failed.setdefault(getattr(error, "errno", None) or CLIENT_ERROR, []).append(event)
                session.reconnect()
    finally:
        session.close()
    good = len(samples) - sum(map(len, failed.values()))
    out: list[Line] = [(OK, f"{good} of {len(samples)} statements can be explained")]
    # A table may be missing only because the capture itself creates it.
    creates = any(_CREATES.match(shape(event.sql)) for event in capture.events)
    for number, own in sorted(failed.items(), key=lambda item: -len(item[1])):
        why = {**_MISSING, **_DENIED, **_NO_PLAN}.get(number, "cannot be explained")
        level = FAIL if number in _DENIED or (number in _MISSING and not creates) else WARN
        out.append((level, f"error {number}, {why}: {len(own)} statements, such as"))
        for event in own[:3]:
            text = shape(event.sql)
            text = text if len(text) <= 100 else text[:100] + " ..."
            out.append((level, f"  {event.schema or '(no schema)'}: {text}"))
    return out
