"""Look at a target before a replay. Nothing from the capture is run, only explained."""

from __future__ import annotations

import re
from collections import Counter

from mysql.connector.errors import Error

from .capture import Capture, Event, _mask, shape
from .replay import (
    _EXPLAINABLE,
    CLIENT_ERROR,
    LEAD,
    TIMED_OUT,
    Session,
    Target,
    Watchdog,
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
# A name, plain or quoted, and a user as DEFINER writes it.
_QUOTED = r'`(?:[^`]|``)*`|"(?:[^"]|"")*"'  # double quotes are names under ANSI_QUOTES
_NAME = rf"(?:{_QUOTED}|[\w$]+)"
_USER = rf"(?:{_NAME}|\?)(?:\(\))?(?: ?@ ?(?:{_NAME}|\?))?"
_CREATES = re.compile(
    r"create (?:or replace )?"
    rf"(?:(?:temporary|algorithm ?= ?\w+|definer ?= ?{_USER}|sql security \w+) )*"
    rf"(table|view|database|schema) (?:if not exists )?({_NAME})(?: ?\. ?({_NAME}))?",
    re.I,
)
_RENAMES = re.compile(
    r"(?:(?P<tables>rename (?:table|tables))|alter (?:online )?(?:ignore )?table) ", re.I
)
# Where a new name is given. Quoted names match first, so that no word inside one counts.
_TARGET = rf"({_NAME})(?: ?\. ?({_NAME}))?"
_TO = re.compile(rf"{_QUOTED}|\bto {_TARGET}", re.I)
_RENAME_TO = re.compile(
    rf"{_QUOTED}|\brename (?!(?:column|index|key)\b)(?:(?:to|as) )?{_TARGET}", re.I
)
# The object that the message of error 1049 or 1146 names.
_NAMED = re.compile(r"'(.+?)'(?!\w)")
_POWERFUL = re.compile(
    r"\b(ALL PRIVILEGES ON \*\.\*|SUPER|SHUTDOWN|SYSTEM_VARIABLES_ADMIN|CONNECTION_ADMIN)"
)
# read_only does not stop a user with one of these, super_read_only does.
_WRITES_ANYWAY = re.compile(r"\b(ALL PRIVILEGES ON \*\.\*|SUPER|CONNECTION_ADMIN)")
# MariaDB has its own privilege for that. Since 10.11, SUPER no longer includes it.
_MARIADB_WRITES_ANYWAY = re.compile(r"\b(ALL PRIVILEGES ON \*\.\*|READ[_ ]ONLY ADMIN)")
_OLD_MARIADB_WRITES_ANYWAY = re.compile(rf"{_MARIADB_WRITES_ANYWAY.pattern}|\bSUPER\b")
_UNKNOWN_VARIABLE = 1193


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
    # What the loader and --from/--to left out, which the count above cannot show.
    out += [(WARN, f"{why}: {count}") for why, count in capture.notes.items()]

    # Not read-only for the same reason as in replay(): some engines fail before they are named.
    control = Session(target, allow_writes=True)
    try:
        about = _about(control)
        refuse_engine(f"{about[0]} {about[1]}")
        out.append((OK, f"connected to {about[0]} ({about[1]})"))
        out.append(_encryption(control, target))
        # A hint, not a proof: roles are not expanded.
        grants = " ".join(str(row[0]) for row in control.fetch("SHOW GRANTS"))
        bypass = _bypass(about[0])
        if allow_writes and any(value != "0" for value in about[6:]):
            text = "the target is read-only (innodb_read_only, such as an Aurora reader)"
            out.append((FAIL, f"{text}, writes would fail"))
        elif allow_writes and about[4] != "0":
            if about[5] != "0" or not bypass.search(grants):
                out.append((FAIL, "the target is read-only, writes would fail"))
            else:
                out.append((WARN, "the target is read_only, but this user can write to it"))
        out += _room(control, events, int(about[2]), int(about[3]), statement_timeout)
        if found := _POWERFUL.search(grants):
            text = f"the user has {found[1]}, a replay needs only the grants of the tables"
            out.append((WARN, text))
    finally:
        control.close()
    return out + _statements(target, allow_writes, events, kinds, statement_timeout)


def _bypass(version: str) -> re.Pattern[str]:
    """The privileges that let a user write to a read_only server of this version."""
    if "mariadb" not in version.lower():
        return _WRITES_ANYWAY
    number = re.match(r"(\d+)\.(\d+)", version)
    old = number is not None and (int(number[1]), int(number[2])) < (10, 11)
    return _OLD_MARIADB_WRITES_ANYWAY if old else _MARIADB_WRITES_ANYWAY


def _about(control: Session) -> list[str]:
    query = (
        "SELECT @@version, @@version_comment, @@max_connections, "
        "@@session.max_user_connections, @@global.read_only, {}, @@global.innodb_read_only"
    )
    try:
        row: list[str] = control.fetch(query.format("@@global.super_read_only"))[0]
    except Error as error:
        if error.errno != _UNKNOWN_VARIABLE:
            raise
        row = control.fetch(query.format("0"))[0]  # MariaDB has no super_read_only
    return row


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
    events: list[Event],
    kinds: dict[str, str],
    timeout: float | None,
) -> list[Line]:
    """Explain one execution of each statement that worked in the capture."""
    samples: dict[tuple[str, str], Event] = {}
    for event in events:
        if kinds[event.sql] in ("read", "write") and event.errno == 0:
            samples.setdefault((event.schema, event.digest), event)
    # explain() sends nothing for the others, so they must not count as explained.
    sent = [e for e in samples.values() if shape(e.sql).lower().startswith(_EXPLAINABLE)]
    failed: dict[int, list[tuple[Event, str]]] = {}
    session = Session(target, allow_writes)
    watchdog = None
    try:
        if timeout is not None:
            try:
                watchdog = Watchdog(target, timeout)
            except Error as error:  # never explain without the limit that was asked for
                why = f"error {error.errno}, no connection for --statement-timeout"
                return [(WARN, f"{why}, the statements were not explained")]
        guard = watchdog.guard(session) if watchdog else None
        explained = 0
        for event in sent:
            if watchdog and watchdog.failed:  # never explain without the limit
                break
            explained += 1
            problem: tuple[int, str] | None = None
            if guard:
                guard.begin()
            try:
                explain(session, event)
            except (Error, UnicodeError, ValueError) as error:
                number = getattr(error, "errno", None) or CLIENT_ERROR
                problem = number, getattr(error, "msg", None) or ""
            # A stopped statement does not always answer with an error.
            if guard and guard.finish():
                problem = TIMED_OUT, ""
            if problem:
                failed.setdefault(problem[0], []).append((event, problem[1]))
                session.reconnect()
    finally:
        if watchdog:
            watchdog.close()
        session.close()
    good = explained - sum(map(len, failed.values()))
    out: list[Line] = [(OK, f"{good} of {len(sent)} statements can be explained")]
    if unsent := len(samples) - len(sent):
        out.append((WARN, f"{unsent} statements have no EXPLAIN and were not checked"))
    if watchdog and watchdog.failed:
        text = "--statement-timeout stopped working, its connection was lost"
        if left := len(sent) - explained:
            text += f", {left} statements were not explained"
        out.append((WARN, text))
    created = _created(events) if failed.keys() & _MISSING.keys() else set()
    groups: dict[tuple[int, str], list[Event]] = {}
    for number, own in failed.items():
        for event, message in own:
            missing = number in _MISSING and not _will_exist(number, message, created)
            level = FAIL if number in _DENIED or missing else WARN
            groups.setdefault((number, level), []).append(event)
    reasons = {**_MISSING, **_DENIED, **_NO_PLAN, TIMED_OUT: "stopped by --statement-timeout"}
    for (number, level), examples in sorted(groups.items(), key=lambda item: -len(item[1])):
        why = reasons.get(number, "cannot be explained")
        title = why if number == TIMED_OUT else f"error {number}, {why}"
        out.append((level, f"{title}: {len(examples)} statements, such as"))
        for event in examples[:3]:
            text = shape(event.sql)
            text = text if len(text) <= 100 else text[:100] + " ..."
            out.append((level, f"  {event.schema or '(no schema)'}: {text}"))
    return out


def _created(events: list[Event]) -> set[tuple[str, str]]:
    """The tables, views and schemas that the replay itself creates, as (schema, name).

    A rename creates its new name. A schema has an empty name.
    """
    texts = {
        (e.schema, e.sql)
        for e in events
        if e.errno == 0 and ("create" in e.sql.lower() or "rename" in e.sql.lower())
    }
    created = set()
    for schema, sql in texts:
        # Unlike shape(), this opens /*! comments, as mysqldump writes them, and keeps "names".
        code = _mask(sql, ("name", "double"))[0]
        if found := _CREATES.match(code):
            kind, first, second = (_plain(part) for part in found.groups())
            if kind in ("database", "schema"):
                created.add((first, ""))
            else:
                created.add((first, second) if second else (schema.lower(), first))
        elif found := _RENAMES.match(code):
            target = _TO if found["tables"] else _RENAME_TO
            for new in target.finditer(code, found.end()):
                if new[1]:
                    first, second = _plain(new[1]), _plain(new[2])
                    created.add((first, second) if second else (schema.lower(), first))
    return created


def _plain(name: str | None) -> str:
    return (name or "").strip('`"').lower()


def _will_exist(number: int, message: str, created: set[tuple[str, str]]) -> bool:
    """Whether a missing object is missing only because the capture itself creates it."""
    named = _NAMED.search(message)
    if number == 1049:
        return named is not None and (named[1].lower(), "") in created
    if not named:  # any table could be the one
        return any(name for _, name in created)
    schema, _, name = named[1].lower().rpartition(".")
    return (schema, name) in created
