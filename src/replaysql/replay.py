"""Send captured events to one server, keeping sessions, order and pace."""

from __future__ import annotations

import hashlib
import socket
import threading
import time
from collections import Counter, OrderedDict
from dataclasses import dataclass
from typing import Any

from mysql.connector.connection import MySQLConnection
from mysql.connector.constants import ClientFlag
from mysql.connector.errors import Error

from .capture import Capture, Event, classify, comparable_result, is_ordered, shape

FORMAT = 1
CLIENT_ERROR = -1
_LOST_CONNECTION = {2006, 2013, 2055, 4031}
_MAX_STATEMENTS = 200
_STATUS = (
    "Innodb_row_lock_waits",
    "Innodb_row_lock_time",
    "Innodb_rows_read",
    "Handler_read_rnd_next",
    "Created_tmp_disk_tables",
)


@dataclass(frozen=True)
class Target:
    host: str
    port: int
    user: str
    password: str


class TargetRefused(RuntimeError):
    """The target looks like the server the traffic came from."""


def refuse_source(target: Target, servers: set[str]) -> None:
    if not target.host.strip():
        raise TargetRefused("the target host is empty")
    ours = addresses(target.host)
    for server in servers:
        host, _, port = server.rpartition(":")
        if not port.isdigit() or int(port) != target.port:
            continue
        if host.lower() == target.host.lower() or ours & addresses(host):
            raise TargetRefused(
                f"{target.host}:{target.port} is the server this traffic was captured from"
            )


def addresses(host: str) -> set[str]:
    try:
        return {str(info[4][0]) for info in socket.getaddrinfo(host, None)}
    except OSError:
        return set()


class Session:
    """One connection that repeats what one captured client did."""

    def __init__(self, target: Target, allow_writes: bool) -> None:
        self._target = target
        self._allow_writes = allow_writes
        self.dead = False
        self._connect()

    def _connect(self) -> None:
        self._schema = ""
        # The server binds a prepared statement to the schema in use when it was prepared.
        self._statements: OrderedDict[tuple[str, str], Any] = OrderedDict()
        self._conn = MySQLConnection(
            host=self._target.host,
            port=self._target.port,
            user=self._target.user,
            password=self._target.password,
            autocommit=True,
            allow_local_infile=False,
            client_flags=[-ClientFlag.MULTI_STATEMENTS],
        )
        if not self._allow_writes:
            self._conn.cmd_query("SET SESSION TRANSACTION READ ONLY")

    def close(self) -> None:
        try:
            self._conn.close()
        except Exception:  # the server may already be gone
            pass

    def run(self, event: Event, prefix: str = "") -> tuple[int, list[Any], list[str]]:
        """Return affected rows, result rows and column names."""
        if event.schema and event.schema != self._schema:
            self._conn.cmd_init_db(event.schema)
            self._schema = event.schema
        sql = prefix + event.sql
        if event.prepared:
            return self._execute(sql, event.params)
        result = self._conn.cmd_query(sql.encode("utf-8", "surrogateescape"))
        if "columns" not in result:
            return int(result.get("affected_rows", 0)), [], []
        rows, _ = self._conn.get_rows(raw=True)
        return len(rows), rows, [column[0] for column in result["columns"]]

    def _execute(self, sql: str, params: tuple[Any, ...]) -> tuple[int, list[Any], list[str]]:
        key = (self._schema, sql)
        statement = self._statements.get(key)
        if statement is None:
            statement = self._conn.cmd_stmt_prepare(sql.encode("utf-8", "surrogateescape"))
            self._statements[key] = statement
            if len(self._statements) > _MAX_STATEMENTS:
                _, oldest = self._statements.popitem(last=False)
                self._conn.cmd_stmt_close(oldest["statement_id"])
        else:
            self._statements.move_to_end(key)
        result = self._conn.cmd_stmt_execute(
            statement["statement_id"], params, statement["parameters"]
        )
        if not isinstance(result, tuple):
            return int(result.get("affected_rows", 0)), [], []
        columns = result[1]
        self._conn.unread_result = True
        # One row at a time: get_rows() misses an error sent after the first row and then waits
        # forever for the next packet.
        rows: list[Any] = []
        while (row := self._conn.get_row(binary=True, columns=columns)[0]) is not None:
            rows.append(row)
        return len(rows), rows, [column[0] for column in columns]

    def attempt(self, event: Event) -> tuple[int, int, list[Any]]:
        """Return error number, row count and rows. Reconnect when the session is unusable."""
        try:
            count, rows, _ = self.run(event)
            return 0, count, rows
        except Error as error:
            number = error.errno or CLIENT_ERROR
            if number in _LOST_CONNECTION or number == CLIENT_ERROR:
                self._recover()
            return number, 0, []
        except (UnicodeError, ValueError, OSError):
            self._recover()
            return CLIENT_ERROR, 0, []

    def _recover(self) -> None:
        """Reconnect, or mark the session dead so that the statement's error is still kept."""
        try:
            self._reconnect()
        except Exception:
            self.dead = True

    def _reconnect(self) -> None:
        self.close()
        self._connect()

    def fetch(self, sql: str) -> list[Any]:
        self._conn.cmd_query(sql)
        rows: list[Any] = self._conn.get_rows(raw=True)[0]
        return [[None if v is None else bytes(v).decode() for v in row] for row in rows]


def fingerprint(rows: list[Any], ordered: bool) -> str:
    items = [repr(row) for row in rows]
    if not ordered:
        items.sort()
    return hashlib.sha256("\n".join(items).encode("utf-8", "replace")).hexdigest()[:16]


def replay(capture: Capture, target: Target, *, allow_writes: bool, label: str) -> dict[str, Any]:
    if capture.needs_source and not capture.servers:
        raise TargetRefused("this log does not name its server, so give the source as host:port")
    refuse_source(target, capture.servers)
    notes = Counter(capture.notes)
    if any(not addresses(server.rpartition(":")[0]) for server in capture.servers):
        notes["source host does not resolve here, only its name was checked"] = 1
    allowed = {"read", "session"} | ({"write"} if allow_writes else set())
    kinds = {event.sql: "" for event in capture.events}
    for sql in kinds:
        kinds[sql] = classify(sql)
    runnable: list[Event] = []
    for event in capture.events:
        if kinds[event.sql] in allowed:
            runnable.append(event)
        else:
            why = "administrative" if kinds[event.sql] == "never" else "write, not allowed"
            notes[f"skipped: {why}"] += 1
    if not runnable:
        raise ValueError("nothing to replay in this capture")

    control = Session(target, allow_writes=False)
    try:
        version = control.fetch("SELECT @@version")[0][0]
        before = _status(control)
    finally:
        control.close()
    outcomes, late, failures = _run_all(runnable, target, allow_writes)

    # From here on a lost connection must not throw away what was measured.
    status: dict[str, int] = {}
    try:
        # A new connection, because the server may have closed one that sat idle during the run.
        control = Session(target, allow_writes=False)
        try:
            after = _status(control)
        finally:
            control.close()
        status = {name: after[name] - before[name] for name in before if name in after}
    except (Error, OSError):
        notes["server counters not read, connection lost after the replay"] = 1
    plans: Plans = {}
    try:
        # A read-only session refuses to explain a write, so this one follows allow_writes.
        explainer = Session(target, allow_writes)
        try:
            notes["EXPLAIN failed"] = _explain_all(explainer, runnable, kinds, plans)
        finally:
            explainer.close()
    except (Error, OSError):
        notes["EXPLAIN stopped, connection lost after the replay"] = 1
    notes["read returned another row count than in the capture"] = sum(
        1
        for event in runnable
        if event.id in outcomes
        and kinds[event.sql] == "read"
        and event.errno == outcomes[event.id][1] == 0
        and event.rows not in (None, outcomes[event.id][2])
    )

    digests: dict[str, Any] = {}
    for event in runnable:
        key = f"{event.schema}|{event.digest}"
        group = digests.setdefault(
            key, {"sql": shape(event.sql), "kind": kinds[event.sql], "events": {}, "plans": {}}
        )
        if event.id in outcomes:
            group["events"][str(event.id)] = [*outcomes[event.id], event.errno]
        if event.id in plans:
            group["plans"][str(event.id)] = plans[event.id]
    return {
        "format": FORMAT,
        "capture": capture.identity(),
        "label": label,
        "version": version,
        "allow_writes": allow_writes,
        "sessions": len({event.session for event in runnable}),
        "client_late_ms": late,
        "session_failures": failures,
        "expected": len(runnable),
        "executed": len(outcomes),
        "status": status,
        "notes": dict(+notes),
        "digests": digests,
    }


def _status(session: Session) -> dict[str, int]:
    names = ",".join(f"'{name}'" for name in _STATUS)
    rows = session.fetch(f"SHOW GLOBAL STATUS WHERE Variable_name IN ({names})")
    return {name: int(value) for name, value in rows}


def is_incomplete(result: dict[str, Any]) -> bool:
    return bool(result["session_failures"] or result["executed"] < result["expected"])


Outcome = tuple[int, int, int, str]  # latency in microseconds, errno, rows, fingerprint
Plans = dict[int, list[dict[str, str | None]]]


def _run_all(
    events: list[Event], target: Target, allow_writes: bool
) -> tuple[dict[int, Outcome], dict[str, float], int]:
    by_session: dict[str, list[Event]] = {}
    for event in events:
        by_session.setdefault(event.session, []).append(event)
    outcomes: dict[int, Outcome] = {}
    late: list[float] = []
    behind: list[float] = []
    # Done before the clock starts, so that it does not compete with the measured statements.
    checks = {
        sql: (comparable_result(sql), is_ordered(sql)) for sql in {event.sql for event in events}
    }
    failures: list[str] = []
    lead = 1.0  # connect this many seconds before the first statement is due
    begun: list[tuple[float, float]] = []  # clock and CPU time at the first statement
    origin = time.perf_counter() + lead - events[0].start_us / 1e6

    def work(own: list[Event]) -> None:
        try:
            session = Session(target, allow_writes)
        except Exception as error:
            failures.append(type(error).__name__)
            return
        try:
            for event in own:
                wait = origin + event.start_us / 1e6 - time.perf_counter()
                if wait > 0:
                    time.sleep(wait)
                    # Waking up late is the replay client's fault, not the server's.
                    late.append(time.perf_counter() - origin - event.start_us / 1e6)
                if not begun:
                    begun.append((time.perf_counter(), time.process_time()))
                begin = time.perf_counter()
                behind.append(max(0.0, begin - origin - event.start_us / 1e6))
                errno, count, rows = session.attempt(event)
                spent = int((time.perf_counter() - begin) * 1e6)
                comparable, ordered = checks[event.sql]
                digest = fingerprint(rows, ordered) if comparable and not errno else ""
                outcomes[event.id] = (spent, errno, count, digest)
                if session.dead:
                    failures.append("could not reconnect")
                    return
        except Exception as error:  # a thread must never disappear without being counted
            failures.append(type(error).__name__)
        finally:
            session.close()

    threads = []
    for own in sorted(by_session.values(), key=lambda items: items[0].start_us):
        wait = origin + own[0].start_us / 1e6 - lead - time.perf_counter()
        if wait > 0:
            time.sleep(wait)
        thread = threading.Thread(target=work, args=(own,), daemon=True)
        thread.start()
        threads.append(thread)
    for thread in threads:
        thread.join()
    clock, cpu = begun[0] if begun else (0.0, 0.0)
    busy = (time.process_time() - cpu) / (time.perf_counter() - clock) if begun else 0.0
    late.sort()
    behind.sort()
    return (
        outcomes,
        {
            "p95": round(late[int(len(late) * 0.95)] * 1e3, 2) if late else 0.0,
            "max": round(late[-1] * 1e3, 2) if late else 0.0,
            # Behind the captured pace for any reason, a slow server included.
            "behind_p95": round(behind[int(len(behind) * 0.95)] * 1e3, 2) if behind else 0.0,
            "cpu": round(busy, 2),
        },
        len(failures),
    )


def _explain_all(session: Session, events: list[Event], kinds: dict[str, str], plans: Plans) -> int:
    """Explain up to three executions per statement into `plans`, and return the failures.

    The choice uses only the capture (fastest, median and slowest), so two servers explain the
    same executions and their plans can be compared one to one.
    """
    groups: dict[tuple[str, str], list[Event]] = {}
    for event in events:
        if kinds[event.sql] in ("read", "write") and event.errno == 0:
            groups.setdefault((event.schema, event.digest), []).append(event)
    failed = 0
    for own in groups.values():
        own.sort(key=lambda event: (event.duration_us, event.id))
        for event in {e.id: e for e in (own[0], own[len(own) // 2], own[-1])}.values():
            plan = _explain(session, event)
            if plan is None:
                failed += 1
            elif plan:
                plans[event.id] = plan
    return failed


_EXPLAINABLE = ("select", "with", "update", "delete", "insert", "replace", "(")


def _explain(session: Session, event: Event) -> list[dict[str, str | None]] | None:
    """Return the plan, nothing for statements without one, or None when EXPLAIN fails."""
    if not shape(event.sql).lower().startswith(_EXPLAINABLE):
        return []
    try:
        _, rows, names = session.run(event, prefix="EXPLAIN FORMAT=TRADITIONAL ")
    except (Error, UnicodeError, ValueError):
        session._reconnect()
        return None
    wanted = ("table", "type", "key", "key_len", "rows", "Extra")
    plan = []
    for row in rows:
        cells = dict(zip(names, row, strict=True))
        plan.append({name: _text(cells.get(name)) for name in wanted})
    return plan


def _text(value: Any) -> str | None:
    if value is None:
        return None
    return bytes(value).decode() if isinstance(value, (bytes, bytearray)) else str(value)
