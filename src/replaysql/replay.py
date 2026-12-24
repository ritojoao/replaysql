"""Send captured events to one server, keeping sessions, order and pace."""

from __future__ import annotations

import hashlib
import math
import re
import socket
import threading
import time
from collections import Counter, OrderedDict
from dataclasses import dataclass
from typing import Any

from mysql.connector.connection import MySQLConnection
from mysql.connector.constants import ClientFlag
from mysql.connector.errors import Error
from mysql.connector.protocol import MySQLProtocol

from .capture import (
    Capture,
    Event,
    _mask,
    classify,
    comparable_result,
    is_ordered,
    needs_previous,
    sets_clock,
    shape,
    uses_clock,
)
from .window import _END, _units, peak_sessions

# 2: other temporal values, order and digests. 3: captured clock, settings. 4: window, timeout
FORMAT = 4
CLIENT_ERROR = -1
TIMED_OUT = -2  # stopped by --statement-timeout
_LOST_CONNECTION = {2006, 2013, 2055, 4031}
_NO_SUCH_THREAD = 1094
_TOO_MANY_STATEMENTS = 1461  # max_prepared_stmt_count, which is shared by the whole server
# The server has rolled the transaction back: deadlock, also inside XA.
_ROLLED_BACK = frozenset({1213, 1614})
_LOCK_WAIT_TIMEOUT = 1205  # rolls back too with innodb_rollback_on_timeout
_MAX_STATEMENTS = 200
LEAD = 1.0  # seconds that a session connects before its first statement is due
_GRACE = 2.0  # seconds that running statements get to finish after Ctrl-C
INTERRUPTED = "interrupted, later statements were not run"
WATCHDOG_LOST = "--statement-timeout stopped working, its connection was lost"
ROLLED_BACK_NOTE = "not run, the target had rolled their transaction back"
_STATUS = (
    "Innodb_row_lock_waits",
    "Innodb_row_lock_time",
    "Innodb_rows_read",
    "Handler_read_rnd_next",
    "Created_tmp_disk_tables",
)
# Settings that change results, plans or latency. Reported only where two servers differ.
_SETTINGS = (
    "binlog_format",
    "character_set_server",
    "collation_server",
    "eq_range_index_dive_limit",
    "group_concat_max_len",
    "innodb_adaptive_hash_index",
    "innodb_buffer_pool_instances",
    "innodb_buffer_pool_size",
    "innodb_change_buffering",
    "innodb_deadlock_detect",
    "innodb_doublewrite",
    "innodb_flush_log_at_trx_commit",
    "innodb_flush_method",
    "innodb_io_capacity",
    "innodb_lock_wait_timeout",
    "innodb_log_buffer_size",
    "innodb_log_file_size",
    "innodb_log_files_in_group",
    "innodb_page_size",
    "innodb_redo_log_capacity",
    "innodb_rollback_on_timeout",
    "internal_tmp_mem_storage_engine",
    "join_buffer_size",
    "log_bin",
    "lower_case_table_names",
    "max_connections",
    "max_execution_time",
    "max_heap_table_size",
    "optimizer_switch",
    "performance_schema",
    "query_cache_size",
    "query_cache_type",
    "range_optimizer_max_mem_size",
    "read_rnd_buffer_size",
    "slow_query_log",
    "sort_buffer_size",
    "sql_mode",
    "sync_binlog",
    "system_time_zone",
    "table_open_cache",
    "temptable_max_ram",
    "time_zone",
    "tmp_table_size",
    "transaction_isolation",
    "tx_isolation",  # the name before MySQL 5.7.20
)


@dataclass(frozen=True)
class Target:
    host: str
    port: int
    user: str
    password: str
    ssl_ca: str | None = None  # when set, the certificate and the host name must be valid


class TargetRefused(RuntimeError):
    """The target is the server the traffic came from, or one that cannot be used."""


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


def refuse_unknown_source(target: Target, capture: Capture) -> None:
    if capture.needs_source and not capture.servers:
        raise TargetRefused("this log does not name its server, so give the source as host:port")
    refuse_source(target, capture.servers)


def select(
    capture: Capture, allow_writes: bool, notes: Counter[str]
) -> tuple[list[Event], dict[str, str]]:
    """Return the events that may run and the kind of every statement."""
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
    return runnable, kinds


def refuse_engine(version: str) -> None:
    """These speak the MySQL protocol but are not MySQL, so what protects there may not here."""
    if engine := re.search(r"tidb|vitess|mariadb", version, re.I):
        raise TargetRefused(f"the target is {engine[0]}, only MySQL is supported")


def addresses(host: str) -> set[str]:
    try:
        return {str(info[4][0]) for info in socket.getaddrinfo(host, None)}
    except OSError:
        return set()


class _NotSent(ValueError):
    """The statement never left this client, so the session is still in the captured state."""


class _RawTemporal(MySQLProtocol):
    """Keeps temporal values of prepared statements as sent.

    The driver drops the sign of a negative TIME and turns zero dates into NULL, so different
    results would look the same.
    """

    @staticmethod
    def _parse_binary_timestamp(packet: Any, field_type: Any = None) -> Any:
        end = packet[0] + 1
        return packet[end:], bytes(packet[:end])

    @staticmethod
    def _parse_binary_time(packet: Any) -> Any:
        end = packet[0] + 1
        return packet[end:], bytes(packet[:end])


def keep_temporal_bytes(connection: Any) -> None:
    connection._protocol.__class__ = _RawTemporal


class Session:
    """One connection that repeats what one captured client did."""

    max_statements = _MAX_STATEMENTS  # lowered when the server has room for fewer

    def __init__(self, target: Target, allow_writes: bool) -> None:
        self._target = target
        self._allow_writes = allow_writes
        self.dead = False
        self._connect()

    def _connect(self) -> None:
        self._schema = ""
        # The server binds a prepared statement to the schema in use when it was prepared.
        self._statements: OrderedDict[tuple[str, str], Any] = OrderedDict()
        # The driver refuses a server without TLS when it has to verify the certificate.
        tls: dict[str, Any] = {}
        if self._target.ssl_ca is not None:
            tls = {
                "ssl_ca": self._target.ssl_ca,
                "ssl_verify_cert": True,
                "ssl_verify_identity": True,
            }
        self._conn = MySQLConnection(
            host=self._target.host,
            port=self._target.port,
            user=self._target.user,
            password=self._target.password,
            autocommit=True,
            allow_local_infile=False,
            client_flags=[-ClientFlag.MULTI_STATEMENTS],
            **tls,
        )
        keep_temporal_bytes(self._conn)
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
            while self._statements and len(self._statements) >= self.max_statements:
                self._close_oldest()
            statement = self._statements[key] = self._prepare(sql)
        else:
            self._statements.move_to_end(key)
        if len(params) != len(statement["parameters"]):
            raise _NotSent("the statement needs another number of parameters")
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

    def _prepare(self, sql: str) -> Any:
        """Prepare, giving up statements of this session while the server has no room."""
        while True:
            try:
                return self._conn.cmd_stmt_prepare(sql.encode("utf-8", "surrogateescape"))
            except Error as error:
                if error.errno != _TOO_MANY_STATEMENTS or not self._statements:
                    raise
                self._close_oldest()

    def _close_oldest(self) -> None:
        _, oldest = self._statements.popitem(last=False)
        self._conn.cmd_stmt_close(oldest["statement_id"])

    def attempt(self, event: Event) -> tuple[int, int, list[Any]]:
        """Return error number, row count and rows. A lost connection ends the session.

        Going on with a new connection would run the rest of a transaction in autocommit, and
        without the variables, temporary tables and locks of the session.
        """
        try:
            count, rows, _ = self.run(event)
            return 0, count, rows
        except Error as error:
            number = error.errno or CLIENT_ERROR
            if number in _LOST_CONNECTION or number == CLIENT_ERROR:
                self.dead = True
            return number, 0, []
        except (_NotSent, UnicodeEncodeError):
            return CLIENT_ERROR, 0, []
        except (UnicodeError, ValueError, OSError):  # the answer was not read to its end
            self.dead = True
            return CLIENT_ERROR, 0, []

    def set_clock(self, start_us: int) -> bool:
        """Give NOW() the captured time. Return whether the server accepted it."""
        try:
            self._conn.cmd_query(f"SET TIMESTAMP={start_us // 10**6}.{start_us % 10**6:06d}")
            return True
        except (Error, OSError):  # a lost connection shows again in the statement itself
            return False

    @property
    def number(self) -> int:
        """The connection id, as KILL wants it."""
        return int(self._conn.connection_id or 0)

    def absorb_kill(self) -> None:
        """Give a KILL QUERY that came too late something else to stop than the next statement."""
        try:
            self._conn.cmd_query("DO 0")
        except (Error, OSError):
            pass

    def reconnect(self) -> None:
        self.close()
        self._connect()

    def send(self, sql: str) -> None:
        self._conn.cmd_query(sql)

    def fetch(self, sql: str) -> list[Any]:
        self._conn.cmd_query(sql)
        rows: list[Any] = self._conn.get_rows(raw=True)[0]
        return [[None if v is None else bytes(v).decode() for v in row] for row in rows]


class _Guard:
    """The statement that one session is running, as the watchdog sees it."""

    def __init__(self, session: Session, limit: float) -> None:
        self.session = session
        self._limit = limit
        # Held to finish a statement and to kill it, so a kill never reaches the next one.
        self.lock = threading.Lock()
        self.deadline: float | None = None
        self.fired = False

    def begin(self) -> None:
        with self.lock:
            self.fired = False
            self.deadline = time.perf_counter() + self._limit

    def finish(self) -> bool:
        """Return whether the statement was stopped."""
        with self.lock:
            self.deadline = None
        if self.fired and not self.session.dead:
            self.session.absorb_kill()
        return self.fired


class Watchdog:
    """Stops statements that run longer than the limit, from a connection of its own.

    The server has to stop them. A client that only gives up leaves the statement running there,
    with its locks.
    """

    def __init__(self, target: Target, limit: float) -> None:
        self._target = target
        self._limit = limit
        self._guards: dict[_Guard, None] = {}
        self._stop = threading.Event()
        self.failed = False
        self._session = self._connect()
        self._thread = threading.Thread(target=self._watch, daemon=True)
        self._thread.start()

    def _connect(self) -> Session:
        session = Session(self._target, allow_writes=True)
        # No traffic for hours is normal here.
        session.send("SET SESSION wait_timeout = 31536000")
        return session

    def guard(self, session: Session) -> _Guard:
        guard = _Guard(session, self._limit)
        self._guards[guard] = None
        return guard

    def release(self, guard: _Guard) -> None:
        self._guards.pop(guard, None)

    def close(self) -> None:
        self._stop.set()
        self._thread.join(_GRACE)
        self._session.close()

    def _watch(self) -> None:
        while not self._stop.wait(min(0.05, self._limit / 10)):
            for guard in list(self._guards):
                deadline = guard.deadline
                if deadline is None or guard.fired or time.perf_counter() < deadline:
                    continue
                with guard.lock:
                    if guard.deadline == deadline and not self._kill(guard):
                        self.failed = True
                        return

    def _kill(self, guard: _Guard) -> bool:
        for retry in (False, True):
            try:
                if retry:
                    self._session.close()
                    self._session = self._connect()
                self._session.send(f"KILL QUERY {guard.session.number}")
            except Error as error:
                if error.errno != _NO_SUCH_THREAD:
                    continue
            except OSError:
                continue
            guard.fired = True
            return True
        return False


def fingerprint(rows: list[Any], ordered: bool) -> str:
    items = [repr(row) for row in rows]
    if not ordered:
        items.sort()
    return hashlib.sha256("\n".join(items).encode("utf-8", "replace")).hexdigest()[:16]


def replay(
    capture: Capture,
    target: Target,
    *,
    allow_writes: bool,
    label: str,
    server_clock: bool = False,
    statement_timeout: float | None = None,
) -> dict[str, Any]:
    refuse_unknown_source(target, capture)
    notes = Counter(capture.notes)
    if any(not addresses(server.rpartition(":")[0]) for server in capture.servers):
        notes["source host does not resolve here, only its name was checked"] = 1
    runnable, kinds = select(capture, allow_writes, notes)

    # Not read-only: some engines fail there, before they can be named. It only reads anyway.
    control = Session(target, allow_writes=True)
    try:
        about = control.fetch("SELECT @@version, @@version_comment")[0]
        refuse_engine(" ".join(map(str, about)))
        version = about[0]
        settings = _variables(control)
        before = _status(control)
        statements = _statement_cap(control, runnable, notes)
    finally:
        control.close()
    # A write may store the time through a column default, which its text does not show.
    clocked = (
        set()
        if server_clock
        else {
            sql
            for sql in {event.sql for event in runnable}
            if (kinds[sql] == "write" or uses_clock(sql)) and not needs_previous(sql)
        }
    )
    rolled_back = _ROLLED_BACK
    if settings.get("innodb_rollback_on_timeout") == "ON":
        rolled_back |= {_LOCK_WAIT_TIMEOUT}
    outcomes, late, failures = _run_all(
        runnable,
        target,
        allow_writes,
        notes,
        clocked,
        statement_timeout,
        rolled_back,
        statements,
    )

    # From here on nothing may throw away what was measured.
    status: dict[str, int] = {}
    plans: Plans = {}
    interrupted = bool(notes[INTERRUPTED])
    if not interrupted:
        try:
            status = _counters(target, before, notes)
            _read_plans(
                target, allow_writes, runnable, kinds, plans, notes, clocked, statement_timeout
            )
        except KeyboardInterrupt:
            interrupted = True
            notes["interrupted after the replay, counters or plans are missing"] = 1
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
        group = digests.get(key)
        if group is None:  # shape() is slow, so only for the first of each
            group = digests[key] = {
                "sql": shape(event.sql),
                "kind": kinds[event.sql],
                "events": {},
                "plans": {},
            }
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
        "clock": "server" if server_clock else "captured",
        "window": capture.window,
        "statement_timeout": statement_timeout,
        "settings": settings,
        "sessions": len({event.session for event in runnable}),
        "client_late_ms": late,
        "session_failures": failures,
        "interrupted": interrupted,
        "expected": len(runnable),
        "executed": len(outcomes),
        "status": status,
        "notes": dict(+notes),
        "digests": digests,
    }


def _counters(target: Target, before: dict[str, int], notes: Counter[str]) -> dict[str, int]:
    try:
        # A new connection, because the server may have closed one that sat idle during the run.
        control = Session(target, allow_writes=False)
        try:
            after = _status(control)
        finally:
            control.close()
        return {name: after[name] - before[name] for name in before if name in after}
    except (Error, OSError):
        notes["server counters not read, connection lost after the replay"] = 1
        return {}


def _read_plans(
    target: Target,
    allow_writes: bool,
    events: list[Event],
    kinds: dict[str, str],
    plans: Plans,
    notes: Counter[str],
    clocked: set[str],
    timeout: float | None = None,
) -> None:
    try:
        # A read-only session refuses to explain a write, so this one follows allow_writes.
        explainer = Session(target, allow_writes)
        watchdog = None
        try:
            # EXPLAIN can run a subquery, or wait for a metadata lock, so it has the same limit.
            watchdog = None if timeout is None else Watchdog(target, timeout)
            guard = watchdog.guard(explainer) if watchdog else None
            notes["EXPLAIN failed"] = _explain_all(explainer, events, kinds, plans, clocked, guard)
        finally:
            if watchdog:
                watchdog.close()
            explainer.close()
    except (Error, OSError):
        notes["EXPLAIN stopped, connection lost after the replay"] = 1


def _variables(session: Session) -> dict[str, str]:
    names = ",".join(f"'{name}'" for name in _SETTINGS)
    rows = session.fetch(f"SHOW GLOBAL VARIABLES WHERE Variable_name IN ({names})")
    # Of the session, because the driver chooses it by the version of the server.
    rows += session.fetch("SHOW SESSION VARIABLES WHERE Variable_name = 'collation_connection'")
    found = {name: value or "" for name, value in rows}
    if (isolation := found.pop("tx_isolation", None)) is not None:
        found.setdefault("transaction_isolation", isolation)
    if "innodb_redo_log_capacity" in found:  # the old names are still there, and are not used
        found.pop("innodb_log_file_size", None)
        found.pop("innodb_log_files_in_group", None)
    return found


def _statement_cap(session: Session, events: list[Event], notes: Counter[str]) -> int:
    """How many prepared statements each session may keep, so that all of them fit."""
    own: dict[str, set[tuple[str, str]]] = {}
    for event in events:
        if event.prepared:
            own.setdefault(event.session, set()).add((event.schema, event.sql))
    if not own:
        return _MAX_STATEMENTS
    limit = int(session.fetch("SHOW GLOBAL VARIABLES LIKE 'max_prepared_stmt_count'")[0][1])
    used = int(session.fetch("SHOW GLOBAL STATUS LIKE 'Prepared_stmt_count'")[0][1])
    peak = peak_sessions([event for event in events if event.session in own], int(LEAD * 1e6))
    cap = max(1, min(_MAX_STATEMENTS, (limit - used) // peak))
    if cap < min(_MAX_STATEMENTS, max(map(len, own.values()))):
        notes["prepared statements kept per session, lowered for max_prepared_stmt_count"] = cap
    return cap


def _status(session: Session) -> dict[str, int]:
    names = ",".join(f"'{name}'" for name in _STATUS)
    rows = session.fetch(f"SHOW GLOBAL STATUS WHERE Variable_name IN ({names})")
    return {name: int(value) for name, value in rows}


def is_incomplete(result: dict[str, Any]) -> bool:
    return bool(
        result["session_failures"]
        or result["executed"] < result["expected"]
        or result.get("interrupted")
    )


Outcome = tuple[int, int, int, str]  # latency in microseconds, errno, rows, fingerprint
Plans = dict[int, list[dict[str, str | None]]]


def _run_all(
    events: list[Event],
    target: Target,
    allow_writes: bool,
    notes: Counter[str] | None = None,
    clocked: set[str] | frozenset[str] = frozenset(),
    timeout: float | None = None,
    rolled_back: frozenset[int] = _ROLLED_BACK,
    statements: int = _MAX_STATEMENTS,
) -> tuple[dict[int, Outcome], dict[str, float], int]:
    by_session: dict[str, list[Event]] = {}
    for event in events:
        by_session.setdefault(event.session, []).append(event)
    outcomes: dict[int, Outcome] = {}
    late: list[float] = []
    behind: list[float] = []
    # Done before the clock starts, so that it does not compete with the measured statements.
    checks = {
        sql: (comparable_result(sql), is_ordered(sql), uses_clock(sql), sets_clock(sql))
        for sql in {event.sql for event in events}
    }
    refused: list[int] = []
    failures: list[str] = []
    guards: list[_Guard] = []  # of the open sessions, to know what is running
    skipped: list[int] = []
    stop = threading.Event()
    begun: list[tuple[float, float]] = []  # clock and CPU time at the first statement
    watchdog = None if timeout is None else Watchdog(target, timeout)
    origin = time.perf_counter() + LEAD - events[0].start_us / 1e6

    def work(own: list[Event]) -> None:
        try:
            session = Session(target, allow_writes)
        except Exception as error:
            failures.append(f"session not opened: {_cause(error)}")
            return
        session.max_statements = statements
        own_clock = False  # the captured client chose its own time, so leave it alone
        guard = watchdog.guard(session) if watchdog else _Guard(session, math.inf)
        guards.append(guard)
        units: list[tuple[int, bool, Event]] = []
        lost: set[int] = set()  # indexes of what the server has already rolled back
        try:
            for index, event in enumerate(own):
                if index in lost:
                    skipped.append(event.id)
                    continue
                comparable, ordered, timed, sets = checks[event.sql]
                steady = own_clock
                if event.sql in clocked and not own_clock:
                    # Before the wait, so that it takes no time from the statement.
                    steady = session.set_clock(event.start_us)
                    if not steady:
                        refused.append(event.id)
                wait = origin + event.start_us / 1e6 - time.perf_counter()
                if wait > 0:
                    time.sleep(wait)
                    # Waking up late is the replay client's fault, not the server's.
                    late.append(time.perf_counter() - origin - event.start_us / 1e6)
                if stop.is_set():
                    return
                if not begun:
                    begun.append((time.perf_counter(), time.process_time()))
                guard.begin()
                begin = time.perf_counter()
                behind.append(max(0.0, begin - origin - event.start_us / 1e6))
                errno, count, rows = session.attempt(event)
                spent = int((time.perf_counter() - begin) * 1e6)
                # The answer does not tell: a stopped SLEEP() returns a row and no error.
                if guard.finish() and not session.dead:
                    errno, count, rows = TIMED_OUT, 0, []
                if sets is not None and not errno:
                    own_clock = sets
                same = comparable and (steady or not timed)
                digest = fingerprint(rows, ordered) if same and not errno else ""
                outcomes[event.id] = (spent, errno, count, digest)
                if session.dead:
                    cause = "client error" if errno == CLIENT_ERROR else f"error {errno}"
                    failures.append(f"session stopped: connection lost, {cause}")
                    return
                if errno in rolled_back and errno != event.errno:
                    units = units or list(_units(own))
                    lost |= _rest_of_transaction(units, index)
        except Exception as error:  # a thread must never disappear without being counted
            failures.append(f"session stopped: {_cause(error)}")
        finally:
            if watchdog:
                watchdog.release(guard)
            session.close()

    threads: list[threading.Thread] = []
    try:
        for own in sorted(by_session.values(), key=lambda items: items[0].start_us):
            wait = origin + own[0].start_us / 1e6 - LEAD - time.perf_counter()
            if wait > 0:
                time.sleep(wait)
            thread = threading.Thread(target=work, args=(own,), daemon=True)
            thread.start()
            threads.append(thread)
        for thread in threads:
            thread.join()
    except KeyboardInterrupt:
        stop.set()
        limit = time.perf_counter() + _GRACE
        for thread in threads:
            thread.join(max(0.0, limit - time.perf_counter()))
        failures.append("interrupted")
        if notes is not None:
            notes[INTERRUPTED] = 1
        # Copies first, so that what is stopped now is not counted as measured.
        outcomes, failures = dict(outcomes), list(failures)
        _stop_running(target, list(guards), Counter() if notes is None else notes)
    if watchdog:
        watchdog.close()
        if watchdog.failed:
            failures.append("timeout connection lost")
            if notes is not None:
                notes[WATCHDOG_LOST] = 1
    if notes is not None and refused:
        notes["captured time not set, the server clock was used"] = len(refused)
    if notes is not None:
        if skipped:
            notes[ROLLED_BACK_NOTE] = len(skipped)
        notes.update(reason for reason in list(failures) if reason.startswith("session "))
    # Copies, because a statement that outlived the grace time may still add its result.
    outcomes, late, behind = dict(outcomes), list(late), list(behind)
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


def _cause(error: Exception) -> str:
    """Without the message, which can hold values."""
    if isinstance(error, Error) and error.errno:
        return f"error {error.errno}"
    return type(error).__name__


def _rest_of_transaction(units: list[tuple[int, bool, Event]], index: int) -> set[int]:
    """The statements that would run in autocommit after the rollback of `units[index]`.

    SET still runs, because a rollback does not undo it. So does the COMMIT or ROLLBACK at the end,
    which does nothing now, or opens the next transaction with AND CHAIN. XA statements run too: the
    server keeps the XA transaction, and without `XA END` the session cannot leave it.
    """
    began, inside, _ = units[index]
    rest: set[int] = set()
    if not inside:
        return rest
    for later in range(index + 1, len(units)):
        start, inside, event = units[later]
        text = _mask(event.sql, ())[0]
        if not inside or start != began or _END.match(text):
            break
        if not re.match(r"(set|xa)\b", text, re.I):
            rest.add(later)
    return rest


def _stop_running(target: Target, guards: list[_Guard], notes: Counter[str]) -> None:
    """After Ctrl-C, stop on the server what still runs on the connections of this process."""
    busy = [guard for guard in guards if guard.deadline is not None]
    if not busy:
        return
    control = None
    try:
        control = Session(target, allow_writes=True)
    except Exception:  # reported below, with the connections that are left
        pass
    stopped, left = 0, []
    for guard in busy:
        with guard.lock:  # so that the kill cannot reach a later statement
            if guard.deadline is None:
                continue
            number = getattr(guard.session, "number", "unknown")
            try:
                if control is None:
                    raise OSError
                control.send(f"KILL QUERY {number}")
                guard.fired = True
                stopped += 1
            except Exception as error:
                if getattr(error, "errno", None) != _NO_SUCH_THREAD:
                    left.append(str(number))
    if control is not None:
        control.close()
    if stopped:
        notes["statements stopped on the target after the interrupt"] = stopped
    if left:
        notes[f"still running on the target, kill these connections: {', '.join(left)}"] = 1


def _explain_all(
    session: Session,
    events: list[Event],
    kinds: dict[str, str],
    plans: Plans,
    clocked: set[str],
    guard: _Guard | None = None,
) -> int:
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
            if event.sql in clocked:
                session.set_clock(event.start_us)
            plan = _explain(session, event, guard)
            if plan is None:
                failed += 1
            elif plan:
                plans[event.id] = plan
    return failed


_EXPLAINABLE = ("select", "with", "update", "delete", "insert", "replace", "(")


def _explain(
    session: Session, event: Event, guard: _Guard | None = None
) -> list[dict[str, str | None]] | None:
    """Return the plan, nothing for statements without one, or None when EXPLAIN fails."""
    plan = None
    if guard:
        guard.begin()
    try:
        plan = explain(session, event)
    except (Error, UnicodeError, ValueError):
        pass
    finally:
        stopped = guard is not None and guard.finish()
    if plan is None or stopped:  # a new connection also drops the open transaction
        session.reconnect()
        return None
    return plan


def explain(session: Session, event: Event) -> list[dict[str, str | None]]:
    if not shape(event.sql).lower().startswith(_EXPLAINABLE):
        return []
    # EXPLAIN can run a stored function that writes, so undo it.
    session.send("START TRANSACTION")
    _, rows, names = session.run(event, prefix="EXPLAIN FORMAT=TRADITIONAL ")
    session.send("ROLLBACK")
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
