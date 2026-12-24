"""Fixes in the replay: rolled back transactions, stopping, limits and what is reported."""

import json
import os
import signal
import threading

import pytest
from mysql.connector.constants import ClientFlag
from mysql.connector.errors import OperationalError, ProgrammingError

from replaysql import replay as module
from replaysql.capture import Capture, Event
from replaysql.cli import _incomplete, _interruptible, main
from replaysql.replay import (
    Session,
    Target,
    TargetRefused,
    _run_all,
    is_incomplete,
    refuse_engine,
    replay,
)

TARGET = Target("127.0.0.1", 1, "u", "p")
SOURCE = {"db.invalid:3306"}


def capture_of(*statements, session="s", prepared=False):
    return [
        Event(i, session, i, 1, "t", "d", sql, prepared, (), 0, None)
        for i, sql in enumerate(statements)
    ]


class Fake:
    """A server that records what is sent. `errors` gives an error number by statement."""

    errors: dict = {}
    settings: list = []
    sent: list = []
    number, dead = 7, False

    def __init__(self, target=None, allow_writes=False):
        pass

    def fetch(self, sql):
        if "@@version" in sql:
            return [["8.4", "x"]]
        if "VARIABLES" in sql:
            return [list(row) for row in self.settings]
        return []

    def set_clock(self, start_us):
        return True

    def attempt(self, event):
        self.sent.append(event.sql)
        return self.errors.get(event.sql, 0), 0, []

    def run(self, event, prefix=""):
        return 0, [], []

    def send(self, sql):
        self.sent.append(sql)

    def reconnect(self):
        pass

    def close(self):
        pass


@pytest.fixture
def server(monkeypatch):
    monkeypatch.setattr(Fake, "errors", {})
    monkeypatch.setattr(Fake, "settings", [])
    monkeypatch.setattr(Fake, "sent", [])
    monkeypatch.setattr(module, "Session", Fake)
    monkeypatch.setattr(module, "LEAD", 0.0)
    return Fake


def run(statements, **options):
    return replay(Capture(capture_of(*statements), SOURCE), TARGET, label="a", **options)


# Writes and administrative statements


def test_writes_and_administrative_statements_are_not_sent(server):
    statements = [
        "select 1",
        "set @a=1",
        "insert into a values (1)",
        "set global max_connections=1",
    ]
    result = run(statements, allow_writes=False)
    assert [sql for sql in server.sent if not sql.startswith(("EXPLAIN", "START", "ROLL"))] == [
        "select 1",
        "set @a=1",
    ]
    assert result["expected"] == 2
    assert result["notes"]["skipped: write, not allowed"] == 1
    assert result["notes"]["skipped: administrative"] == 1
    server.sent.clear()
    run(statements, allow_writes=True)
    assert "insert into a values (1)" in server.sent
    assert "set global max_connections=1" not in server.sent
    with pytest.raises(ValueError, match="nothing to replay"):
        run(["insert into a values (1)"], allow_writes=False)


# How a session is opened


@pytest.mark.parametrize("allow_writes", [False, True])
def test_how_a_session_is_opened(monkeypatch, allow_writes):
    options, sent = {}, []

    class Connection:
        def __init__(self, **given):
            options.update(given)

        def cmd_query(self, sql):
            sent.append(sql)

    monkeypatch.setattr(module, "MySQLConnection", Connection)
    monkeypatch.setattr(module, "keep_temporal_bytes", lambda connection: None)
    Session(TARGET, allow_writes)
    assert options["allow_local_infile"] is False
    assert options["client_flags"] == [-ClientFlag.MULTI_STATEMENTS]
    assert ("SET SESSION TRANSACTION READ ONLY" in sent) is not allow_writes


# EXPLAIN


class Explained(Fake):
    def __init__(self, error=None):
        self.log, self.error = [], error

    def send(self, sql):
        self.log.append(sql)

    def run(self, event, prefix=""):
        self.log.append(prefix + event.sql)
        if self.error:
            raise self.error
        return 0, [], []

    def reconnect(self):
        self.log.append("reconnect")


def test_explain_is_rolled_back():
    session = Explained()
    module.explain(session, capture_of("select f()")[0])
    assert session.log == [
        "START TRANSACTION",
        "EXPLAIN FORMAT=TRADITIONAL select f()",
        "ROLLBACK",
    ]
    assert module.explain(Explained(), capture_of("set @a=1")[0]) == []
    failing = Explained(ProgrammingError(errno=1146))
    assert module._explain(failing, capture_of("select 1")[0]) is None
    assert failing.log[-1] == "reconnect"


def test_explain_has_the_statement_timeout(monkeypatch):
    killed = threading.Event()
    sent = []

    class Slow(Fake):
        def send(self, sql):
            sent.append(sql)
            if sql.startswith("KILL"):
                killed.set()

        def run(self, event, prefix=""):
            killed.wait(2)  # a subquery in the FROM clause runs during EXPLAIN
            return 0, [], []

        def absorb_kill(self):
            pass

    monkeypatch.setattr(module, "Session", Slow)
    events = capture_of("select sleep(4)")
    notes = module.Counter()
    module._read_plans(TARGET, False, events, {events[0].sql: "read"}, {}, notes, set(), 0.05)
    assert "KILL QUERY 7" in sent
    assert notes["EXPLAIN failed"] == 1


# A transaction that the server rolled back

TRANSACTION = [
    "begin",
    "update a set v=1",
    "update b set v=1",
    "set @x=1",
    "insert into m values (1)",
    "rollback",
    "insert into n values (1)",
]


@pytest.mark.parametrize(
    ("errno", "settings", "skips"),
    [
        (1213, [], True),
        (1205, [], False),
        (1205, [["innodb_rollback_on_timeout", "ON"]], True),
    ],
)
def test_nothing_of_a_rolled_back_transaction_runs_in_autocommit(server, errno, settings, skips):
    server.errors["update a set v=1"] = errno
    server.settings.extend(settings)
    result = run(TRANSACTION, allow_writes=True)
    ran = [sql for sql in server.sent if sql in TRANSACTION]
    skipped = ["update b set v=1", "insert into m values (1)"] if skips else []
    assert ran[: len(TRANSACTION) - len(skipped)] == [s for s in TRANSACTION if s not in skipped]
    assert result["notes"].get("not run, the target had rolled their transaction back", 0) == len(
        skipped
    )
    assert is_incomplete(result) is skips


def test_a_deadlock_with_autocommit_off(server):
    statements = ["set autocommit=0", "update a set v=1", "update b set v=1", "commit", "select 1"]
    server.errors["update a set v=1"] = 1213
    run(statements, allow_writes=True)
    ran = [sql for sql in server.sent if sql in statements]
    assert ran[:4] == ["set autocommit=0", "update a set v=1", "commit", "select 1"]


def test_a_deadlock_inside_xa_still_leaves_the_xa_transaction(server):
    statements = [
        "xa start 'x'",
        "update a set v=1",
        "update b set v=1",
        "xa end 'x'",
        "xa prepare 'x'",
        "xa commit 'x'",
        "begin",
    ]
    server.errors.update({"update a set v=1": 1213, "xa end 'x'": 1614})
    run(statements, allow_writes=True)
    ran = [sql for sql in server.sent if sql in statements]
    assert ran == [sql for sql in statements if sql != "update b set v=1"]


def test_a_deadlock_of_the_capture_changes_nothing(server):
    events = capture_of("begin", "update a set v=1", "select 1")
    events[1] = Event(1, "s", 1, 1, "t", "d", events[1].sql, False, (), 1213, None)
    server.errors["update a set v=1"] = 1213
    outcomes, _, failures = _run_all(events, TARGET, True)
    assert len(outcomes) == 3 and failures == 0


# Why a replay is incomplete


@pytest.mark.parametrize(
    ("errno", "hint"),
    [(1040, "max_connections"), (1226, "max_user_connections"), (1045, None)],
)
def test_the_reason_of_a_refused_session_is_shown(
    server, monkeypatch, tmp_path, capsys, errno, hint
):
    made = []

    class Refused(Fake):
        def __init__(self, *_, **__):
            made.append(1)
            if len(made) == 2:  # the first one reads the settings
                raise OperationalError(errno=errno, msg="secret value")

    monkeypatch.setattr(module, "Session", Refused)
    assert cli(monkeypatch, tmp_path) == 2
    err = capsys.readouterr().err
    assert f"session not opened: error {errno} x 1" in err and "secret" not in err
    assert (f"check {hint}" in err) if hint else ("check max" not in err)


def test_a_lost_connection_does_not_blame_max_connections(server, monkeypatch, tmp_path, capsys):
    class Lost(Fake):
        def attempt(self, event):
            self.dead = True
            return 2013, 0, []

    monkeypatch.setattr(module, "Session", Lost)
    assert cli(monkeypatch, tmp_path) == 2
    err = capsys.readouterr().err
    assert "connection lost, error 2013" in err and "max_connections" not in err


def cli(monkeypatch, tmp_path, *statements, writes=False):
    log = tmp_path / "x.json"
    lines = [
        {"event": "COM_QUERY", "thread_id": 1, "starttime_timestamp_us": i, "query": sql}
        | {"server": "db.invalid:3306"}
        for i, sql in enumerate(statements or ["select 1"])
    ]
    log.write_text("".join(json.dumps(line) + "\n" for line in lines))
    monkeypatch.setenv("REPLAYSQL_PASSWORD", "x")
    output = str(tmp_path / "out.json")
    flags = ["--allow-writes"] if writes else []
    return main(["replay", str(log), "--host", "h", "--user", "u", "-o", output, *flags])


def test_failed_statements_are_counted(server, monkeypatch, tmp_path, capsys):
    server.errors.update({"select 1": 1146, "select 2": 1146})
    assert cli(monkeypatch, tmp_path, "select 1", "select 2", "select 3") == 0
    out = capsys.readouterr().out
    assert "new errors: 2 (1146 x 2)" in out and "every read and write" not in out


def test_a_replay_where_everything_failed_points_to_check(server, monkeypatch, tmp_path, capsys):
    server.errors["select 1"] = 1146
    assert cli(monkeypatch, tmp_path) == 0
    assert "every read and write failed, run `replaysql check`" in capsys.readouterr().out


def test_skipped_statements_are_the_reason_shown(server, monkeypatch, tmp_path, capsys):
    server.errors["update a set v=1"] = 1213
    monkeypatch.setattr(module, "_read_plans", lambda *_: None)
    lines = ("begin", "update a set v=1", "select 1", "commit")
    assert cli(monkeypatch, tmp_path, *lines, writes=True) == 2
    err = capsys.readouterr().err
    assert "had rolled their transaction back x 1" in err and "sessions failed" not in err


@pytest.mark.parametrize("marker", [module.INTERRUPTED, module.WATCHDOG_LOST])
def test_a_marker_is_not_counted_as_a_session(marker):
    result = {"executed": 1, "expected": 2, "session_failures": 1, "notes": {marker: 1}}
    assert "sessions failed" not in _incomplete(result)


def test_a_signal_after_ctrl_c_is_ignored(default_signals):
    old = signal.signal(signal.SIGTERM, signal.SIG_DFL)
    try:
        with _interruptible():
            with pytest.raises(KeyboardInterrupt):
                signal.raise_signal(signal.SIGINT)
            try:
                signal.raise_signal(signal.SIGTERM)
            except KeyboardInterrupt:  # it would end the whole test run
                pytest.fail("the signal interrupted again")
        assert signal.getsignal(signal.SIGINT) is signal.default_int_handler
    finally:
        signal.signal(signal.SIGTERM, old)


# Stopping


def test_an_interrupt_after_the_run_makes_the_replay_incomplete(server, monkeypatch):
    def interrupted(*_):
        raise KeyboardInterrupt

    monkeypatch.setattr(module, "_read_plans", interrupted)
    result = run(["select 1"], allow_writes=False)
    assert result["executed"] == result["expected"] and result["session_failures"] == 0
    assert result["interrupted"] and is_incomplete(result)


@pytest.fixture
def default_signals():
    old = signal.signal(signal.SIGINT, signal.default_int_handler)
    yield
    signal.signal(signal.SIGINT, old)


def test_what_still_runs_after_ctrl_c_is_killed(monkeypatch, default_signals):
    killed = threading.Event()
    sent = []

    class Stuck(Fake):
        def send(self, sql):
            sent.append(sql)
            killed.set()

        def attempt(self, event):
            os.kill(os.getpid(), signal.SIGINT)
            killed.wait(3)
            return 1317, 0, []

        def absorb_kill(self):
            pass

    monkeypatch.setattr(module, "Session", Stuck)
    monkeypatch.setattr(module, "_GRACE", 0.1)
    notes = module.Counter()
    outcomes, _, _ = _run_all(capture_of("select 1"), TARGET, False, notes)
    assert sent == ["KILL QUERY 7"]
    assert outcomes == {}  # what the kill stopped is not a measurement
    assert notes["statements stopped on the target after the interrupt"] == 1


@pytest.mark.skipif(not hasattr(signal, "SIGHUP"), reason="POSIX only")
@pytest.mark.parametrize("name", ["SIGTERM", "SIGHUP"])
def test_a_signal_keeps_what_was_measured(server, monkeypatch, tmp_path, default_signals, name):
    number = getattr(signal, name)

    class Signalled(Fake):
        def attempt(self, event):
            if event.id == 1:
                os.kill(os.getpid(), number)
                os.kill(os.getpid(), number)  # a second one must not lose the file
                threading.Event().wait(0.3)
            return 0, 0, []

    def unhandled(*_):
        raise AssertionError("no handler was installed")

    monkeypatch.setattr(module, "Session", Signalled)
    monkeypatch.setattr(module, "_GRACE", 0.05)
    old = signal.signal(number, unhandled)
    try:
        assert cli(monkeypatch, tmp_path, "select 1", "select 2", "select 3") == 2
        assert signal.getsignal(number) is unhandled
    finally:
        signal.signal(number, old)
    assert json.loads((tmp_path / "out.json").read_text())["interrupted"]


# Targets and settings


def test_mariadb_is_refused():
    with pytest.raises(TargetRefused, match="MariaDB"):
        refuse_engine("11.4.14-MariaDB-ubu2404 mariadb.org binary distribution")


def settings(rows):
    class One:
        def fetch(self, sql):
            return [] if "SESSION" in sql else [list(row) for row in rows]

    return module._variables(One())


def test_settings_under_old_and_new_names():
    old = settings(
        [
            ["tx_isolation", "READ-COMMITTED"],
            ["innodb_log_file_size", "50331648"],
            ["query_cache_type", "ON"],
        ]
    )
    assert old == {
        "transaction_isolation": "READ-COMMITTED",
        "innodb_log_file_size": "50331648",
        "query_cache_type": "ON",
    }
    new = settings(
        [
            ["transaction_isolation", "REPEATABLE-READ"],
            ["innodb_redo_log_capacity", "104857600"],
            ["innodb_log_file_size", "50331648"],
            ["innodb_log_files_in_group", "2"],
        ]
    )
    assert set(new) == {"transaction_isolation", "innodb_redo_log_capacity"}
    assert {"query_cache_size", "innodb_log_files_in_group"} <= set(module._SETTINGS)


def test_the_session_collation_is_recorded(server):
    class One:
        def fetch(self, sql):
            if "collation_connection" in sql:
                return [["collation_connection", "utf8mb4_general_ci"]]
            return []

    assert module._variables(One()) == {"collation_connection": "utf8mb4_general_ci"}


# Cost


def test_shape_runs_once_for_each_statement(server, monkeypatch):
    calls = []
    monkeypatch.setattr(module, "_read_plans", lambda *_: None)
    monkeypatch.setattr(module, "shape", lambda sql: calls.append(sql) or sql)
    run(["select 1"] * 20, allow_writes=False)
    assert len(calls) == 1


# Prepared statements


class Limited:
    """A server with room for `room` prepared statements."""

    def __init__(self, room):
        self.room, self.open, self.made = room, set(), 0

    def cmd_stmt_prepare(self, sql):
        if len(self.open) >= self.room:
            raise ProgrammingError(errno=1461)
        self.made += 1
        self.open.add(self.made)
        return {"statement_id": self.made, "parameters": []}

    def cmd_stmt_close(self, number):
        self.open.discard(number)

    def cmd_stmt_execute(self, number, params, parameters):
        return {"affected_rows": 0}


def test_a_full_server_gets_room_from_the_session(monkeypatch):
    connection = Limited(2)

    def connect(self):
        self._schema, self._statements, self._conn = "t", module.OrderedDict(), connection

    monkeypatch.setattr(Session, "_connect", connect)
    session = Session(TARGET, False)
    for event in capture_of("select 1", "select 2", "select 3", prepared=True):
        assert session.attempt(event)[0] == 0
    assert len(connection.open) == 2


def test_the_cache_is_sized_for_all_sessions():
    events = [
        Event(i * 1000 + j, f"s{i}", j, 100, "t", "d", f"select {j}", True, (), 0, None)
        for i in range(4)
        for j in range(50)
    ]

    class One:
        def fetch(self, sql):
            return [["max_prepared_stmt_count", "100"]] if "VARIABLES" in sql else [["x", "20"]]

    notes = module.Counter()
    assert module._statement_cap(One(), events, notes) == 20  # 80 free, 4 sessions
    assert list(notes.values()) == [20]
