import json

import pytest
from mysql.connector.errors import OperationalError

from replaysql import replay as module
from replaysql.capture import Capture, Event
from replaysql.cli import main
from replaysql.replay import Session, Target, _run_all, is_incomplete, replay

TARGET = Target("127.0.0.1", 1, "u", "p")


def events(count):
    return [Event(i, "s", i, 1, "", "d", "select 1", False, (), 0, None) for i in range(count)]


def test_lost_connection_keeps_the_error_and_ends_the_session(monkeypatch):
    connects = []

    def connect(self):
        connects.append(1)
        if len(connects) > 1:
            raise OperationalError(errno=2003)

    def run(self, event, prefix=""):
        raise OperationalError(errno=2013)

    monkeypatch.setattr(Session, "_connect", connect)
    monkeypatch.setattr(Session, "run", run)
    monkeypatch.setattr(Session, "close", lambda self: None)
    outcomes, _, failures = _run_all(events(3), TARGET, False)
    assert [outcome[1] for outcome in outcomes.values()] == [2013]
    assert failures == 1


def test_unexpected_exception_is_counted(monkeypatch):
    def broken(target, allow_writes):
        raise RuntimeError

    monkeypatch.setattr(module, "Session", broken)
    outcomes, _, failures = _run_all(events(2), TARGET, False)
    assert (outcomes, failures) == ({}, 1)


def test_incomplete():
    full = {"session_failures": 0, "executed": 2, "expected": 2}
    assert not is_incomplete(full)
    assert is_incomplete({**full, "executed": 1})
    assert is_incomplete({**full, "session_failures": 1})


class Connection:
    """Answers prepared statements with the schema they were prepared in."""

    def __init__(self, rows=(), error=None):
        self.schema, self.rows, self.error = "", list(rows), error
        self.closed = []

    def cmd_init_db(self, name):
        self.schema = name

    def cmd_stmt_prepare(self, sql):
        return {"statement_id": self.schema, "parameters": []}

    def cmd_stmt_close(self, number):
        self.closed.append(number)

    def cmd_stmt_execute(self, number, params, parameters):
        self.rows = [(number,)] if self.error is None else self.rows
        return ({}, [("v",)], {})

    def get_row(self, binary, columns):
        if self.rows:
            return self.rows.pop(0), None
        if self.error:
            raise self.error
        return None, {}

    def get_rows(self, binary, columns):
        rows, self.rows = self.rows, []
        return rows, {}


def session(monkeypatch, connection):
    def connect(self):
        self._schema, self._statements, self._conn = "", module.OrderedDict(), connection

    monkeypatch.setattr(Session, "_connect", connect)
    return Session(TARGET, False)


def prepared(schema):
    return Event(0, "s", 0, 1, schema, "d", "select v from t", True, (), 0, None)


def test_a_prepared_statement_is_not_reused_in_another_schema(monkeypatch):
    one = session(monkeypatch, Connection())
    assert [one.run(prepared(name))[1] for name in ("a", "b", "a")] == [
        [("a",)],
        [("b",)],
        [("a",)],
    ]


def test_an_error_after_the_first_row_is_kept(monkeypatch):
    broken = Connection([(1,), (2,)], OperationalError(errno=3024))
    assert session(monkeypatch, broken).attempt(prepared("a")) == (3024, 0, [])


@pytest.mark.parametrize("lost_after", [1, 2])
def test_a_connection_lost_after_the_run_keeps_the_measurements(monkeypatch, lost_after):
    """Connections: 1 before the run, then the counters, then EXPLAIN."""
    made = []

    class Fake:
        dead = False

        def __init__(self, target, allow_writes):
            made.append(1)
            if len(made) > lost_after:
                raise OperationalError(errno=2003)

        def close(self):
            pass

        def fetch(self, sql):
            if len(made) > 1 and lost_after == 1:
                raise OperationalError(errno=4031)
            return [["8.4"]] if "version" in sql else [["Innodb_rows_read", "1"]]

    measured = ({0: (5, 0, 1, "")}, {"p95": 0.0, "max": 0.0}, 0)
    monkeypatch.setattr(module, "Session", Fake)
    monkeypatch.setattr(module, "_run_all", lambda *_: measured)
    capture = Capture(events(1), {"db.invalid:3306"})
    result = replay(capture, TARGET, allow_writes=False, label="a")
    assert result["executed"] == 1
    assert any("connection lost after the replay" in note for note in result["notes"])


def test_output_is_checked_before_the_replay(monkeypatch, tmp_path, capsys):
    log = tmp_path / "x.json"
    entry = {"event": "COM_QUERY", "thread_id": 1, "starttime_timestamp_us": 1, "query": "select 1"}
    log.write_text(json.dumps(entry | {"server": "db.invalid:3306"}) + "\n")
    called = []
    monkeypatch.setenv("REPLAYSQL_PASSWORD", "x")
    monkeypatch.setattr("replaysql.cli.replay", lambda *_, **__: called.append(1))
    command = ["replay", str(log), "--host", "h", "--user", "u", "-o"]
    assert main([*command, str(tmp_path / "missing" / "a.json")]) == 2
    assert not called


def test_a_client_that_cannot_keep_up_is_measured(monkeypatch):
    class Slow:
        dead = False

        def __init__(self, *_):
            pass

        def close(self):
            pass

        def attempt(self, event):
            module.time.sleep(0.01)
            return 0, 0, []

    monkeypatch.setattr(module, "Session", Slow)
    _, late, _ = _run_all(events(10), TARGET, False)
    assert late["behind_p95"] >= 50 and late["cpu"] < 0.8
