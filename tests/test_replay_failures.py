from mysql.connector.errors import OperationalError

from mysql_upgrade_replay import replay as module
from mysql_upgrade_replay.capture import Event
from mysql_upgrade_replay.replay import Session, Target, _run_all, is_incomplete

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
