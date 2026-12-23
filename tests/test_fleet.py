"""Verified TLS, --statement-timeout, check and the JSON report."""

import json
import threading
import time

import pytest
from mysql.connector.errors import OperationalError, ProgrammingError
from test_compare import FAST, runs, side
from test_replay_failures import TARGET, events

from replaysql import check as check_module
from replaysql import replay as module
from replaysql.capture import Capture, Event
from replaysql.check import FAIL, OK, WARN, check
from replaysql.cli import main
from replaysql.compare import compare, render
from replaysql.replay import TIMED_OUT, Session, Target, _run_all


@pytest.fixture
def options(monkeypatch):
    seen = {}

    class Connection:
        def __init__(self, **given):
            seen.update(given)

        def cmd_query(self, sql):
            pass

    monkeypatch.setattr(module, "MySQLConnection", Connection)
    monkeypatch.setattr(module, "keep_temporal_bytes", lambda connection: None)
    return seen


def test_a_ca_turns_on_both_checks(options):
    Session(Target("h", 1, "u", "p", "ca.pem"), False)
    assert options["ssl_ca"] == "ca.pem"
    assert options["ssl_verify_cert"] is True and options["ssl_verify_identity"] is True


def test_without_a_ca_the_driver_decides(options):
    Session(TARGET, False)
    assert not any(name.startswith("ssl") for name in options)


class Server:
    """Sessions that wait until the watchdog kills them."""

    def __init__(self, slow, kill_error=None):
        self.slow, self.kill_error = slow, kill_error
        self.killed, self.absorbed = [], []
        self.waiting = threading.Event()

    def session(self, target, allow_writes):
        server = self

        class One:
            number, dead = 7, False

            def send(self, sql):
                if sql.startswith("KILL"):
                    if server.kill_error:
                        raise server.kill_error
                    server.killed.append(sql)
                    server.waiting.set()

            def absorb_kill(self):
                server.absorbed.append(1)

            def attempt(self, event):
                if event.id in server.slow:
                    server.waiting.wait(0.5)
                    server.waiting.clear()
                return 0, 1, [("1",)]

            def close(self):
                pass

        return One()


def test_only_the_slow_statement_is_stopped(monkeypatch):
    server = Server({1})
    monkeypatch.setattr(module, "Session", server.session)
    outcomes, _, failures = _run_all(events(3), TARGET, False, None, frozenset(), 0.05)
    # The answer of the stopped statement had no error, like SLEEP().
    assert [outcomes[i][1] for i in range(3)] == [0, TIMED_OUT, 0]
    assert outcomes[1][2] == 0
    assert server.killed == ["KILL QUERY 7"] and server.absorbed == [1] and failures == 0


def test_no_limit_means_no_watchdog(monkeypatch):
    server = Server(set())
    monkeypatch.setattr(module, "Session", server.session)
    monkeypatch.setattr(module, "Watchdog", None)
    assert _run_all(events(2), TARGET, False)[2] == 0


def test_a_lost_watchdog_makes_the_replay_incomplete(monkeypatch):
    server = Server({1}, OperationalError(errno=2013))
    monkeypatch.setattr(module, "Session", server.session)
    notes = module.Counter()
    _, _, failures = _run_all(events(3), TARGET, False, notes, frozenset(), 0.05)
    assert failures == 1
    assert notes["--statement-timeout stopped working, its connection was lost"] == 1


def test_a_kill_never_starts_after_the_statement_was_finished():
    class One:
        number, dead = 7, False

        def absorb_kill(self):
            pass

    guard = module._Guard(One(), 0.0)
    guard.begin()
    deadline = guard.deadline
    with guard.lock:  # the watchdog is about to look
        thread = threading.Thread(target=guard.finish)
        thread.start()
        time.sleep(0.02)
        assert guard.deadline == deadline and thread.is_alive()
    thread.join()
    assert guard.deadline is None


@pytest.mark.parametrize("value", ["0", "-1", "nan", "inf", "x"])
def test_a_bad_timeout(value, capsys):
    with pytest.raises(SystemExit):
        main(["replay", "x", "--host", "h", "--user", "u", "-o", "o", "--statement-timeout", value])
    assert "--statement-timeout" in capsys.readouterr().err


def test_a_timeout_has_a_name_in_the_report():
    slow = {str(i): [9000, TIMED_OUT, 0, "", 0] for i in range(5)}
    base, new = side(FAST, statement_timeout=2.5), side(slow, statement_timeout=2.5)
    text = render(base, new, compare(base, new))
    assert "timeout (5x)" in text and "stopped after 2.5 s" in text


def files(tmp_path, *sides):
    paths = []
    for i, one in enumerate(sides):
        paths.append(tmp_path / f"{i}.json")
        paths[-1].write_text(json.dumps(one))
    return [str(path) for path in paths]


def test_different_timeouts_are_refused(tmp_path, capsys):
    paths = files(tmp_path, side(FAST), side(FAST, statement_timeout=1.0))
    assert main(["compare", *paths]) == 2
    assert "--statement-timeout" in capsys.readouterr().err


@pytest.mark.parametrize(
    ("new", "name", "code"),
    [
        (side(FAST, label="n"), "no_regression", 0),
        (side(runs(9), label="n"), "regression", 1),
        (side(FAST, executed=0), "incomplete", 2),
    ],
)
def test_json_agrees_with_the_exit_code(tmp_path, capsys, new, name, code):
    assert main(["compare", *files(tmp_path, side(FAST), new), "--json"]) == code
    data = json.loads(capsys.readouterr().out)
    assert (data["schema_version"], data["verdict"], data["exit_code"]) == (1, name, code)
    assert data["limits"] == {"ratio": 2.0, "min_ms": 1.0, "min_count": 5}


def test_json_finding(tmp_path, capsys):
    ids = []
    for digest in ("d", "other"):
        base, new = side(FAST), side(runs(9), key=None)
        for one in (base, new):
            one["digests"] = {f"t|{digest}": one["digests"]["t|d"]}
        main(["compare", *files(tmp_path, base, new), "--json"])
        [finding] = json.loads(capsys.readouterr().out)["findings"]
        ids.append(finding["id"])
    assert finding["schema"] == "t" and finding["regression"] is True
    assert finding["tags"] == ["slower", "plan_changed"]
    assert finding["median_ms"] == [0.1, 9.0]
    assert finding["plans"]["base"] != finding["plans"]["new"]
    # Both logs name a statement in their own way, so the id must not depend on that.
    assert ids[0] == ids[1]


ANSWERS = {
    "SELECT @@version": [["8.4.13", "MySQL", "10", "0", "0", "0"]],
    "SHOW SESSION STATUS": [["Ssl_cipher", "TLS_X"]],
    "SHOW GLOBAL STATUS": [["Threads_connected", "3"]],
    "SHOW GRANTS": [["GRANT SELECT ON `t`.* TO `u`@`%`"]],
}


@pytest.fixture
def target(monkeypatch):
    """Runs check() on a server with these answers. `broken` gives errors by statement."""

    def go(statements, broken=None, writes=False, timeout=None, ca=None, **changed):
        answers = {**ANSWERS, **{key.replace("_", " "): rows for key, rows in changed.items()}}

        class One:
            def __init__(self, *_, **__):
                pass

            def fetch(self, sql):
                return next(rows for start, rows in answers.items() if sql.startswith(start))

            def close(self):
                pass

            reconnect = close

            def send(self, sql):
                pass

        def explain(session, event):
            if number := (broken or {}).get(event.sql):
                raise ProgrammingError(errno=number)
            return []

        monkeypatch.setattr(check_module, "Session", One)
        monkeypatch.setattr(check_module, "explain", explain)
        made = [
            Event(i, f"s{i}", 0, 10, "t", sql, sql, False, (), 0, None)
            for i, sql in enumerate(statements)
        ]
        where = Target("127.0.0.1", 1, "u", "p", ca)
        lines = check(Capture(made), where, allow_writes=writes, statement_timeout=timeout)
        return lines, [text for level, text in lines if level == FAIL]

    return go


def test_a_ready_target(target):
    lines, failed = target(["select 1", "select 2"], ca="ca.pem")
    assert not failed and all(level == OK for level, _ in lines)
    assert (OK, "2 connections needed at once, 8 of 10 are free") in lines


def test_room_counts_the_timeout_connection(target):
    texts = [f"select {i}" for i in range(8)]
    assert not target(texts)[1]
    assert target(texts, timeout=1.0)[1] == ["9 connections needed at once, 8 of 10 are free"]


def test_user_limit(target):
    about = [["8.4.13", "MySQL", "10", "1", "0", "0"]]
    _, failed = target(["select 1", "select 2"], **{"SELECT_@@version": about})
    assert failed == ["the user is limited to 1 connections"]


def test_a_missing_table_fails_unless_the_capture_creates_one(target):
    broken = {"select 1": 1146}
    assert "error 1146" in target(["select 1"], broken)[1][0]
    lines, failed = target(["select 1", "create table z(i int)"], broken, writes=True)
    assert not failed and any(level == WARN and "1146" in text for level, text in lines)


def test_no_access_always_fails(target):
    assert target(["select 1", "create table z(i int)"], {"select 1": 1142}, writes=True)[1]


@pytest.mark.parametrize(
    ("read_only", "super_read_only", "grant", "fails"),
    [
        ("0", "0", "SELECT", 0),
        ("1", "0", "SELECT", 1),
        ("1", "0", "SUPER", 0),
        ("1", "0", "SYSTEM_VARIABLES_ADMIN", 1),
        ("1", "1", "SUPER", 1),
    ],
)
def test_read_only_target(target, read_only, super_read_only, grant, fails):
    about = [["8.4.13", "MySQL", "10", "0", read_only, super_read_only]]
    grants = [[f"GRANT {grant} ON *.* TO `u`@`%`"]]
    _, failed = target(
        ["update a"], writes=True, **{"SELECT_@@version": about, "SHOW_GRANTS": grants}
    )
    assert len(failed) == fails


def test_no_encryption_is_a_warning(target):
    lines, _ = target(["select 1"], SHOW_SESSION_STATUS=[["Ssl_cipher", ""]])
    assert (WARN, "the connection is not encrypted") in lines
