"""Findings about `check`: what it reports, and on which servers."""

import threading

import pytest
from mysql.connector.errors import DatabaseError, ProgrammingError

from replaysql import check as check_module
from replaysql import replay as module
from replaysql.capture import Capture, Event
from replaysql.check import FAIL, OK, WARN, check
from replaysql.replay import Target


def made(statements, errnos=None):
    return [
        Event(i, f"s{i}", 0, 10, "t", sql, sql, False, (), (errnos or {}).get(sql, 0), None)
        for i, sql in enumerate(statements)
    ]


@pytest.fixture
def run(monkeypatch):
    """Runs check() on a fake server. `broken` gives (errno, message) by statement."""

    def go(statements, broken=None, writes=False, errnos=None, notes=None, timeout=None, **server):
        version = server.get("version", "8.4.13")
        grant = server.get("grant", "SELECT")

        class One:
            def __init__(self, *_, **__):
                pass

            def fetch(self, sql):
                if sql.startswith("SELECT @@version"):
                    if "MariaDB" in version and "super_read_only" in sql:
                        raise DatabaseError(errno=1193)
                    row = [version, "x", "10", "0", server.get("read_only", "0"), "0"]
                    return [[*row, server.get("innodb", "0")]]
                if sql == "SHOW GRANTS":
                    return [[f"GRANT {grant} ON *.* TO `u`@`%`"]]
                if sql.startswith("SHOW SESSION"):
                    return [["Ssl_cipher", "x"]]
                return [["Threads_connected", "1"]]

            def close(self):
                pass

            reconnect = close

        def explain(session, event):
            if found := (broken or {}).get(event.sql):
                raise ProgrammingError(errno=found[0], msg=found[1])
            return []

        monkeypatch.setattr(check_module, "Session", One)
        monkeypatch.setattr(check_module, "explain", explain)
        capture = Capture(made(statements, errnos))
        capture.notes.update(notes or {})
        target = Target("127.0.0.1", 1, "u", "p")
        return check(capture, target, allow_writes=writes, statement_timeout=timeout)

    return go


def levels(lines, part):
    return [level for level, text in lines if part in text]


def test_the_notes_of_the_capture_are_shown(run):
    lines = run(["select 1"], notes={"unreadable entry": 3})
    assert (WARN, "unreadable entry: 3") in lines


@pytest.mark.parametrize(("innodb", "writes", "fails"), [("1", True, 1), ("1", False, 0)])
def test_innodb_read_only(run, innodb, writes, fails):
    lines = run(["select 1"], innodb=innodb, writes=writes, grant="SUPER")
    assert levels(lines, "innodb_read_only") == [FAIL] * fails


@pytest.mark.parametrize(
    ("read_only", "grant", "level"),
    [("0", "SELECT", None), ("1", "SUPER", FAIL), ("1", "READ_ONLY ADMIN", WARN)],
)
def test_mariadb(run, read_only, grant, level):
    lines = run(
        ["update a"], version="11.4.14-MariaDB", writes=True, read_only=read_only, grant=grant
    )
    assert (OK, "connected to 11.4.14-MariaDB (x)") in lines
    assert levels(lines, "read-only, writes") + levels(lines, "read_only, but") == (
        [level] if level else []
    )


def test_statements_without_explain_are_not_counted_as_explained(run):
    lines = run(["select 1", "truncate table gone", "show columns from gone"], writes=True)
    assert (OK, "1 of 1 statements can be explained") in lines
    assert (WARN, "2 statements have no EXPLAIN and were not checked") in lines


GONE = (1146, "Table 't.gone' doesn't exist")


@pytest.mark.parametrize(
    "create",
    [
        "create table gone(i int)",
        "create temporary table if not exists `t`.`gone`(i int)",
        "create or replace table gone(i int)",
        "create or replace view gone as select 1",
        "create algorithm=merge definer=`u`@`%` sql security invoker view t.gone as select 1",
        "CREATE DEFINER = CURRENT_USER() VIEW gone AS SELECT 1",
    ],
)
def test_a_table_that_the_capture_creates(run, create):
    lines = run(["select * from gone", create], {"select * from gone": GONE}, writes=True)
    assert levels(lines, "error 1146") == [WARN]


@pytest.mark.parametrize(
    ("create", "writes", "errnos"),
    [
        ("create table gone(i int)", False, None),
        ("create table gone(i int)", True, {"create table gone(i int)": 1142}),
        ("create table other(i int)", True, None),
        ("create temporary table tmp(i int)", True, None),
        ("create table elsewhere.gone(i int)", True, None),
    ],
)
def test_a_create_that_does_not_give_the_table(run, create, writes, errnos):
    lines = run(
        ["select * from gone", create],
        {"select * from gone": GONE},
        writes=writes,
        errnos=errnos,
    )
    assert levels(lines, "error 1146") == [FAIL]


def test_one_created_table_does_not_hide_another_missing_one(run):
    broken = {
        "select * from gone": GONE,
        "select * from lost": (1146, "Table 't.lost' doesn't exist"),
    }
    lines = run([*broken, "create table gone(i int)"], broken, writes=True)
    assert sorted(levels(lines, "error 1146")) == [FAIL, WARN]


@pytest.mark.parametrize(
    ("create", "level"), [("create table z(i int)", FAIL), ("create schema nodb", WARN)]
)
def test_a_missing_schema(run, create, level):
    broken = {"select * from nodb.x": (1049, "Unknown database 'nodb'")}
    lines = run([*broken, create], broken, writes=True)
    assert levels(lines, "error 1049") == [level]


def test_creates_are_not_searched_without_a_missing_object(run, monkeypatch):
    monkeypatch.setattr(check_module, "_created", None)
    lines = run(["select 1", "create table z(i int)"], {"select 1": (1142, "")}, writes=True)
    assert levels(lines, "error 1142") == [FAIL]


@pytest.mark.parametrize("answers", [True, False])
def test_a_slow_explain_is_stopped(monkeypatch, answers):
    """A stopped statement may answer with error 1317 or with nothing wrong."""
    killed = threading.Event()

    class One:
        number, dead = 7, False

        def __init__(self, *_, **__):
            pass

        def fetch(self, sql):
            if sql.startswith("SELECT @@version"):
                return [["8.4.13", "x", "10", "0", "0", "0", "0"]]
            return [["x", "1"]]

        def send(self, sql):
            if sql.startswith("KILL"):
                killed.set()

        def absorb_kill(self):
            pass

        def close(self):
            pass

        reconnect = close

    def explain(session, event):
        assert killed.wait(2), "no time limit"
        if not answers:
            raise DatabaseError(errno=1317)
        return []

    monkeypatch.setattr(check_module, "Session", One)
    monkeypatch.setattr(module, "Session", One)
    monkeypatch.setattr(check_module, "explain", explain)
    lines = check(
        Capture(made(["select 1"])),
        Target("127.0.0.1", 1, "u", "p"),
        allow_writes=False,
        statement_timeout=0.05,
    )
    assert (OK, "0 of 1 statements can be explained") in lines
    assert (WARN, "stopped by --statement-timeout: 1 statements, such as") in lines


@pytest.mark.parametrize(
    ("statements", "name"),
    [
        (["create table staging(i int)", "rename table staging to report"], "report"),
        (["create table n like t", "rename table t to _t_old, n to t"], "_t_old"),
        (["RENAME TABLES `x` TO `t`.`gone`"], "gone"),
        (["alter table x rename to gone"], "gone"),
        (["alter table `x` add c int default 5, rename `t`.`gone`"], "gone"),
        (["/* c */ ALTER TABLE x RENAME AS gone"], "gone"),
    ],
)
def test_a_table_that_the_capture_renames_to(run, statements, name):
    select = f"select * from {name}"
    broken = {select: (1146, f"Table 't.{name}' doesn't exist")}
    lines = run([*statements, select], broken, writes=True)
    assert levels(lines, "error 1146") == [WARN]


@pytest.mark.parametrize(
    "statement",
    [
        "rename table gone to other",
        "alter table x rename column a to gone",
        "alter table x rename index a to gone",
        "alter table x add `rename to gone` int",
        "alter table x comment 'rename to gone'",
    ],
)
def test_a_rename_that_does_not_give_the_table(run, statement):
    lines = run(["select * from gone", statement], {"select * from gone": GONE}, writes=True)
    assert levels(lines, "error 1146") == [FAIL]


@pytest.mark.parametrize(
    "create",
    [
        "CREATE TABLE /*!32312 IF NOT EXISTS*/ `gone` (i int)",
        'create table "gone"(i int)',
        'create table "t"."gone"(i int)',
        "/*!50001 CREATE VIEW `gone` AS select 1 */",
    ],
)
def test_other_ways_to_write_a_create(run, create):
    lines = run(["select * from gone", create], {"select * from gone": GONE}, writes=True)
    assert levels(lines, "error 1146") == [WARN]


@pytest.mark.parametrize(
    ("version", "level"), [("10.6.18-MariaDB", WARN), ("10.11.8-MariaDB", FAIL)]
)
def test_super_on_mariadb_before_and_after_10_11(run, version, level):
    lines = run(["update a"], version=version, writes=True, read_only="1", grant="SUPER")
    assert levels(lines, "read-only, writes") + levels(lines, "read_only, but") == [level]


@pytest.mark.parametrize("opens", [True, False])
def test_no_explain_without_the_time_limit(run, monkeypatch, opens):
    class Lost:
        failed = False

        def __init__(self, *_):
            if not opens:
                raise DatabaseError(errno=2003)

        def guard(self, session):
            watchdog = self

            class Guard:
                def begin(self):
                    watchdog.failed = True

                def finish(self):
                    return False

            return Guard()

        def close(self):
            pass

    monkeypatch.setattr(check_module, "Watchdog", Lost)
    lines = run(["select 1", "select a from b"], timeout=1)
    if opens:
        assert (OK, "1 of 2 statements can be explained") in lines
        assert levels(lines, "1 statements were not explained") == [WARN]
    else:
        assert levels(lines, "error 2003") == [WARN]
        assert not levels(lines, "statements can be explained")
