"""Defects that 0.1.1 still had: unsafe slow log splits, lost state and false clean verdicts."""

import gzip
import json
import os
import signal
import stat
import struct
import threading

import pytest
from mysql.connector.constants import FieldType
from mysql.connector.errors import OperationalError
from test_compare import FAST, runs, side
from test_replay_failures import TARGET, Connection, events, prepared, session
from test_slowlog import entry

from replaysql import replay as module
from replaysql.capture import Capture, comparable_result, is_ordered, load
from replaysql.cli import main
from replaysql.replay import Session, TargetRefused, _run_all, refuse_engine, replay
from replaysql.slowlog import is_slow_log, load_slow_log

EXTRA = " Thread_id: 7 Errno: {} Killed: 0"


def slow(tmp_path, *entries, name="slow.log"):
    path = tmp_path / name
    path.write_text("".join(entries))
    return path


def sqls(path, **options):
    return [event.sql for event in load_slow_log([path], **options).events]


def known(sql, second, errno=0, **options):
    """An entry as log_slow_extra writes it."""
    text = entry(sql, second, **options)
    return text.replace("Rows_examined: 1\n", f"Rows_examined: 1{EXTRA.format(errno)}\n", 1)


BANNER = (
    "/usr/sbin/mysqld, Version: 8.4.13 (MySQL). started with:\n"
    "Tcp port: 3306  Unix socket: /s\n"
    "Time                 Id Command    Argument\n"
)

# Text that looks like an entry, inside a statement


def test_an_entry_inside_a_literal_is_never_replayed(tmp_path):
    fake = entry("drop table t", 2, user="root")
    for opened, closed in (("'", "'"), ('"', '"'), ("`", "`"), ("/* ", " */")):
        body = f"insert into t values({opened}pasted;\n{fake}end{closed})"
        path = slow(tmp_path, entry("select 1"), entry(body, 3), entry("select 2", 4))
        assert "drop table t" not in sqls(path)
        assert "drop table t" not in sqls(path, username="root")
        assert sqls(path)[0] == "select 1" and sqls(path)[-1] == "select 2"
        notes = load_slow_log([path]).notes
        assert notes["skipped: cannot tell where the statement ends"] >= 1


def test_many_entries_inside_a_literal_are_never_replayed(tmp_path):
    fake = "".join(entry(f"delete from t where id='{i}'", 2) for i in range(5))
    path = slow(tmp_path, entry(f"insert into t values('x;\n{fake}')", 3), entry("select 2", 4))
    assert sqls(path) == ["select 2"]


def test_a_literal_that_the_server_parsed_but_the_file_never_closes(tmp_path):
    path = slow(tmp_path, known("insert into t values('x", 1), known("drop table t", 2))
    assert sqls(path) == []


def test_an_executable_comment_does_not_hide_an_open_quote(tmp_path):
    body = "select /*!80000 '*/;\n" + entry("drop table t", 2) + "' */ 1"
    assert "drop table t" not in sqls(slow(tmp_path, entry(body), entry("select 2", 3)))


# Broken statements must not take the rest of the log with them


def test_a_syntax_error_with_an_open_quote_loses_only_itself(tmp_path):
    rest = [f"select '{i}'" for i in range(3)]
    path = slow(
        tmp_path,
        known("select 'it", 1, errno=1064),
        *(known(sql, i + 2) for i, sql in enumerate(rest)),
    )
    assert sqls(path) == rest
    path = slow(
        tmp_path, entry("select 'it", 1), *(entry(sql, i + 2) for i, sql in enumerate(rest))
    )
    assert sqls(path) == rest


def test_an_escaped_quote_is_not_an_open_quote(tmp_path):
    texts = [r"select 'it\'s'", "select 'it''s'", "select 1 -- it's", "select 1 # it's"]
    path = slow(tmp_path, *(entry(sql, i + 1) for i, sql in enumerate(texts)))
    assert sqls(path) == texts


def test_a_literal_ending_in_a_backslash_keeps_the_entries_after_it(tmp_path):
    path = slow(tmp_path, known(r"select 'c:\'", 1), known("select 1", 2), known("select '2'", 3))
    assert sqls(path) == ["select 1", "select '2'"]


def test_a_log_without_backslash_escapes_is_read_both_ways(tmp_path):
    body = "insert into t values('\\'';\n" + entry("drop table t", 3) * 2 + "')"
    for sign in (r"select 'c:\'", "set sql_mode='NO_BACKSLASH_ESCAPES'"):
        path = slow(tmp_path, known(sign, 1), known(body, 4), known("select 2", 5))
        capture = load_slow_log([path])
        assert "drop table t" not in [event.sql for event in capture.events]
        assert capture.notes["skipped: cannot tell where the statement ends"] >= 3


def test_a_sign_in_one_file_counts_for_the_rotated_ones(tmp_path):
    body = "insert into t values('\\'';\n" + entry("drop table t", 3) * 2 + "')"
    first = slow(tmp_path, known(r"select 'c:\'", 1), name="a.log")
    second = slow(tmp_path, known(body, 4), known("select 2", 5), name="b.log")
    for paths in ([first, second], [second, first]):
        events = load_slow_log(paths).events
        assert "drop table t" not in [event.sql for event in events]


def test_a_cut_statement_does_not_change_how_the_log_is_read(tmp_path):
    whole = [rf"select 'it\'s {i}'" for i in range(4)]
    entries = [known(sql, i + 1) for i, sql in enumerate(whole)]
    cut = known(r"insert into t values('it\'s a lo", 9).removesuffix(";\n")
    assert sqls(slow(tmp_path, *entries, cut)) == whole
    # The banner may be text in the open literal, so only what comes before it is certain.
    assert sqls(slow(tmp_path, *entries[:2], cut + "\n", BANNER, *entries[2:]))[:2] == whole[:2]


def test_a_cut_literal_before_a_restart_keeps_what_follows(tmp_path):
    cut = entry("delete from t where name='ab", 1).removesuffix(";\n") + "\n"
    path = slow(tmp_path, entry("select 0", 1, use="use a;\n"), cut, BANNER, entry("select 1", 2))
    capture = load_slow_log([path])
    assert [(e.schema, e.sql) for e in capture.events] == [("a", "select 0"), ("", "select 1")]


def test_a_schema_change_in_skipped_text_is_not_trusted(tmp_path):
    fake = entry("select 0", 2, use="use evil;\n")
    path = slow(
        tmp_path,
        entry("select 1", 1, use="use a;\n"),
        entry(f"insert into t values('x;\n{fake}')", 3),
        entry("delete from t", 4),
        entry("select 2", 5, use="use b;\n"),
    )
    capture = load_slow_log([path])
    assert [(e.schema, e.sql) for e in capture.events] == [("a", "select 1"), ("b", "select 2")]
    assert capture.notes["skipped: schema not known"] == 1


# Input files


PROXY = {"event": "COM_QUERY", "thread_id": 1, "starttime_timestamp_us": 1, "query": "select 1"}


def test_gzip_is_read_by_content(tmp_path):
    path = tmp_path / "slow.log"
    path.write_bytes(gzip.compress(entry("select 1").encode()))
    assert is_slow_log(path) and sqls(path) == ["select 1"]
    path.write_bytes(gzip.compress((json.dumps(PROXY) + "\n").encode()))
    assert not is_slow_log(path) and load([path]).events[0].sql == "select 1"


def test_damaged_gzip_is_an_error(tmp_path, capsys):
    text = "".join(entry(f"select {i}, '{os.urandom(20).hex()}'") for i in range(50))
    path = tmp_path / "slow.gz"
    whole = gzip.compress(text.encode())
    for broken in (whole[:-200], whole[:600] + b"\0" * 50 + whole[650:]):
        path.write_bytes(broken)
        assert main(["inspect", str(path)]) == 2
        assert "gzip" in capsys.readouterr().err


def test_a_pipe_is_refused(tmp_path, capsys):
    os.mkfifo(tmp_path / "pipe")
    done = []
    command = ["inspect", str(tmp_path / "pipe")]
    thread = threading.Thread(target=lambda: done.append(main(command)), daemon=True)
    thread.start()
    thread.join(5)
    assert done == [2] and "regular file" in capsys.readouterr().err


def test_format_is_found_by_content(tmp_path, capsys):
    cut = slow(tmp_path, "rest of a statement;\n", entry("select 1"), name="cut")
    empty = slow(tmp_path, "\n", name="empty")
    other = slow(tmp_path, "hello\n", name="other")
    assert is_slow_log(cut) and is_slow_log(empty) is None
    assert main(["inspect", str(cut), str(empty)]) == 0
    assert "events: 1 " in capsys.readouterr().out
    assert main(["inspect", str(empty)]) == 2
    assert main(["inspect", str(other)]) == 2


def test_a_zero_digest_does_not_merge_statements(tmp_path):
    path = tmp_path / "x.json"
    lines = [PROXY | {"digest": "0x0000000000000000", "query": q} for q in ("select a", "select b")]
    path.write_text("\n".join(json.dumps(line) for line in lines))
    assert len({event.digest for event in load([path]).events}) == 2


# Order of the rows


@pytest.mark.parametrize(
    "sql",
    [
        "select row_number() over (order by a) from t",
        "select * from (select a from t order by a limit 3) x",
        "select group_concat(a order by a) from t group by b",
        "(select a from t order by a limit 1) union (select 2)",
    ],
)
def test_order_by_inside_parentheses_does_not_order_the_result(sql):
    assert not is_ordered(sql)


@pytest.mark.parametrize(
    "sql",
    [
        "select a from t order by a;",
        "((select a from t order by a))",
        "(select 1) union (select 2) order by 1",
        "select a from (select 1 a) x order by a limit 2",
    ],
)
def test_order_by_of_the_whole_statement(sql):
    assert is_ordered(sql) and comparable_result(sql)


def test_limit_needs_its_own_order_by():
    assert not comparable_result("select * from (select a from t limit 3) x order by a")
    assert not comparable_result("select row_number() over (order by a) from t limit 3")
    assert comparable_result("select * from (select a from t order by a limit 3) x")


# Prepared results


def test_temporal_values_keep_sign_and_zero_dates():
    from mysql.connector.protocol import MySQLProtocol

    connection = type("C", (), {"_protocol": MySQLProtocol()})()
    module.keep_temporal_bytes(connection)

    def parse(kind, raw):
        fields = [("c", kind, None, None, None, None, 1, 0, 63)]
        return connection._protocol._parse_binary_values(fields, b"\0" + raw)[0]

    def time(negative):
        return b"\x08" + struct.pack("<BIBBB", negative, 0, 1, 0, 0)

    assert parse(FieldType.TIME, time(0)) != parse(FieldType.TIME, time(1))
    assert parse(FieldType.DATETIME, b"\0") is not None
    assert parse(FieldType.DATE, b"\4" + struct.pack("<HBB", 2020, 0, 0)) == b"\4\xe4\x07\0\0"


# Lost connections


@pytest.mark.parametrize("error", [OperationalError(errno=2013), ValueError("broken row")])
def test_a_session_never_continues_on_a_new_connection(monkeypatch, error):
    """The rest of a transaction would run in autocommit."""
    connects, sent = [], []

    def run(self, event, prefix=""):
        sent.append(event.id)
        if event.id == 1:
            raise error
        return 0, [], []

    monkeypatch.setattr(Session, "_connect", lambda self: connects.append(1))
    monkeypatch.setattr(Session, "run", run)
    monkeypatch.setattr(Session, "close", lambda self: None)
    outcomes, _, failures = _run_all(events(4), TARGET, True)
    assert (sent, len(connects), failures) == ([0, 1], 1, 1)
    assert outcomes[1][1] == (error.errno if isinstance(error, OperationalError) else -1)


def test_a_statement_that_was_never_sent_keeps_the_session(monkeypatch):
    one = session(monkeypatch, Connection())
    wrong = module.Event(0, "s", 0, 1, "a", "d", "select ?", True, (1,), 0, None)
    lone = module.Event(1, "s", 0, 1, "a", "d", "select '\ud800'", True, (), 0, None)
    assert one.attempt(wrong)[0] == one.attempt(lone)[0] == -1
    assert not one.dead and one.attempt(prepared("a"))[0] == 0


# Ctrl-C


def test_ctrl_c_keeps_what_was_measured(monkeypatch):
    class Fake:
        dead = False

        def __init__(self, *_, **__):
            pass

        def close(self):
            pass

        def fetch(self, sql):
            return [["8.4", "x"]] if "version" in sql else [["Innodb_rows_read", "1"]]

        def set_clock(self, start_us):
            return True

        def attempt(self, event):
            if event.id == 2:
                os.kill(os.getpid(), signal.SIGINT)
                threading.Event().wait(3)
            return 0, 1, []

    monkeypatch.setattr(module, "Session", Fake)
    monkeypatch.setattr(module, "_GRACE", 0.2)
    # A shell starts background commands with this signal ignored.
    old = signal.signal(signal.SIGINT, signal.default_int_handler)
    try:
        capture = Capture(events(5), {"db.invalid:3306"})
        result = replay(capture, TARGET, allow_writes=False, label="a")
    finally:
        signal.signal(signal.SIGINT, old)
    assert result["executed"] == 2 and module.is_incomplete(result)
    assert result["notes"]["interrupted, later statements were not run"] == 1


# Engines


@pytest.mark.parametrize("version", ["8.0.11-TiDB-v8.5.0", "8.0.30-Vitess"])
def test_engines_that_only_speak_the_protocol_are_refused(version):
    with pytest.raises(TargetRefused):
        refuse_engine(version)
    refuse_engine("8.4.13 MySQL Community Server - GPL")


# Verdicts and files


def written(tmp_path, *sides):
    paths = []
    for number, content in enumerate(sides):
        paths.append(str(tmp_path / f"{number}.json"))
        (tmp_path / f"{number}.json").write_text(json.dumps(content))
    return paths


def test_repeat_must_be_a_second_run_of_the_base(tmp_path, capsys):
    base, new = side(FAST), side(runs(9), version="9")
    again = side(runs(0.11))
    a, b, r, other, writes = written(
        tmp_path, base, new, again, side(FAST, version="7"), side(FAST, allow_writes=True)
    )
    assert main(["compare", a, b, "--repeat", r]) == 1
    for wrong in (a, b, other, writes):
        assert main(["compare", a, b, "--repeat", wrong]) == 2


def test_the_new_result_given_twice_is_refused(tmp_path):
    slower = side(runs(9))
    a, b, r = written(tmp_path, side(FAST), slower, slower)
    assert main(["compare", a, b, "--repeat", r]) == 2


def failing(count, errno=1142, captured=0):
    return {str(i): [100, errno if i < count else 0, 0, "", captured] for i in range(5)}


def test_a_statement_that_never_worked_gives_no_clean_verdict(tmp_path, capsys):
    def both(bad):
        one, two = side(FAST), side(FAST, label="y")
        for item in (one, two):
            item["digests"]["t|bad"] = {**one["digests"]["t|d"], "events": bad, "plans": {}}
        return written(tmp_path, one, two)

    assert main(["compare", *both(failing(5))]) == 2
    assert "never" in capsys.readouterr().err
    assert main(["compare", *both(failing(1, 1213))]) == 0
    assert main(["compare", *both(failing(5, captured=1142))]) == 0


def test_the_result_file_is_private(tmp_path, monkeypatch):
    log = tmp_path / "x.json"
    log.write_text(json.dumps(PROXY | {"server": "db.invalid:3306"}))
    result = side(FAST) | {"session_failures": 0}
    monkeypatch.setenv("REPLAYSQL_PASSWORD", "x")
    monkeypatch.setattr("replaysql.cli.replay", lambda *_, **__: result)
    old, new = tmp_path / "old.json", tmp_path / "new.json"
    old.write_text("{}")
    old.chmod(0o644)
    for path in (old, new):
        assert main(["replay", str(log), "--host", "h", "--user", "u", "-o", str(path)]) == 0
        assert stat.S_IMODE(path.stat().st_mode) == 0o600
