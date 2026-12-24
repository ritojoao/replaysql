"""Slow log reading and --from/--to: restarts, cut files, lost schema changes and scopes."""

import pytest

from replaysql.capture import Capture, Event
from replaysql.slowlog import load_slow_log
from replaysql.window import cut

BANNER = (
    "/usr/sbin/mysqld, Version: 8.4.0 (MySQL Community Server - GPL). started with:\n"
    "Tcp port: 3306  Unix socket: /var/run/mysqld/mysqld.sock\n"
    "Time                 Id Command    Argument\n"
)
SPANS = "transaction spans a server start banner"
NO_SCHEMA = (
    "no banner and no 'use' yet, replayed without a default database "
    "(start the capture with FLUSH SLOW LOGS)"
)


def entry(sql, second=1, thread=7, use=""):
    return (
        f"# Time: 2026-01-01T10:00:{second:02d}.000000Z\n"
        f"# User@Host: app[app] @ web [10.0.0.1]  Id: {thread:5d}\n"
        "# Query_time: 0.000100  Lock_time: 0.000000 Rows_sent: 1  Rows_examined: 1\n"
        f"{use}SET timestamp=1767261601;\n{sql};\n"
    )


def foreign(sql, second=1, use=""):
    text = entry(sql, second, use=use)
    return text.replace("# Query_time", "# Thread_id: 7\n# Query_time")


@pytest.fixture
def read(tmp_path):
    def run(*texts):
        paths = []
        for number, text in enumerate(texts):
            path = tmp_path / f"{number}.log"
            path.write_text(text)
            paths.append(path)
        return load_slow_log(paths)

    return run


def schemas(capture):
    return [(event.sql, event.schema) for event in capture.events]


def spanning(capture):
    return sum(count for note, count in capture.notes.items() if note.startswith(SPANS))


def test_a_transaction_across_a_banner_is_noted(read):
    before = BANNER + entry("begin", 1) + entry("delete from t", 2)
    after = BANNER + entry("insert into u values(1)", 3) + entry("commit", 4)
    assert spanning(read(before + after)) == 1
    assert spanning(read(before, after)) == 1
    done = before + entry("commit", 3)
    assert spanning(read(done + BANNER + entry("select 1", 4) + entry("select 2", 5))) == 0


def test_a_banner_at_the_end_of_a_file_counts_in_the_next_one(read):
    before = BANNER + entry("begin", 1) + entry("delete from t", 2) + BANNER
    after = entry("insert into u values(1)", 3) + entry("commit", 4)
    assert spanning(read(before, after)) == 1


def test_a_file_without_a_banner_goes_on_in_the_schema_of_the_file_before(read):
    first = BANNER + entry("select 1", 1, use="use shop;\n")
    second = entry("delete from t", 2) + entry("delete from u", 3, thread=8)
    capture = read(second, first)
    assert [event.schema for event in capture.events] == ["shop"] * 3
    assert NO_SCHEMA not in capture.notes


def test_statements_before_the_first_use_without_a_banner_are_noted(read):
    capture = read(entry("select 1", 1) + entry("select 2", 2, use="use shop;\n"))
    assert schemas(capture) == [("select 1", ""), ("select 2", "shop")]
    assert capture.notes[NO_SCHEMA] == 1
    assert NO_SCHEMA not in read(BANNER + entry("select 1")).notes


@pytest.mark.parametrize(
    "lost",
    [
        foreign("select 2", 2, use="use other;\n"),
        entry("select 2", 2)[: -len("t 2;\n")] + entry("select 3", 3, use="use other;\n"),
        "# Time: cut\nuse other;\n",
    ],
    ids=["foreign", "glued", "text"],
)
def test_a_use_that_cannot_be_read_leaves_the_schema_unknown(read, lost):
    first = BANNER + entry("select 1", 1, use="use shop;\n")
    later = entry("delete from t", 4)
    capture = read(first + foreign("select 0") + lost + later)
    assert "delete from t" not in [event.sql for event in capture.events]
    assert capture.notes["skipped: schema not known"]


def test_a_use_in_a_cut_statement_at_the_end_of_a_file_is_not_lost(read):
    first = BANNER + entry("select 1", 1, use="use shop;\n")
    cut_off = entry("select 2", 2, use="use other;\n")[: -len(";\n")]
    cut_off = cut_off.replace("SET timestamp=1767261601;\n", "")
    capture = read(first + cut_off, entry("delete from t", 4))
    assert [event.sql for event in capture.events] == ["select 1"]


def test_a_log_with_only_unreadable_entries_says_why(read):
    with pytest.raises(ValueError, match=r"no entry could be read \(1 unreadable\).*8\.0 and 8\.4"):
        read(foreign("select 1"))


def test_no_count_of_zero_is_noted(read):
    capture = read("tail of a value';\n" + BANNER + entry("select 1"))
    assert all(capture.notes[note] for note in capture.notes)
    capture = read("it's cut\n" + BANNER + entry("select 1"))
    assert all(count > 0 for count in dict(capture.notes).values())


def window(*statements):
    """One statement per 10 us. A tuple gives the text and its error."""
    events = []
    for i, item in enumerate(statements):
        sql, errno = item if isinstance(item, tuple) else (item, 0)
        events.append(Event(i, "s", i * 10, 1, "t", "d", sql, False, (), errno, None))
    return Capture(events)


def kept(statements, begin):
    return [event.sql for event in cut(window(*statements), begin, None).events]


@pytest.mark.parametrize("analyze", ["analyze select * from t", "ANALYZE update t set a = 1"])
def test_analyze_of_a_statement_does_not_commit(analyze):
    texts = ["begin", "update a", analyze, "update b", "rollback", "select 1"]
    assert kept(texts, 30) == ["select 1"]


@pytest.mark.parametrize("table", ["analyze table t", "analyze  local tables t"])
def test_analyze_table_commits(table):
    assert kept(["begin", "update a", table, "update b"], 30) == ["update b"]


def test_an_empty_window_says_what_the_capture_covers():
    with pytest.raises(ValueError, match=r"from 1970-01-01T00:00:00\.000Z to .*UTC"):
        cut(window("select 1"), 100, None)
    with pytest.raises(ValueError, match=r"2 dropped because .* earlier --from"):
        cut(window("begin", "update a", "select 1"), 10, None)


@pytest.mark.parametrize("open_with", ["begin", "set autocommit=0"])
def test_a_failed_ddl_ends_the_transaction(open_with):
    texts = [open_with, "update a", ("create table z(i int)", 1050), "update b", "commit"]
    assert kept(texts, 30)[-2:] == ["update b", "commit"]


@pytest.mark.parametrize("errno", [1046, 1064, 1074, 1103, 1115, 1273, 1286, 1399])
def test_a_ddl_that_never_ran_does_not_commit(errno):
    texts = [
        "begin",
        "update a",
        ("create table z(i int)", errno),
        "update b",
        "commit",
        "select 1",
    ]
    assert kept(texts, 30) == ["select 1"]


@pytest.mark.parametrize(
    "server_wide",
    [
        "set global autocommit=0",
        "set @@global.autocommit=0",
        "set persist autocommit = 0",
        "set @@persist_only.autocommit=0",
        "set global max_connections=200, autocommit=0",
        "set session sql_mode='', global autocommit=0",
    ],
)
def test_a_server_wide_autocommit_leaves_the_session(server_wide):
    assert kept([server_wide, "update a", "update b", "commit"], 20)[-2:] == ["update b", "commit"]


@pytest.mark.parametrize(
    "own",
    [
        "set global x=1, session autocommit=0",
        "set global x=1, @@autocommit=0",
        "set @@global.x=1, autocommit=0",
        "set autocommit=0, global autocommit=1",
    ],
)
def test_the_autocommit_of_the_session_still_counts(own):
    result = kept([own, "update a", "update b", "commit", "select 1"], 20)
    assert "update b" not in result and result[-1] == "select 1"


def test_a_ddl_refused_inside_xa_does_not_commit():
    texts = [
        "xa start 'x'",
        "update a",
        ("create table z(i int)", 1399),
        "update b",
        "xa end 'x'",
        "xa prepare 'x'",
        "xa rollback 'x'",
        "select 1",
    ]
    assert kept(texts, 30) == ["select 1"]


@pytest.mark.parametrize("word", ["'global'", '"persist"', "'it\\'s global'", "'a'' global'"])
def test_a_scope_word_in_a_string_is_not_a_scope(word):
    texts = [f"set @a={word}, autocommit=0", "update a", "update b", "rollback", "select 1"]
    result = kept(texts, 20)
    assert "update b" not in result and result[-1] == "select 1"
