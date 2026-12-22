"""Statements that must not reach the target, and values that must not reach a report."""

import json

import pytest

from replaysql.capture import classify, comparable_result, load, shape
from replaysql.replay import Target, TargetRefused, refuse_source


@pytest.mark.parametrize(
    "sql",
    [
        # A quote inside a comment or a hint must not hide the code after it.
        "SET /* it's */ GLOBAL max_connections=77 /* ' */",
        "SET /*+ it's */ GLOBAL max_connections=77 /* ' */",
        "set @a=1 /* don't */, global max_connections=1, sql_mode=''",
        "/*!50000 set global max_connections=1 */",
        "create /*x*/ user a",
        "create role a",
        "drop role a",
        "alter instance rotate innodb master key",
        "create server s foreign data wrapper mysql options (host 'x')",
        "create function f returns string soname 'x.so'",
        "stop group_replication",
        "binlog 'x'",
        "set default role all to a",
        "set resource group g",
        "prepare s from 'drop table a'",
    ],
)
def test_never(sql):
    assert classify(sql) == "never"


@pytest.mark.parametrize(
    "sql",
    [
        "set session transaction read /*x*/ write",
        "start transaction read/**/write",
        "set `transaction_read_only`=0",
        "select 1 /* ' */ into outfile '/tmp/x' /* ' */",
        # Under NO_BACKSLASH_ESCAPES the first string ends at the backslash.
        "select 'a\\' into outfile '/tmp/x' -- '",
        "select 1 'never closed",
    ],
)
def test_write(sql):
    assert classify(sql) == "write"


@pytest.mark.parametrize(
    "sql",
    [
        "select replace(a, 'x', 'y') from t",
        "select insert(a, 1, 2, 'x') from t",
        "select `delete` from t",
        "select 'set global' from t",
    ],
)
def test_still_a_read(sql):
    assert classify(sql) == "read"


@pytest.mark.parametrize(
    "sql",
    [
        "select 'a\\' , secret , '",
        "select * from t where a = 'secret",
        'select * from t where a = "secret',
        "select 1 /* secret",
        "select 0b1010101",
    ],
)
def test_shape_never_shows_a_value(sql):
    text = shape(sql)
    assert "secret" not in text and "1010101" not in text


def test_names_do_not_decide_if_rows_are_comparable():
    assert comparable_result("select `now()` from t")
    assert not comparable_result("select a from t /* order by a */ limit 1")


def line(**extra):
    entry = {"event": "COM_QUERY", "thread_id": 1, "starttime_timestamp_us": 1, "query": "select 1"}
    return json.dumps(entry | extra) + "\n"


def test_every_captured_server_is_a_source_even_with_a_user_filter(tmp_path):
    log = tmp_path / "x.json"
    log.write_text(
        line(username="app", server="a:3306") + line(username="other", server="127.0.0.1:3306")
    )
    capture = load([log], "app")
    assert len(capture.events) == 1
    with pytest.raises(TargetRefused):
        refuse_source(Target("127.0.0.1", 3306, "u", ""), capture.servers)


def test_source_port_and_name_are_normalised():
    with pytest.raises(TargetRefused):
        refuse_source(Target("127.0.0.1", 3306, "u", ""), {"127.0.0.1:03306"})
    with pytest.raises(TargetRefused):
        refuse_source(Target("DB.invalid", 3306, "u", ""), {"db.invalid:3306"})
    with pytest.raises(TargetRefused):
        refuse_source(Target("", 3306, "u", ""), {"db.invalid:3306"})


def test_lost_bytes_are_reported(tmp_path):
    log = tmp_path / "x.json"
    log.write_text(line(query="select '\ufffd'"), encoding="utf-8")
    assert load([log]).notes == {"replacement character U+FFFD, original bytes may be lost": 1}


def test_a_bad_decimal_does_not_stop_the_load(tmp_path):
    log = tmp_path / "x.json"
    bad = [{"type": "DECIMAL", "value": "abc"}]
    log.write_text(line(event="COM_STMT_EXECUTE", query="select ?", parameters=bad) + line())
    capture = load([log])
    assert len(capture.events) == 1 and sum(capture.notes.values()) == 1
