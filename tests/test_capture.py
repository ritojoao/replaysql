import datetime as dt
from decimal import Decimal
from pathlib import Path

import pytest

from replaysql.capture import (
    UnsupportedParameter,
    classify,
    comparable_result,
    decode_param,
    load,
    shape,
)

LOG = Path(__file__).parent / "data" / "proxysql-3.0.14.json"


def test_real_log_parameters():
    capture = load([LOG])
    inserts = [e for e in capture.events if e.prepared]
    assert inserts[0].params == (
        -5,
        1.5,
        "a'b\\c?é".encode(),
        b"\x00\xff\x01",
        dt.datetime(2026, 1, 2, 3, 4, 5, 678901),
        dt.date(2026, 1, 2),
        "-66:00:00.000005",
        Decimal("12.34500"),
    )
    # A string that looks like hex stays a string.
    assert inserts[1].params[:4] == (2**62, None, b"0x41", b"")
    assert inserts[2].params[1] == 1e300


def test_real_log_keeps_statements_answered_by_the_proxy():
    capture = load([LOG])
    assert "commit" in [e.sql for e in capture.events]
    assert capture.servers == {"ty-my:3306"}
    assert "information_schema" in {e.schema for e in capture.events}
    assert [e.errno for e in capture.events if "nope" in e.sql] == [1054]


def test_bad_lines_are_counted(tmp_path):
    log = tmp_path / "x.json"
    log.write_text('{"event":"COM_QU\n{"event":"COM_STMT_EXECUTE","query":"select ?"}\n')
    capture = load([log])
    assert not capture.events
    assert capture.notes == {"unreadable line": 1, "execute without parameters": 1}


def test_bytes_that_are_not_utf8_survive(tmp_path):
    log = tmp_path / "x.json"
    log.write_bytes(
        b'{"event":"COM_QUERY","query":"select \'\xff\'","thread_id":1,'
        b'"starttime_timestamp_us":1}\n'
    )
    assert load([log]).events[0].sql.encode("utf-8", "surrogateescape") == b"select '\xff'"


def test_zero_date_and_unknown_type():
    assert decode_param("DATE", "0x" + "00" * 40) == "0000-00-00"
    with pytest.raises(UnsupportedParameter):
        decode_param("GEOMETRY", "0x00")


@pytest.mark.parametrize(
    ("sql", "kind"),
    [
        ("select 1", "read"),
        ("/* app */ -- x\n SELECT 1", "read"),
        ("(select 1) union (select 2)", "read"),
        ("select * from t for update", "read"),
        ("select 'delete from t'", "read"),
        ("select 1 into outfile '/tmp/x'", "write"),
        ("with x as (select 1) delete from t", "write"),
        ("select /*!50000 1 */", "write"),
        ("/*!50000 drop table t */", "write"),
        ("update t set a=1", "write"),
        ("drop table t", "write"),
        ("set names utf8mb4", "session"),
        ("start transaction", "session"),
        ("start transaction read write", "write"),
        ("set session transaction_read_only=0", "write"),
        ("SET GLOBAL max_connections=1", "never"),
        ("set @@persist.max_connections=1", "never"),
        ("kill 5", "never"),
        ("create user a", "never"),
        ("gibberish", "write"),
    ],
)
def test_classify(sql, kind):
    assert classify(sql) == kind


def test_shape_hides_values():
    sql = "select * from t where a='it''s' and b in (1, 2,3) and c=\"x\\\"y\" -- tail"
    assert shape(sql) == "select * from t where a=? and b in (?, ...) and c=?"


@pytest.mark.parametrize(
    ("sql", "ok"),
    [
        ("select a from t", True),
        ("select a from t where s='now()'", True),
        ("select now()", True),  # the replay sets the time
        ("select sysdate()", False),
        ("select a from t limit 1", False),
        ("select a from t order by a limit 1", True),
        ("select @@version", False),
        ("show tables", False),
        ("update t set a=1", False),
    ],
)
def test_comparable_result(sql, ok):
    assert comparable_result(sql) is ok


def test_unsigned_integers_are_logged_as_negative():
    assert decode_param("TINY", "-56") == -56
    assert decode_param("TINY", "-56", unsigned=True) == 200
    assert decode_param("LONGLONG", "-1", unsigned=True) == 2**64 - 1
    assert decode_param("LONG", "7", unsigned=True) == 7
    assert load([LOG]).notes == {"negative integer, maybe a wrapped unsigned value": 1}


def test_text_types_are_not_hex():
    assert decode_param("VARCHAR", "0x41") == b"0x41"
    assert decode_param("JSON", '{"a": 1}') == b'{"a": 1}'


def test_empty_comment_does_not_hide_the_next_line():
    assert classify("--\ndelete from t\nwhere id=1") == "write"
    assert classify("--\nset global x=1\n-- \nselect 1") == "never"
