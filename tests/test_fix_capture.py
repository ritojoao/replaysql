import json

import pytest

from replaysql.capture import comparable_result, load, sets_clock, shape

GOOD = {"event": "COM_QUERY", "query": "select 1", "thread_id": 1, "starttime_timestamp_us": 1}


def write_log(tmp_path, *entries):
    log = tmp_path / "x.json"
    log.write_text("".join(json.dumps(entry) + "\n" for entry in entries))
    return log


@pytest.mark.parametrize(
    ("unsigned", "note"),
    [
        (False, "negative integer, maybe a wrapped unsigned value"),
        (True, "negative integer read as unsigned (--unsigned-ints)"),
    ],
)
def test_negative_integer_note_says_how_it_was_read(tmp_path, unsigned, note):
    entry = GOOD | {
        "event": "COM_STMT_EXECUTE",
        "query": "select ?",
        "parameters": [{"type": "TINY", "value": "-56"}],
    }
    assert load([write_log(tmp_path, entry)], unsigned=unsigned).notes == {note: 1}


@pytest.mark.parametrize(
    "bad",
    [
        {"event": "COM_QUERY", "query": "select 1"},
        {"event": "COM_QUERY"},
        GOOD | {"starttime_timestamp_us": None},
        GOOD | {"starttime_timestamp_us": "soon"},
        GOOD | {"event": "COM_STMT_EXECUTE", "parameters": [{"value": "1"}]},
        GOOD | {"event": "COM_STMT_EXECUTE", "parameters": [{"type": "LONG"}]},
        GOOD
        | {
            "event": "COM_STMT_EXECUTE",
            "query": "select ?",
            "parameters": [{"type": "VARCHAR", "value": 5}],
        },
        GOOD | {"digest": 5},
        GOOD | {"query": 5, "digest": "0xABC"},
    ],
)
def test_entry_with_a_missing_or_bad_field_is_counted(tmp_path, bad):
    capture = load([write_log(tmp_path, GOOD, bad)])
    assert [event.sql for event in capture.events] == ["select 1"]
    assert capture.notes == {"unreadable entry": 1}


def test_server_that_is_not_text_is_not_a_source(tmp_path):
    capture = load([write_log(tmp_path, GOOD | {"server": {"host": "a"}})])
    assert len(capture.events) == 1
    assert capture.servers == set()


@pytest.mark.parametrize("line", [[1], "text", 3, None])
def test_json_line_that_is_not_an_object_is_counted(tmp_path, line):
    capture = load([write_log(tmp_path, GOOD, line)])
    assert len(capture.events) == 1
    assert capture.notes == {"unreadable line": 1}


@pytest.mark.parametrize(
    "sql",
    [
        r"update t set dir='C:\tmp\', note='hunter2 # old'",
        r"update t set dir='C:\tmp\', note='hunter2 -- old'",
        r"update t set dir='C:\tmp\', note='hunter2 /* old */'",
        r"update t set dir='C:\tmp\', note='hunter2 # old' where id=1",
    ],
)
def test_shape_hides_values_when_both_backslash_readings_close(sql):
    # Over-masking is accepted here: there is no way to know which reading is the right one.
    text = shape(sql)
    assert text.startswith("update t set dir=?")
    assert "hunter2" not in text and "old" not in text


def test_shape_hides_values_but_keeps_the_table_when_one_reading_is_impossible():
    sql = r"select 'O\'Brien', 'D\'Arcy' from people"
    assert shape(sql) == "select ?, ? from people"


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        (
            r"select 'it\'s', salary from emp where n='don\'t' and id=1",
            "select ?, salary from emp where n=? and id=?",
        ),
        (
            r"select 'it\'s', ssn from customers where n='don\'t' and id=1",
            "select ?, ssn from customers where n=? and id=?",
        ),
        (r"delete from a where x='rock\'n\'roll'", "delete from a where x=?"),
    ],
)
def test_shape_keeps_names_when_a_backslash_would_be_left_in_the_code(sql, expected):
    assert shape(sql) == expected


def test_shape_is_unchanged_when_the_readings_agree():
    sql = r"select /*+ BKA(t) */ `a`, 'x\y', 2 from t -- note"
    assert shape(sql) == "select /*+BKA(t)*/ `a`, ?, ? from t"


@pytest.mark.parametrize(
    "sql",
    [
        "set timestamp=0",
        "set @@timestamp = 0.000000",
        "SET @@session.timestamp=0;",
        "set timestamp=0, sql_mode=''",
        "set timestamp=1000, timestamp=0",
        "set timestamp=default",
    ],
)
def test_timestamp_zero_goes_back_to_the_real_clock(sql):
    assert sets_clock(sql) is False


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("set timestamp=0.5", True),
        ("set timestamp=0+1000", True),
        ("set timestamp=0, timestamp=1000", True),
        ("set @a='timestamp=0'", None),
        (r"set @a='it\'s', @b='timestamp=5'", None),
    ],
)
def test_timestamp_values_that_are_not_zero_or_not_assignments(sql, expected):
    assert sets_clock(sql) is expected


def test_a_write_that_starts_with_with_is_compared_by_row_count():
    cte = "with x as (select 1 as i)"
    assert not comparable_result(f"{cte} update a, x set a.k = 1 where a.i = x.i")
    assert not comparable_result(f"{cte} delete a from a join x on a.i = x.i")
    assert comparable_result(f"{cte} select i from x")


def test_an_infinite_time_is_an_unreadable_entry(tmp_path):
    path = tmp_path / "events"
    entry = {"event": "COM_QUERY", "query": "select 1", "thread_id": 1}
    path.write_text(json.dumps(entry)[:-1] + ', "starttime_timestamp_us": 1e999}\n')
    assert load([path]).notes["unreadable entry"] == 1
