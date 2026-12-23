"""--from and --to: whole transactions, and the settings a session had before."""

import pytest

from replaysql.capture import Capture, Event
from replaysql.window import cut, parse_time, peak_sessions, show_time


def capture(*statements, session="s"):
    """One statement per 10 us. A tuple gives the text and its error."""
    events = []
    for i, item in enumerate(statements):
        sql, errno = item if isinstance(item, tuple) else (item, 0)
        events.append(Event(i, session, i * 10, 1, "t", "d", sql, False, (), errno, None))
    return Capture(events)


def kept(statements, begin=None, end=None):
    return [event.sql for event in cut(capture(*statements), begin, end).events]


def test_begin_is_included_and_end_is_not():
    assert kept(["select 1", "select 2", "select 3"], 10, 20) == ["select 2"]


def test_a_transaction_that_began_before_is_dropped_whole():
    texts = ["begin", "update a", "update b", "rollback", "select 1"]
    result = cut(capture(*texts), 20, None)
    assert [event.sql for event in result.events] == ["select 1"]
    assert result.notes["dropped: its transaction began before --from"] == 2
    assert result.notes["dropped: outside --from and --to"] == 2


def test_a_transaction_that_began_inside_is_kept_to_its_end():
    texts = ["start transaction", "update a", "rollback to p", "update b", "commit", "select 1"]
    assert kept(texts, 0, 10) == texts[:5]


@pytest.mark.parametrize(
    "close", ["commit", "ROLLBACK", "/* x */ commit", "create table z(i int)", "set autocommit=1"]
)
def test_without_autocommit_the_first_statement_opens(close):
    texts = ["set autocommit=0", "update a", "update b", close, "update c"]
    assert kept(texts, 0, 20) == texts[:4]
    assert "update b" not in kept(texts, 20, None)
    assert kept(texts, 20, None)[-1] == "update c"


def test_create_temporary_table_does_not_commit():
    texts = ["begin", "create temporary table z(i int)", "update a", "commit"]
    assert kept(texts, 0, 10) == texts


def test_chain_opens_another_transaction():
    texts = ["begin", "update a", "commit and chain", "update b", "commit", "select 1"]
    assert kept(texts, 30, None) == ["select 1"]
    texts[2] = "commit and no chain"
    assert kept(texts, 30, None)[0] == "update b"


def test_a_deadlock_ends_the_transaction_and_another_error_does_not():
    assert kept(["begin", ("update a", 1213), "select 1"], 20) == ["select 1"]
    with pytest.raises(ValueError, match="no statement"):
        kept(["begin", ("update a", 1205), "select 1"], 20)


def test_settings_from_before_come_first_and_once():
    texts = [
        "set names utf8mb4", "set names latin1", "set names utf8mb4", "set transaction read only",
        "set @a = 1", "set @a = @a + 1", ("set nothing = 1", 1193), "set global x = 1", "select 1",
    ]  # fmt: skip
    result = cut(capture(*texts), 80, None)
    assert [event.sql for event in result.events] == [
        "set names latin1", "set names utf8mb4", "set @a = 1", "set @a = @a + 1", "select 1",
    ]  # fmt: skip
    assert {event.start_us for event in result.events} == {80}
    assert result.notes["SET from before --from, sent when the session starts"] == 4


def test_a_session_with_only_settings_is_dropped():
    with pytest.raises(ValueError, match="no statement"):
        kept(["set names utf8mb4", "set names latin1"], 10, None)


def test_the_window_is_in_the_capture_and_changes_its_identity():
    whole = capture("select 1", "select 2")
    part = cut(whole, 10, None)
    assert part.window == ["1970-01-01T00:00:00.000Z", None]
    assert part.identity != whole.identity


def test_the_order_of_the_limits():
    with pytest.raises(ValueError, match="earlier"):
        kept(["select 1"], 10, 10)


@pytest.mark.parametrize(
    "text", ["2026-01-31T10:00:00Z", "2026-01-31 10:00:00", "2026-01-31T07:00:00-03:00"]
)
def test_times(text):
    assert show_time(parse_time(text)) == "2026-01-31T10:00:00.000Z"


def test_a_bad_time():
    with pytest.raises(ValueError, match="is not a time"):
        parse_time("yesterday")


def test_peak_sessions():
    a = capture("select 1", "select 2", session="a").events  # 0 to 11
    b = capture("select 1", session="b").events  # 0 to 1
    late = [Event(9, "c", 11, 5, "", "d", "select 1", False, (), 0, None)]
    assert peak_sessions(a + b) == 2
    assert peak_sessions(b + late) == 1
    assert peak_sessions(b + late, lead_us=100) == 2


def test_a_begin_commits_the_transaction_before_it():
    texts = ["begin", "update a", "begin", "update b", "commit"]
    assert kept(texts, 0, 10) == texts[:3]  # without the second one, update a is rolled back
    assert kept(texts, 10, None) == texts[2:]


def test_a_statement_that_commits_implicitly_is_kept_after_a_dropped_transaction():
    assert kept(["begin", "update a", "create table z(i int)", "select 1"], 10) == [
        "create table z(i int)",
        "select 1",
    ]
