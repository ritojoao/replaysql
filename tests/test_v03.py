"""Numbers to trust: the captured clock, total time and server settings."""

import json

import pytest
from test_compare import runs, side
from test_replay_failures import TARGET

from replaysql import replay as module
from replaysql.capture import Event, needs_previous, sets_clock, uses_clock
from replaysql.cli import main
from replaysql.compare import compare, render
from replaysql.replay import _run_all


class Fake:
    """Records what one session sends."""

    sent: list = []
    accepts = True
    dead = False

    def __init__(self, *_):
        pass

    def close(self):
        pass

    def set_clock(self, start_us):
        self.sent.append(start_us)
        return self.accepts

    def attempt(self, event):
        self.sent.append(event.sql)
        return 0, 1, [(event.sql,)]


@pytest.fixture
def run(monkeypatch):
    def go(*texts, clocked, accepts=True):
        fake = type("One", (Fake,), {"sent": [], "accepts": accepts})
        monkeypatch.setattr(module, "Session", fake)
        events = [
            Event(i, "s", i + 100, 1, "", "d", sql, False, (), 0, None)
            for i, sql in enumerate(texts)
        ]
        notes = module.Counter()
        outcomes, _, failures = _run_all(events, TARGET, False, notes, clocked)
        assert failures == 0
        return fake.sent, [outcomes[i][3] != "" for i in range(len(texts))], notes

    return go


def test_the_captured_time_is_set_before_a_statement_that_uses_it(run):
    sent, compared, _ = run("select 1", "select now()", clocked={"select now()"})
    assert sent == ["select 1", 101, "select now()"]
    assert compared == [True, True]


def test_without_the_captured_time_now_is_not_compared(run):
    assert run("select now()", clocked=set())[1] == [False]
    _, compared, notes = run("select now()", clocked={"select now()"}, accepts=False)
    assert compared == [False]
    assert notes["captured time not set, the server clock was used"] == 1


def test_a_client_that_sets_its_own_time_keeps_it(run):
    now, back = "select now()", "set timestamp=default"
    sent, compared, _ = run("set timestamp=5", now, back, now, clocked={now})
    assert sent == ["set timestamp=5", now, back, 103, now]
    assert compared[1] and compared[3]


@pytest.mark.parametrize(
    ("sql", "expected"),
    [
        ("SET TIMESTAMP=5", True),
        ("set time_zone='+00:00', @@session.timestamp := 5", True),
        ("set timestamp = 5, timestamp = default", False),
        ("set @timestamp=5", None),
        ("set @a='timestamp=5'", None),
        ("set explicit_defaults_for_timestamp=1", None),
        ("update t set timestamp=5", None),
    ],
)
def test_who_sets_the_clock(sql, expected):
    assert sets_clock(sql) is expected


def test_what_uses_the_clock():
    for sql in ("select now()", "select a from t where d < CURRENT_DATE", "select utc_time()"):
        assert uses_clock(sql)
    for sql in ("select 'now()'", "select sysdate()", "select `now` from t"):
        assert not uses_clock(sql)
    assert needs_previous("insert into log values (row_count(), now())")
    assert needs_previous("select @@warning_count, now()")
    assert not needs_previous("select found_rows()")


def test_the_statement_that_added_the_most_time_comes_first():
    base, new = side({}), side({})
    for one, ms in ((base, 1), (new, 0)):
        rare = {str(i): [1000 if ms else 90_000, 0, 1, "", 0] for i in range(5)}
        often = {str(i): [1000 if ms else 5_000, 0, 1, "", 0] for i in range(5, 500)}
        one["digests"] = {
            name: {"sql": name, "kind": "read", "events": events, "plans": {}}
            for name, events in (("rare", rare), ("often", often))
        }
    findings = compare(base, new)
    assert [f.sql for f in findings] == ["often", "rare"]
    text = render(base, new, findings)
    assert "both sides: 500.00 ms to 2.92 s." in text
    assert "Total 495.00 ms to 2.48 s." in text


def test_settings_that_differ_are_listed():
    switch = "index_merge=on,mrr={}"
    base = side(runs(1), settings={"sql_mode": "", "same": "1", "optimizer_switch": switch})
    new = side(
        runs(1), settings={"sql_mode": "ANSI", "same": "1", "optimizer_switch": switch + "x"}
    )
    text = render(base, new, compare(base, new), base)
    assert "| sql_mode | (empty) | ANSI |" in text
    assert "| optimizer_switch: mrr | {} | {}x |" in text
    assert "same" not in text and "index_merge" not in text and "Repeat is not" not in text
    assert "## Repeat is not like base" in render(base, base, compare(base, base), new)


def test_results_with_another_clock_are_refused(tmp_path, capsys):
    paths = [tmp_path / "a.json", tmp_path / "b.json"]
    for path, clock in zip(paths, ("captured", "server"), strict=True):
        path.write_text(json.dumps(side(runs(1), clock=clock)))
    assert main(["compare", *map(str, paths)]) == 2
    assert "--server-clock" in capsys.readouterr().err
