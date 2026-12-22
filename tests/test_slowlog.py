from pathlib import Path

import pytest

from replaysql.capture import shape
from replaysql.cli import main
from replaysql.replay import Target, TargetRefused, replay
from replaysql.slowlog import is_slow_log, load_slow_log

DATA = Path(__file__).parent / "data"
EXTRA = DATA / "slow-8.0.41-extra.log"
ROTATED = DATA / "slow-8.0.41-rotated.log"


def entry(sql, second=1, thread=7, user="app", cost="0.000100", use="", zone="Z"):
    return (
        f"# Time: 2026-01-01T10:00:{second:02d}.000000{zone}\n"
        f"# User@Host: {user}[{user}] @ web [10.0.0.1]  Id: {thread:5d}\n"
        f"# Query_time: {cost}  Lock_time: 0.000000 Rows_sent: 1  Rows_examined: 1\n"
        f"{use}SET timestamp=1767261601;\n{sql};\n"
    )


@pytest.fixture
def read(tmp_path):
    def run(*texts, **options):
        paths = []
        for number, text in enumerate(texts):
            path = tmp_path / f"{number}.log"
            path.write_bytes(text.encode("utf-8", "surrogateescape"))
            paths.append(path)
        return load_slow_log(paths, **options)

    return run


def test_real_log():
    capture = load_slow_log([EXTRA])
    sql = [event.sql for event in capture.events]
    assert len(sql) == 38
    assert "select 'line;\nuse mysql;\nSET timestamp=1;\nselect 3'" in sql
    assert sum("# User@Host: a[a]" in text for text in sql) == 1
    assert "# lead comment\nselect 4" in sql
    assert "insert into t(b) values('\\0\udcff\x01\\'')" in sql
    assert {e.schema for e in capture.events} == {"d1", "d 2"}
    assert [e.errno for e in capture.events if e.sql == "select nope from t"] == [1054]
    # SET TIMESTAMP moves the log's own Start field to 2001, but not the replay.
    assert capture.events[-1].start_us - capture.events[0].start_us < 1_000_000


def test_schema_is_shared_by_the_sessions_of_a_file():
    events = {e.sql: e for e in load_slow_log([ROTATED]).events}
    assert events["select 'x1'"].session != events["select 'y1'"].session
    assert events["select 'x1'"].schema == events["select 'y1'"].schema == "d1"
    assert events["select 'z1'"].schema == "d 2"
    assert events["select last_insert_id()"].sql  # the banner after it is not glued to it
    assert events["select 'y3'"].schema == "d1"
    assert events["ROLLBACK"].session == events["select 'x4'"].session


def test_schema_change_survives_filtered_entries(read):
    text = entry("select 1", user="root", use="use shop;\n") + entry("select 2", 2)
    assert [(e.sql, e.schema) for e in read(text, username="app").events] == [("select 2", "shop")]


def test_blank_lines_and_offsets(read):
    capture = read(
        entry("select 'a\n\n\r\nb'", zone="+02:00") + entry("select 2", 2, zone="+02:00")
    )
    assert capture.events[0].sql == "select 'a\n\n\r\nb'"
    assert capture.events[1].start_us - capture.events[0].start_us == 1_000_000
    assert capture.events[0].start_us == read(entry("x").replace("T10", "T08")).events[0].start_us


def test_cut_statement_never_runs(read):
    cut = entry("delete from t where id=1")[: -len(" where id=1;\n")]
    capture = read(cut)
    assert not capture.events and capture.notes["unfinished statement"] == 1
    glued = read(cut + entry("select 2", 2) + entry("select 3", 3))
    assert [e.sql for e in glued.events] == ["select 3"]


def test_other_format_is_not_glued_to_the_statement_before(read):
    other = entry("select 2", 2).replace("# Query_time", "# Thread_id: 7  Schema: x\n# Query_time")
    capture = read(entry("select 1") + other + entry("select 3", 3))
    assert "select 2" not in "".join(e.sql for e in capture.events)
    assert "select 3" in [e.sql for e in capture.events]
    assert capture.notes["unreadable entry"] == 1


def test_order_and_sessions(read):
    first = entry("select 1", 1) + entry("# administrator command: Quit", 2)
    second = entry("select 3", 3) + entry("select 4", 5, cost="4.000000")
    capture = read(second, first)
    assert [e.sql for e in capture.events] == ["select 1", "select 3", "select 4"]
    assert capture.events[0].session != capture.events[1].session
    # A statement never starts before the one before it in the same session ended.
    assert capture.events[2].start_us == capture.events[1].start_us + 100


def test_partial_log_is_noted(read):
    assert any("partial" in note for note in read(entry("select 1", cost="1.000000")).notes)
    assert not any("partial" in note for note in read(entry("select 1")).notes)


def test_source_is_required(tmp_path, monkeypatch, capsys):
    capture = load_slow_log([EXTRA])
    with pytest.raises(TargetRefused, match="host:port"):
        replay(capture, Target("127.0.0.1", 1, "u", "p"), allow_writes=False, label="x")
    monkeypatch.setenv("REPLAYSQL_PASSWORD", "x")
    args = ["replay", str(EXTRA), "--host", "localhost", "--port", "1", "--user", "u", "-o"]
    args.append(str(tmp_path / "out.json"))
    assert main(args) == 2
    assert "source" in capsys.readouterr().err
    assert main([*args, "--source", "127.0.0.1:1"]) == 2
    assert "captured from" in capsys.readouterr().err
    assert main([*args, "--source", "nonsense"]) == 2
    capsys.readouterr()
    assert main([*args, "--source", "no-such-host.invalid:3306"]) == 2
    assert "cannot resolve" in capsys.readouterr().err


def test_format_detection(capsys):
    proxysql = DATA / "proxysql-3.0.14.json"
    assert is_slow_log(EXTRA) and not is_slow_log(proxysql)
    assert main(["inspect", str(EXTRA)]) == 0
    assert "events: 38" in capsys.readouterr().out
    assert main(["inspect", str(EXTRA), str(proxysql)]) == 2


def test_shape_groups_the_same_statement():
    assert shape("select 1 /* trace=abc */ from `a#1`") == "select ? from `a#1`"
    assert shape("select /*+ MAX_EXECUTION_TIME(5) */ 1").startswith("select /*+")
    many = [shape(f"insert into t values {rows}") for rows in ("(1,2),(3,4)", "(1,2),(3,4),(5,6)")]
    assert many[0] == many[1] == "insert into t values (?, ...), ..."
    assert shape("select a --\nfrom t1") == "select a from t1"
    assert shape("select a --\nfrom t2") == "select a from t2"
    assert shape("select '-- no' , 2 -- tail") == "select ? , ?"
