"""Command line: arguments, result files and exit codes."""

import errno
import json
import os

import pytest
from test_compare import FAST, side
from test_slowlog import entry

from replaysql import cli


@pytest.fixture
def password(monkeypatch):
    monkeypatch.setenv("REPLAYSQL_PASSWORD", "x")


def written(tmp_path, *sides):
    paths = []
    for i, one in enumerate(sides):
        paths.append(tmp_path / f"{i}.json")
        paths[-1].write_text(json.dumps(one))
    return [str(path) for path in paths]


def replay_args(*more, command="replay", log="x", output="o"):
    args = [command, str(log), "--host", "127.0.0.1", "--port", "1111", "--user", "u"]
    if command == "replay":
        args += ["-o", str(output)]
    return [*args, *more]


@pytest.mark.parametrize("command", ["check", "replay"])
def test_every_source_is_refused_as_a_target(tmp_path, password, capsys, command):
    log = tmp_path / "slow.log"
    log.write_text(entry("select 1"))
    sources = ["--source", "127.0.0.1:1111", "--source", "127.0.0.1:2222"]
    out = tmp_path / "o"
    assert cli.main(replay_args(*sources, command=command, log=log, output=out)) == 2
    assert "captured from" in capsys.readouterr().err


@pytest.mark.parametrize("flag", ["--ratio", "--min-ms", "--min-count"])
@pytest.mark.parametrize("value", ["nan", "inf", "-1", "x"])
def test_a_bad_threshold(flag, value, capsys):
    with pytest.raises(SystemExit) as stop:
        cli.main(["compare", "a", "b", flag, value])
    assert stop.value.code == 2
    assert flag in capsys.readouterr().err


@pytest.mark.parametrize("flag", ["--ratio", "--min-count"])
def test_a_threshold_of_zero(flag):
    with pytest.raises(SystemExit):
        cli.main(["compare", "a", "b", flag, "0"])


def test_no_minimum_of_milliseconds_is_allowed(tmp_path):
    assert cli.main(["compare", *written(tmp_path, side(FAST), side(FAST)), "--min-ms", "0"]) == 0


@pytest.mark.parametrize("value", ["30s", "0"])
def test_a_bad_timeout_says_what_is_accepted(value, capsys):
    with pytest.raises(SystemExit):
        cli.main(replay_args("--statement-timeout", value))
    err = capsys.readouterr().err
    assert "positive number of seconds" in err and "_seconds" not in err


@pytest.mark.parametrize(
    ("more", "message"),
    [
        (["--source", "nonsense"], "--source must be host:port"),
        (["--ssl-ca", "/nonexistent/ca"], "/nonexistent/ca"),
        (["-o", "/nonexistent/o.json"], "/nonexistent/o.json"),
        (None, "set REPLAYSQL_PASSWORD"),
    ],
)
def test_arguments_are_checked_before_the_load(monkeypatch, tmp_path, capsys, more, message):
    def load(args):
        raise AssertionError("the capture was loaded")

    monkeypatch.setattr(cli, "_load", load)
    if more is None:
        monkeypatch.delenv("REPLAYSQL_PASSWORD", raising=False)
    else:
        monkeypatch.setenv("REPLAYSQL_PASSWORD", "x")
    assert cli.main(replay_args(*(more or []), output=tmp_path / "o")) == 2
    err = capsys.readouterr().err
    assert message in err and "loaded" not in err


def test_a_bracketed_ipv6_source(monkeypatch, tmp_path, password):
    seen = []

    def check(capture, target, **options):
        seen.append(capture.servers)
        return []

    monkeypatch.setattr(cli, "check", check)
    monkeypatch.setattr(cli, "addresses", lambda host: {host} if host == "::1" else set())
    log = tmp_path / "slow.log"
    log.write_text(entry("select 1"))
    assert cli.main(replay_args("--source", "[::1]:3306", command="check", log=log)) == 0
    assert seen == [{"::1:3306"}]


@pytest.mark.parametrize("content", ["[]", '{"format": 4}'])
def test_a_wrong_json_file_gives_no_verdict(tmp_path, capsys, content):
    path = tmp_path / "a.json"
    path.write_text(content)
    assert cli.main(["compare", str(path), str(path)]) == 2
    assert f"{path}: not a replay result file" in capsys.readouterr().err


def test_an_unexpected_error_is_not_a_regression(monkeypatch, capsys):
    def broken(args):
        raise KeyError("boom")

    monkeypatch.setattr(cli, "_compare", broken)
    assert cli.main(["compare", "a", "b"]) == 2
    assert "Traceback" in capsys.readouterr().err


@pytest.mark.parametrize(
    "content", [b"", b"\n", b"\xff\xfe\x00", b'{"ts": 1}', b'"text"', b'{"format": 3}']
)
def test_a_wrong_input_file_is_named(tmp_path, capsys, content):
    [good] = written(tmp_path, side(FAST))
    bad = tmp_path / "bad.json"
    bad.write_bytes(content)
    assert cli.main(["compare", good, str(bad)]) == 2
    err = capsys.readouterr().err
    assert err.startswith(f"error: {bad}: ") and "Traceback" not in err


@pytest.mark.parametrize("writes", [(True, False), (False, True)])
def test_writes_on_one_side_give_no_verdict(tmp_path, capsys, writes):
    sides = [side(FAST, allow_writes=value) for value in writes]
    assert cli.main(["compare", *written(tmp_path, *sides)]) == 2
    assert "--allow-writes" in capsys.readouterr().err


def test_a_dangling_link_survives_the_output_check(tmp_path):
    link, real = tmp_path / "latest.json", tmp_path / "real.json"
    link.symlink_to(real)
    cli._check_output(link)
    assert link.is_symlink() and not real.exists()
    cli._write_private(link, "{}")
    assert link.is_symlink() and real.read_text() == "{}"


def full_disk(*args):
    raise OSError(errno.ENOSPC, "No space left on device")


def test_a_full_disk_keeps_the_old_file_and_a_copy(tmp_path, monkeypatch, capsys):
    folder, spare = tmp_path / "out", tmp_path / "spare"
    folder.mkdir()
    spare.mkdir()
    old = folder / "old.json"
    old.write_text('{"old": 1}')
    monkeypatch.setattr(cli.tempfile, "tempdir", str(spare))
    monkeypatch.setattr(cli.os, "fsync", full_disk)
    with pytest.raises(OSError, match="No space"):
        cli._save(old, '{"new": 2}')
    assert old.read_text() == '{"old": 1}' and list(folder.iterdir()) == [old]
    [copy] = spare.iterdir()
    assert copy.read_text() == '{"new": 2}' and copy.stat().st_mode & 0o777 == 0o600
    assert str(copy) in capsys.readouterr().err


@pytest.mark.skipif(os.geteuid() == 0, reason="root can write in any directory")
def test_a_file_in_a_read_only_directory_is_still_written(tmp_path):
    folder = tmp_path / "out"
    folder.mkdir()
    path = folder / "o.json"
    path.write_text("old")
    folder.chmod(0o500)
    try:
        cli._write_private(path, "{}")
    finally:
        folder.chmod(0o700)
    assert path.read_text() == "{}"


@pytest.mark.parametrize("code", [errno.EBUSY, errno.EROFS, errno.EPERM])
def test_a_file_that_cannot_be_replaced_is_written(tmp_path, monkeypatch, code):
    def refuse(*args):
        raise OSError(code, os.strerror(code))

    path = tmp_path / "o.json"
    path.write_text("old")
    monkeypatch.setattr(cli.os, "replace", refuse)
    cli._save(path, "{}")
    assert path.read_text() == "{}" and list(tmp_path.iterdir()) == [path]


def test_a_hard_link_sees_the_new_result(tmp_path):
    path, other = tmp_path / "o.json", tmp_path / "other.json"
    path.write_text("old")
    other.hardlink_to(path)
    cli._write_private(path, "{}")
    assert other.read_text() == "{}"


def test_the_group_of_the_old_file_is_kept(tmp_path):
    path = tmp_path / "o.json"
    path.write_text("old")
    groups = [group for group in os.getgroups() if group != path.stat().st_gid]
    for group in groups:
        try:
            os.chown(path, -1, group)
            break
        except OSError:
            continue
    else:
        pytest.skip("no second group to give the file")
    cli._write_private(path, "{}")
    assert path.stat().st_gid == group and path.read_text() == "{}"


def test_a_device_is_written_directly(monkeypatch):
    monkeypatch.setattr(cli.tempfile, "mkstemp", full_disk)
    cli._write_private(cli.Path(os.devnull), "{}")
