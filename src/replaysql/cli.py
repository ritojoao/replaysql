"""Command line."""

from __future__ import annotations

import argparse
import errno
import json
import math
import os
import stat
import sys
import tempfile
import traceback
from pathlib import Path
from typing import Any

from mysql.connector.errors import Error

from . import __version__
from .capture import Capture, classify, load
from .check import FAIL, check
from .compare import compare, render, report, verdict
from .replay import FORMAT, Target, TargetRefused, addresses, is_incomplete, replay
from .slowlog import is_slow_log, load_slow_log
from .window import cut, parse_time, peak_sessions, show_time

PASSWORD = "REPLAYSQL_PASSWORD"
# What compare reads from a result file.
RESULT_KEYS = frozenset(
    "format capture label version allow_writes clock window statement_timeout settings "
    "session_failures expected executed client_late_ms status notes digests".split()
)


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="replaysql")
    parser.add_argument("--version", action="version", version=__version__)
    commands = parser.add_subparsers(dest="command", required=True)

    inspect = commands.add_parser("inspect", help="show what a capture holds")
    ready = commands.add_parser(
        "check",
        help="test a target without running the capture, exit 2 if it is not ready",
    )
    run = commands.add_parser("replay", help="replay a capture on one server")
    for command in (inspect, ready, run):
        command.add_argument("capture", nargs="+", type=Path, help="logs, format is detected")
        command.add_argument("--only-user", help="keep only this captured user")
        command.add_argument(
            "--unsigned-ints",
            action="store_true",
            help="ProxySQL only: read negative integer parameters as wrapped unsigned values",
        )
        command.add_argument(
            "--from",
            dest="begin",
            metavar="TIME",
            help="keep what starts at this time or later, such as 2026-01-31T10:00:00Z",
        )
        command.add_argument(
            "--to", dest="end", metavar="TIME", help="keep what starts before this time"
        )
    for command in (ready, run):
        command.add_argument("--host", required=True)
        command.add_argument("--port", type=int, default=3306)
        command.add_argument("--user", required=True, help=f"the password is read from {PASSWORD}")
        command.add_argument(
            "--ssl-ca",
            metavar="FILE",
            help="require TLS and a valid certificate for the name in --host; trust this CA too",
        )
        command.add_argument(
            "--source",
            metavar="HOST:PORT",
            action="append",
            default=[],
            help="server the log came from, never replayed on; required for a slow log; "
            "repeat for each server",
        )
        command.add_argument("--allow-writes", action="store_true", help="also replay writes")
        command.add_argument(
            "--statement-timeout",
            type=_seconds,
            metavar="SECONDS",
            help="stop a statement on the server after this time; it counts as an error",
        )
    run.add_argument(
        "--server-clock",
        action="store_true",
        help="let NOW() return the current time, not the time of the capture",
    )
    run.add_argument("--label", help="name shown in the report")
    run.add_argument("-o", "--output", type=Path, required=True)

    report = commands.add_parser(
        "compare", help="compare two replays; exit 1 on regression, 2 if there is no verdict"
    )
    report.add_argument("base", type=Path)
    report.add_argument("new", type=Path)
    report.add_argument("--repeat", type=Path, help="second replay on a server equal to base")
    report.add_argument("--min-count", type=_count, default=5, help="executions needed (5)")
    report.add_argument("--ratio", type=_factor, default=2.0, help="slower by this factor (2)")
    report.add_argument("--min-ms", type=_millis, default=1.0, help="and by this many ms (1)")
    report.add_argument("--json", action="store_true", help="print the report as JSON")
    return parser


def _number(text: str, wanted: str, zero: bool = False) -> float:
    try:
        value = float(text)
    except ValueError:
        value = math.nan
    if not (math.isfinite(value) and (value > 0 or (zero and value == 0))):
        raise argparse.ArgumentTypeError(f"{text!r} is not {wanted}")
    return value


def _seconds(text: str) -> float:
    return _number(text, "a positive number of seconds, such as 30 or 0.5")


def _factor(text: str) -> float:
    return _number(text, "a positive number, such as 2 or 1.5")


def _millis(text: str) -> float:
    return _number(text, "a number of milliseconds, 0 or more", zero=True)


def _count(text: str) -> int:
    try:
        value = int(text)
    except ValueError:
        value = 0
    if value < 1:
        raise argparse.ArgumentTypeError(f"{text!r} is not a whole number, 1 or more")
    return value


def _load(args: argparse.Namespace) -> Capture:
    # First, because a large capture takes long to read.
    begin, end = (None if text is None else parse_time(text) for text in (args.begin, args.end))
    capture = _read(args)
    return capture if begin is None and end is None else cut(capture, begin, end)


def _read(args: argparse.Namespace) -> Capture:
    slow = {is_slow_log(path) for path in args.capture} - {None}
    if not slow:
        raise ValueError("the capture is empty")
    if len(slow) > 1:
        raise ValueError("slow logs and ProxySQL logs cannot be mixed")
    if True not in slow:
        return load(args.capture, args.only_user, args.unsigned_ints)
    if args.unsigned_ints:
        raise ValueError("--unsigned-ints is only for ProxySQL logs")
    return load_slow_log(args.capture, args.only_user)


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        if args.command == "compare":
            return _compare(args)
        sources: list[str] = []
        if args.command != "inspect":
            # Before the load, because a large capture takes long to read.
            if PASSWORD not in os.environ:
                raise ValueError(f"set {PASSWORD}")
            sources = [_source(text) for text in args.source]
            if args.ssl_ca is not None:
                with open(args.ssl_ca, "rb"):
                    pass
            if args.command == "replay":
                _check_output(args.output)
        capture = _load(args)
        if args.command == "inspect":
            kinds: dict[str, int] = {}
            for event in capture.events:
                kind = classify(event.sql)
                kinds[kind] = kinds.get(kind, 0) + 1
            print(f"events: {len(capture.events)}  sessions: {len(capture.sessions())}")
            print(f"kinds: {kinds}\nservers: {sorted(capture.servers)}")
            if capture.events:
                fastest = min(event.duration_us for event in capture.events) / 1e3
                print(f"fastest statement: {fastest:.3f} ms")
                first, last = capture.events[0].start_us, capture.events[-1].start_us
                print(f"first: {show_time(first)}  last: {show_time(last)}")
                print(f"seconds: {(last - first) / 1e6:.1f}")
                print(f"most sessions at once: {peak_sessions(capture.events)}")
            print(f"notes: {dict(capture.notes)}")
            return 0
        capture.servers.update(sources)
        target = Target(args.host, args.port, args.user, os.environ[PASSWORD], args.ssl_ca)
        if args.command == "check":
            lines = check(
                capture,
                target,
                allow_writes=args.allow_writes,
                statement_timeout=args.statement_timeout,
            )
            for level, text in lines:
                print(f"{level:5} {text}")
            return 2 if any(level == FAIL for level, _ in lines) else 0
        label = args.label or f"{args.host}:{args.port}"
        result = replay(
            capture,
            target,
            allow_writes=args.allow_writes,
            label=label,
            server_clock=args.server_clock,
            statement_timeout=args.statement_timeout,
        )
        _save(args.output, json.dumps(result))
        done = sum(len(group["events"]) for group in result["digests"].values())
        print(f"{done} events on {result['version']}, notes: {result['notes']}")
        if is_incomplete(result):
            raise ValueError(
                f"incomplete replay: {result['executed']} of {result['expected']} events, "
                f"{result['session_failures']} sessions failed or stopped early "
                "(check max_connections)"
            )
        return 0
    except (OSError, ValueError, TargetRefused, Error) as error:
        print(f"error: {error}", file=sys.stderr)
        return 2
    except Exception:
        # Python would exit with 1, which means a regression.
        traceback.print_exc()
        return 2


def _source(text: str) -> str:
    """One --source as host:port, without the brackets of an IPv6 address."""
    host, _, port = text.rpartition(":")
    if host.startswith("[") and host.endswith("]"):
        host = host[1:-1]
    if not host or not port.isdigit():
        raise ValueError("--source must be host:port")
    if not addresses(host):
        raise ValueError(f"cannot resolve --source {host}, give its IP address")
    return f"{host}:{port}"


def _check_output(path: Path) -> None:
    """Fail before the replay, not after hours of it. An existing file keeps its content."""
    existed = path.exists()
    with path.open("a"):
        pass
    if not existed:
        path.resolve().unlink()  # the file made here, not a link to it


def _save(path: Path, text: str) -> None:
    """Write the result. If that fails, keep a copy so that the measurements are not lost."""
    try:
        _write_private(path, text)
    except OSError:
        copy = None
        try:
            handle, copy = tempfile.mkstemp(prefix="replaysql-", suffix=".json")
            with os.fdopen(handle, "w") as out:
                out.write(text)
        except OSError:
            if copy is not None:
                os.unlink(copy)
        else:
            print(f"the result was saved to {copy} instead", file=sys.stderr)
        raise


def _write_private(path: Path, text: str) -> None:
    """The result holds statement shapes, schema names and plans."""
    # A device, a pipe or /dev/stdout cannot be replaced by another file.
    special = os.path.abspath(path).startswith(("/dev/", "/proc/"))
    # A new file would leave the other names of a hard link with the old content.
    linked = path.is_file() and path.stat().st_nlink > 1
    if not special and not linked and (path.is_file() or not path.exists()):
        try:
            _replace(path.resolve(), text)
            return
        except OSError as error:
            # The file can be written but not replaced, such as a mounted file. A full disk
            # is not one of these: writing in place would empty the old result.
            if error.errno not in (errno.EACCES, errno.EPERM, errno.EBUSY, errno.EROFS):
                raise
    with os.fdopen(os.open(path, os.O_WRONLY | os.O_CREAT | os.O_TRUNC, 0o600), "w") as handle:
        if stat.S_ISREG(os.fstat(handle.fileno()).st_mode):
            try:
                path.chmod(0o600)
            except PermissionError:  # another owner's file; keep the measurements
                print(f"warning: cannot make {path} private", file=sys.stderr)
        handle.write(text)


def _replace(path: Path, text: str) -> None:
    """Put a complete private file at path, or leave what is there."""
    handle, name = tempfile.mkstemp(dir=path.parent, prefix=".replaysql-", suffix=".tmp")
    try:
        with os.fdopen(handle, "w") as out:
            if path.exists() and hasattr(os, "fchown"):  # the owner stays, also under sudo
                old = path.stat()
                os.fchown(out.fileno(), old.st_uid, old.st_gid)
            out.write(text)
            out.flush()
            os.fsync(out.fileno())
        os.replace(name, path)
    finally:
        Path(name).unlink(missing_ok=True)


def _result(path: Path) -> dict[str, Any]:
    wrong = f"{path}: not a replay result file, pass the file written by replay -o"
    try:
        side = json.loads(path.read_text())
    except (json.JSONDecodeError, UnicodeDecodeError):
        raise ValueError(wrong) from None
    if not isinstance(side, dict) or "format" not in side:
        raise ValueError(wrong)
    if side["format"] != FORMAT:
        raise ValueError(f"{path}: written by another version of replaysql, run that replay again")
    if not RESULT_KEYS <= side.keys():
        raise ValueError(wrong)
    return side


def _compare(args: argparse.Namespace) -> int:
    paths = [args.base, args.new] + ([args.repeat] if args.repeat else [])
    sides = [_result(path) for path in paths]
    base, new = sides[:2]
    if len({side["capture"] for side in sides}) != 1:
        raise ValueError("the results come from different captures")
    if len({side["clock"] for side in sides}) != 1:
        raise ValueError("only some of the results used --server-clock, so NOW() differs")
    if len({side["statement_timeout"] for side in sides}) != 1:
        raise ValueError("the results used different values of --statement-timeout")
    if base["allow_writes"] != new["allow_writes"]:
        raise ValueError("only one of base and new used --allow-writes, replay both the same way")
    if args.repeat:
        for name in ("version", "allow_writes"):
            if sides[2][name] != base[name]:
                raise ValueError(f"--repeat must be a second run like base, but {name} differs")
        if sides[2] in (base, new):
            raise ValueError("--repeat has the same content as another result, not a second run")
    findings = compare(
        base,
        new,
        repeat=sides[2] if args.repeat else None,
        ratio=args.ratio,
        min_ms=args.min_ms,
        min_count=args.min_count,
    )
    if args.json:
        limits = {"ratio": args.ratio, "min_ms": args.min_ms, "min_count": args.min_count}
        print(json.dumps(report(sides, findings, limits), indent=2))
    else:
        print(render(base, new, findings, sides[2] if args.repeat else None), end="")
    result = verdict(sides, findings)
    if result.message:
        print(f"error: {result.message}", file=sys.stderr)
    return result.exit_code
