"""Command line."""

from __future__ import annotations

import argparse
import json
import os
import sys
from pathlib import Path

from mysql.connector.errors import Error

from . import __version__
from .capture import classify, load
from .compare import compare, render
from .replay import FORMAT, Target, TargetRefused, is_incomplete, replay

PASSWORD = "MYSQL_REPLAY_PASSWORD"


def _parser() -> argparse.ArgumentParser:
    parser = argparse.ArgumentParser(prog="mysql-upgrade-replay")
    parser.add_argument("--version", action="version", version=__version__)
    commands = parser.add_subparsers(dest="command", required=True)

    inspect = commands.add_parser("inspect", help="show what a capture holds")
    run = commands.add_parser("replay", help="replay a capture on one server")
    for command in (inspect, run):
        command.add_argument("capture", nargs="+", type=Path, help="ProxySQL JSON event logs")
        command.add_argument("--only-user", help="keep only this captured user")
        command.add_argument(
            "--unsigned-ints",
            action="store_true",
            help="read negative integer parameters as wrapped unsigned values",
        )
    run.add_argument("--host", required=True)
    run.add_argument("--port", type=int, default=3306)
    run.add_argument("--user", required=True, help=f"the password is read from {PASSWORD}")
    run.add_argument("--allow-writes", action="store_true", help="also replay writes")
    run.add_argument("--label", help="name shown in the report")
    run.add_argument("-o", "--output", type=Path, required=True)

    report = commands.add_parser(
        "compare", help="compare two replays; exit 1 on regression, 2 if incomplete"
    )
    report.add_argument("base", type=Path)
    report.add_argument("new", type=Path)
    report.add_argument("--repeat", type=Path, help="second replay on a server equal to base")
    report.add_argument("--min-count", type=int, default=5, help="executions needed (5)")
    report.add_argument("--ratio", type=float, default=2.0, help="slower by this factor (2)")
    report.add_argument("--min-ms", type=float, default=1.0, help="and by this many ms (1)")
    return parser


def main(argv: list[str] | None = None) -> int:
    args = _parser().parse_args(argv)
    try:
        if args.command == "compare":
            return _compare(args)
        capture = load(args.capture, args.only_user, args.unsigned_ints)
        if args.command == "inspect":
            kinds: dict[str, int] = {}
            for event in capture.events:
                kind = classify(event.sql)
                kinds[kind] = kinds.get(kind, 0) + 1
            print(f"events: {len(capture.events)}  sessions: {len(capture.sessions())}")
            print(f"kinds: {kinds}\nservers: {sorted(capture.servers)}")
            print(f"notes: {dict(capture.notes)}")
            return 0
        if PASSWORD not in os.environ:
            raise ValueError(f"set {PASSWORD}")
        target = Target(args.host, args.port, args.user, os.environ[PASSWORD])
        label = args.label or f"{args.host}:{args.port}"
        result = replay(capture, target, allow_writes=args.allow_writes, label=label)
        args.output.write_text(json.dumps(result))
        done = sum(len(group["events"]) for group in result["digests"].values())
        print(f"{done} events on {result['version']}, notes: {result['notes']}")
        if is_incomplete(result):
            raise ValueError(
                f"incomplete replay: {result['executed']} of {result['expected']} events, "
                f"{result['session_failures']} sessions failed (check max_connections)"
            )
        return 0
    except (OSError, ValueError, TargetRefused, Error) as error:
        print(f"error: {error}", file=sys.stderr)
        return 2


def _compare(args: argparse.Namespace) -> int:
    paths = [args.base, args.new] + ([args.repeat] if args.repeat else [])
    sides = [json.loads(path.read_text()) for path in paths]
    base, new = sides[:2]
    for side in sides:
        if side.get("format") != FORMAT:
            raise ValueError("result file from another version of this tool")
    if len({side["capture"] for side in sides}) != 1:
        raise ValueError("the results come from different captures")
    findings = compare(
        base,
        new,
        repeat=sides[2] if args.repeat else None,
        ratio=args.ratio,
        min_ms=args.min_ms,
        min_count=args.min_count,
    )
    print(render(base, new, findings, sides[2] if args.repeat else None), end="")
    if any(is_incomplete(side) for side in sides):
        print("error: incomplete replay, see the top of the report", file=sys.stderr)
        return 2
    return 1 if any(finding.regression for finding in findings) else 0
