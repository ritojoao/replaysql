"""Compare two replays of the same capture."""

from __future__ import annotations

import hashlib
import math
from collections import Counter
from dataclasses import dataclass, field
from typing import Any

from . import __version__
from .replay import CLIENT_ERROR, TIMED_OUT, is_incomplete
from .slowlog import UNKNOWN_ERRORS


@dataclass
class Finding:
    key: str
    sql: str
    count: int
    base_ms: float
    new_ms: float
    base_p95: float
    new_p95: float
    base_total: float = 0  # ms, over the executions that worked on both sides
    new_total: float = 0
    slower: bool = False
    faster: bool = False
    few: bool = False  # too few executions for a latency verdict
    maybe_slower: bool = False
    static: bool = True  # no writes were replayed, so both sides read the same data
    result_diff: int = 0
    rows_diff: int = 0
    new_errors: dict[int, int] = field(default_factory=dict)
    both_failed: dict[int, int] = field(default_factory=dict)  # base errno, not in the capture
    never_ran: bool = False  # no execution worked on either side, and the capture shows no reason
    base_failed: dict[int, int] = field(default_factory=dict)  # worked on new, not in the capture
    never_on_base: bool = False  # no execution worked on base, so nothing was compared
    timed: int = 0  # executions that worked on both sides, behind the latency numbers
    plans: tuple[list[Any], list[Any]] | None = None

    @property
    def regression(self) -> bool:
        return self.slower or bool(self.new_errors or (self.static and self.result_diff))

    @property
    def added_ms(self) -> float:
        return self.new_total - self.base_total

    @property
    def ratio(self) -> float:
        return self.new_ms / max(self.base_ms, 0.001)

    @property
    def id(self) -> str:
        """The same for one schema and statement shape in every capture."""
        text = f"{self.key.partition('|')[0]}\0{self.sql}"
        return hashlib.sha256(text.encode()).hexdigest()[:16]


@dataclass(frozen=True)
class Verdict:
    name: str
    exit_code: int
    message: str = ""


def _at(values: list[int], share: float) -> float:
    ordered = sorted(values)
    return ordered[math.ceil(len(ordered) * share) - 1] / 1e3


def _access(plan: list[dict[str, Any]]) -> list[tuple[Any, ...]]:
    # Row estimates and Extra change between versions without a different access path.
    return [tuple(step[name] for name in ("table", "type", "key", "key_len")) for step in plan]


def _merged(side: dict[str, Any], keys: list[str]) -> dict[str, Any] | None:
    found = [side["digests"][key] for key in keys if key in side["digests"]]
    if not found:
        return None
    return {
        **found[0],
        "events": {i: event for group in found for i, event in group["events"].items()},
        "plans": {i: plan for group in found for i, plan in group["plans"].items()},
    }


def compare(
    base: dict[str, Any],
    new: dict[str, Any],
    *,
    repeat: dict[str, Any] | None = None,
    ratio: float = 2.0,
    min_ms: float = 1.0,
    min_count: int = 5,
) -> list[Finding]:
    """Compare new with base.

    `repeat` is a second replay on a server equal to base. What differs between those two is
    noise, so a statement must be slower than both, its rows must agree between them, and an
    error seen in the repeat is new only when it is `ratio` times as frequent.
    """
    # ProxySQL can give two digests to one shape, and a finding has one id for each shape.
    groups: dict[tuple[str, str], list[str]] = {}
    for key, group in base["digests"].items():
        groups.setdefault((key.partition("|")[0], group["sql"]), []).append(key)
    findings = []
    for keys in groups.values():
        key = keys[0]
        old, current = _merged(base, keys), _merged(new, keys)
        if old is None or current is None:
            continue
        shared = [i for i in old["events"] if i in current["events"]]
        if not shared:
            continue
        pairs = [(old["events"][i], current["events"][i]) for i in shared]
        ok = [(a, b) for a, b in pairs if not a[1] and not b[1]]
        times_a = [a[0] for a, _ in ok] or [0]
        times_b = [b[0] for _, b in ok] or [0]
        finding = Finding(
            key=key,
            sql=old["sql"],
            count=len(shared),
            base_ms=_at(times_a, 0.5),
            new_ms=_at(times_b, 0.5),
            base_p95=_at(times_a, 0.95),
            new_p95=_at(times_b, 0.95),
            base_total=sum(times_a) / 1e3,
            new_total=sum(times_b) / 1e3,
            few=len(ok) < min_count,
            timed=len(ok),
            static=not (base["allow_writes"] or new["allow_writes"]),
        )
        repeated = _merged(repeat, keys) if repeat else None
        again = repeated["events"] if repeated else {}
        times_r = [again[i][0] for i in shared if i in again and not again[i][1]]
        slow_ms = max(finding.base_ms, _at(times_r, 0.5) if times_r else 0)
        slow_p95 = max(finding.base_p95, _at(times_r, 0.95) if times_r else 0)
        fast_ms = min(finding.base_ms, _at(times_r, 0.5) if times_r else finding.base_ms)
        if finding.few:
            finding.maybe_slower = _worse(slow_ms, finding.new_ms, ratio, min_ms)
        else:
            finding.slower = _worse(slow_ms, finding.new_ms, ratio, min_ms) or (
                len(ok) >= 20 and _worse(slow_p95, finding.new_p95, ratio, min_ms)
            )
            finding.faster = _worse(finding.new_ms, fast_ms, ratio, min_ms)
        for i in shared:
            a, b, r = old["events"][i], current["events"][i], again.get(i)
            if r is not None and r[1]:
                r = None  # a failed execution says nothing about rows
            if a[3] and b[3] and a[3] != b[3] and (r is None or r[3] == a[3]):
                finding.result_diff += 1
            if not (a[1] or b[1] or a[3]) and a[2] != b[2] and (r is None or r[2] == a[2]):
                finding.rows_diff += 1
        errors = Counter(b[1] for a, b in pairs if b[1] and b[1] != a[1])
        noise = Counter(
            again[i][1] for i in shared if i in again and again[i][1] != old["events"][i][1]
        )
        finding.new_errors = {
            n: c for n, c in errors.items() if c > noise[n] and c >= noise[n] * ratio
        }
        finding.both_failed = dict(Counter(a[1] for a, b in pairs if a[1] and b[1] and not a[4]))
        finding.never_ran = (
            old["kind"] != "session"
            and bool(finding.both_failed)
            and all(a[1] and b[1] for a, b in pairs)
        )
        finding.base_failed = dict(
            Counter(a[1] for a, b in pairs if a[1] and not b[1] and not a[4])
        )
        finding.never_on_base = (
            old["kind"] != "session" and bool(finding.base_failed) and all(a[1] for a, _ in pairs)
        )
        for i, plan in old["plans"].items():
            other = current["plans"].get(i)
            if other is not None and _access(plan) != _access(other):
                finding.plans = (plan, other)
                break
        findings.append(finding)
    findings.sort(key=lambda f: (not f.regression, f.plans is None, -f.added_ms))
    return findings


def proves_nothing(base: dict[str, Any]) -> bool:
    """Whether base ran reads or writes and not one of them succeeded."""
    groups = [g for g in base["digests"].values() if g["kind"] != "session" and g["events"]]
    return bool(groups) and all(e[1] for g in groups for e in g["events"].values())


def verdict(sides: list[dict[str, Any]], findings: list[Finding]) -> Verdict:
    """The one answer behind the exit code and the JSON report. `sides` starts with base."""
    if any(is_incomplete(side) for side in sides):
        return Verdict("incomplete", 2, "incomplete replay, see the top of the report")
    if proves_nothing(sides[0]):
        return Verdict("nothing_tested", 2, "every read and write failed on base, nothing tested")
    if any(finding.regression for finding in findings):
        return Verdict("regression", 1)
    if never := sum(finding.never_ran for finding in findings):
        return Verdict("not_all_tested", 2, f"{never} statements never worked on either side")
    if never := sum(finding.never_on_base for finding in findings):
        return Verdict("not_all_tested", 2, f"{never} statements never worked on base")
    return Verdict("no_regression", 0)


REPORT_VERSION = 1


def report(
    sides: list[dict[str, Any]], findings: list[Finding], limits: dict[str, float]
) -> dict[str, Any]:
    """The comparison as data. A new `schema_version` means that a field changed its meaning."""
    base, new = sides[:2]
    repeat = sides[2] if len(sides) > 2 else None
    result = verdict(sides, findings)
    about = ("label", "version", "expected", "executed", "session_failures", "status", "notes")
    return {
        "schema_version": REPORT_VERSION,
        "tool_version": __version__,
        "verdict": result.name,
        "exit_code": result.exit_code,
        "message": result.message,
        "limits": limits,
        "capture": base["capture"],
        "window": base["window"],
        "statement_timeout": base["statement_timeout"],
        "base": {name: base[name] for name in about},
        "new": {name: new[name] for name in about},
        "repeat": {name: repeat[name] for name in about} if repeat else None,
        "warnings": [
            line.removeprefix("> ").replace("**", "")
            for line in _warnings(base, new, repeat)
            if line
        ],
        "settings": [{"name": name, "base": a, "new": b} for name, a, b in _different(base, new)],
        "findings": [_as_data(finding) for finding in findings],
    }


def _as_data(f: Finding) -> dict[str, Any]:
    return {
        "id": f.id,
        "schema": f.key.partition("|")[0],
        "sql": f.sql,
        "regression": f.regression,
        "tags": [tag.lower().replace(",", "").replace(" ", "_") for tag in _tags(f)],
        "executions": f.count,
        "median_ms": [f.base_ms, f.new_ms],
        "p95_ms": [f.base_p95, f.new_p95],
        "total_ms": [round(f.base_total, 3), round(f.new_total, 3)],
        "different_results": f.result_diff,
        "different_row_counts": f.rows_diff,
        "new_errors": {_error(n): count for n, count in f.new_errors.items()},
        "failed_on_both": {_error(n): count for n, count in f.both_failed.items()},
        "never_worked": f.never_ran,
        "failed_on_base": {_error(n): count for n, count in f.base_failed.items()},
        "never_worked_on_base": f.never_on_base,
        "timed_executions": f.timed,
        "plans": {"base": f.plans[0], "new": f.plans[1]} if f.plans else None,
    }


def _error(number: int) -> str:
    return {TIMED_OUT: "timeout", CLIENT_ERROR: "client error"}.get(number, str(number))


def _worse(before: float, after: float, ratio: float, min_ms: float) -> bool:
    return after >= before * ratio and after - before >= min_ms


def render(
    base: dict[str, Any],
    new: dict[str, Any],
    findings: list[Finding],
    repeat: dict[str, Any] | None = None,
) -> str:
    bad = [f for f in findings if f.regression]
    out = [
        f"# {base['label']} ({base['version']}) vs {new['label']} ({new['version']})",
        "",
        f"{len(findings)} statements compared, {len(bad)} with a regression, "
        f"{sum(f.plans is not None for f in findings)} with a different plan. "
        f"{sum(f.few for f in findings)} had too few executions for a latency verdict.",
        "",
        f"Time in statements that worked on both sides: "
        f"{_total(sum(f.base_total for f in findings))} to "
        f"{_total(sum(f.new_total for f in findings))}. "
        "In each group below, the statement that added the most time comes first.",
        "",
    ]
    if any(base["window"]):
        begin = base["window"][0] or "the start of the capture"
        end = base["window"][1] or "its end"
        out += [f"Only the traffic from {begin} to {end} was replayed.", ""]
    if base["statement_timeout"] is not None:
        out += [f"Statements were stopped after {base['statement_timeout']:g} s.", ""]
    warnings = _warnings(base, new, repeat)
    untested = sum(sum(f.both_failed.values()) for f in findings)
    if untested:
        warnings = [
            f"> **{untested} executions failed on both sides** and the capture shows no error for "
            "them, so they were not tested. They are listed below."
            + (
                " This slow log was written with log_slow_extra off, so it does not say whether "
                "they also failed on the source."
                if base["notes"].get(UNKNOWN_ERRORS)
                else ""
            ),
            *(warnings or [""]),
        ]
    if only_base := sum(sum(f.base_failed.values()) for f in findings):
        warnings = [
            f"> **{only_base} executions failed only on {base['label']}** and the capture shows "
            "no error for them, so they were not compared. They are listed below.",
            *(warnings or [""]),
        ]
    out += warnings
    for finding in findings:
        if _tags(finding):
            out += _section(finding)
    out += _settings(base, new, repeat)
    out += ["## Server counters during the replay", "", "| Counter | Base | New |", "|---|---|---|"]
    out += [f"| {n} | {v} | {new['status'].get(n, '')} |" for n, v in base["status"].items()]
    notes = sorted(set(base["notes"]) | set(new["notes"]))
    if notes:
        out += ["", "## Notes", "", "| Reason | Base | New |", "|---|---|---|"]
        out += [f"| {n} | {base['notes'].get(n, 0)} | {new['notes'].get(n, 0)} |" for n in notes]
    return "\n".join(out) + "\n"


def _total(ms: float) -> str:
    return f"{ms / 1e3:.2f} s" if abs(ms) >= 1000 else f"{ms:.2f} ms"


def _flat(settings: dict[str, str]) -> dict[str, str]:
    """Settings by name, with one line for each optimizer switch."""
    flat = {name: value for name, value in settings.items() if name != "optimizer_switch"}
    for switch in settings.get("optimizer_switch", "").split(","):
        name, _, value = switch.partition("=")
        if name:
            flat[f"optimizer_switch: {name}"] = value
    return flat


def _different(one: dict[str, Any], other: dict[str, Any]) -> list[tuple[str, str, str]]:
    a, b = _flat(one["settings"]), _flat(other["settings"])
    return [
        (name, a.get(name, "(none)"), b.get(name, "(none)"))
        for name in sorted(set(a) | set(b))
        if a.get(name) != b.get(name)
    ]


def _settings(
    base: dict[str, Any], new: dict[str, Any], repeat: dict[str, Any] | None
) -> list[str]:
    out = []
    for other, title in ((new, "Server settings that differ"), (repeat, "Repeat is not like base")):
        if other is not None and (rows := _different(base, other)):
            out += [f"## {title}", "", f"| Setting | {base['label']} | {other['label']} |"]
            out += ["|---|---|---|"]
            out += [f"| {name} | {a or '(empty)'} | {b or '(empty)'} |" for name, a, b in rows]
            out.append("")
    return out


def _warnings(
    base: dict[str, Any], new: dict[str, Any], repeat: dict[str, Any] | None
) -> list[str]:
    out = []
    for side in (base, new, repeat):
        if side is None:
            continue
        if side["client_late_ms"]["p95"] > 20:
            out.append(
                f"> **Latency is unreliable for {side['label']}:** the replay client woke up "
                f"{side['client_late_ms']['p95']} ms late (p95)."
            )
        behind, cpu = (side["client_late_ms"].get(name, 0) for name in ("behind_p95", "cpu"))
        if behind > 20:
            out.append(
                f"> **{side['label']} ran {behind} ms behind the captured pace (p95).** "
                + (
                    f"The replay client used {cpu:.0%} of one CPU core, so it is probably the "
                    "limit and latency is unreliable."
                    if cpu >= 0.8
                    else f"The replay client used {cpu:.0%} of one CPU core, so look at the "
                    "server, the network and other load on the client machine."
                )
            )
        if is_incomplete(side):
            out.append(
                f"> **INCOMPLETE, do not trust this report:** {side['label']} ran "
                f"{side['executed']} of {side['expected']} events and "
                f"{side['session_failures']} sessions failed."
            )
    if proves_nothing(base):
        out.append(
            f"> **NOTHING WAS TESTED:** every read and write failed on {base['label']}. "
            "Check the schemas and the grants of the replay user."
        )
    if base["allow_writes"] != new["allow_writes"]:
        out.append("> **One side replayed writes and the other did not.**")
    return [*out, ""] if out else []


def _tags(f: Finding) -> list[str]:
    return [
        name
        for name, on in (
            ("SLOWER", f.slower),
            ("MAYBE SLOWER, TOO FEW EXECUTIONS", f.maybe_slower),
            ("FASTER", f.faster),
            ("DIFFERENT RESULT", f.result_diff),
            ("NEW ERROR", f.new_errors),
            ("FAILED ON BOTH SIDES", f.both_failed),
            ("FAILED ON BASE ONLY", f.base_failed),
            ("PLAN CHANGED", f.plans),
            ("DIFFERENT ROW COUNT", f.rows_diff),
        )
        if on
    ]


def _section(f: Finding) -> list[str]:
    sql = f.sql if len(f.sql) <= 300 else f.sql[:300] + " ..."
    out = [f"## {', '.join(_tags(f))}", ""]
    if schema := f.key.partition("|")[0]:
        out += [f"Schema: {schema}", ""]
    out += ["```sql", sql, "```", ""]
    out.append(
        f"{f.count} executions. Median {f.base_ms:.2f} ms to {f.new_ms:.2f} ms ({f.ratio:.1f}x). "
        f"p95 {f.base_p95:.2f} ms to {f.new_p95:.2f} ms. "
        f"Total {_total(f.base_total)} to {_total(f.new_total)}."
        if f.timed
        else f"{f.count} executions. None worked on both sides, so there is no latency."
    )
    if f.result_diff:
        out.append(
            f"{f.result_diff} executions returned different rows."
            + ("" if f.static else " Writes were replayed, so timing alone can cause this.")
        )
    if f.rows_diff:
        out.append(f"{f.rows_diff} executions returned or changed a different number of rows.")
    if f.new_errors:
        errors = ", ".join(f"{_error(n)} ({count}x)" for n, count in f.new_errors.items())
        out.append(f"New errors: {errors}.")
    if f.both_failed:
        errors = ", ".join(f"{_error(n)} ({count}x)" for n, count in f.both_failed.items())
        out.append(f"Failed on both sides, errors on base: {errors}.")
    if f.base_failed:
        errors = ", ".join(f"{_error(n)} ({count}x)" for n, count in f.base_failed.items())
        out.append(f"Failed only on base: {errors}.")
    if f.plans:
        out += [
            "",
            "| Side | Table | Type | Key | Key length | Rows |",
            "|---|---|---|---|---|---|",
        ]
        for side, plan in zip(("base", "new"), f.plans, strict=True):
            for step in plan:
                cells = [step[n] or "-" for n in ("table", "type", "key", "key_len", "rows")]
                out.append(f"| {side} | {' | '.join(cells)} |")
    return [*out, ""]
