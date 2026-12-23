import json

import pytest

from replaysql.cli import main
from replaysql.compare import compare, render
from replaysql.replay import Target, TargetRefused, fingerprint, refuse_source


def step(key):
    return [{"table": "t", "type": "ref", "key": key, "key_len": "4", "rows": "1", "Extra": None}]


def side(events, key="k", **extra):
    group = {"sql": "select ?", "kind": "read", "events": events, "plans": {"0": step(key)}}
    return {
        "format": 4, "clock": "captured", "settings": {}, "window": [None, None],
        "statement_timeout": None,
        "capture": "c", "label": "x", "version": "8", "allow_writes": False,
        "session_failures": 0, "expected": 1, "executed": 1,
        "client_late_ms": {"p95": 0.0, "max": 0.0}, "status": {},
        "notes": {}, "digests": {"t|d": group},
    } | extra  # fmt: skip


def runs(ms, rows="aa"):
    return {str(i): [int(ms * 1000), 0, 1, rows, 0] for i in range(5)}


FAST = runs(0.1)


def test_same_is_clean():
    [finding] = compare(side(FAST), side(FAST))
    assert not finding.regression and finding.plans is None


def test_slower_with_other_plan():
    [finding] = compare(side(FAST), side(runs(9), key=None))
    assert finding.slower and finding.plans
    text = render(side(FAST), side(FAST), [finding])
    assert "SLOWER, PLAN CHANGED" in text


def test_small_absolute_change_is_ignored():
    [finding] = compare(side(FAST), side(runs(0.9)))
    assert not finding.slower


def test_plan_alone_is_not_a_regression():
    [finding] = compare(side(FAST), side(FAST, key="other"))
    assert finding.plans and not finding.regression


def test_few_executions_are_not_a_regression():
    one = {"0": [9000, 0, 1, "aa", 0]}
    assert not compare(side(FAST), side(one))[0].slower
    assert compare(side(FAST), side(one), min_count=1)[0].slower


def test_repeat_is_the_noise_floor():
    noisy, new = side(runs(6)), side(runs(9))
    assert compare(side(FAST), new)[0].slower
    assert not compare(side(FAST), new, repeat=noisy)[0].slower
    assert compare(side(FAST), side(runs(30)), repeat=noisy)[0].slower
    other = side(runs(0.1, "bb"))
    assert compare(side(FAST), other)[0].result_diff == 5
    assert compare(side(FAST), other, repeat=side(runs(0.1, "cc")))[0].result_diff == 0


def test_result_and_errors():
    [finding] = compare(side(FAST), side({"0": [100, 0, 1, "bb", 0]}))
    assert finding.result_diff == 1
    [finding] = compare(side(FAST), side({"0": [100, 1064, 0, "", 0]}))
    assert finding.new_errors == {1064: 1}
    failed = {"0": [100, 1054, 0, "", 1054]}
    [finding] = compare(side(failed), side(failed))
    assert not finding.regression


def test_fingerprint_order():
    assert fingerprint([(1,), (2,)], False) == fingerprint([(2,), (1,)], False)
    assert fingerprint([(1,), (2,)], True) != fingerprint([(2,), (1,)], True)


def test_source_is_refused():
    with pytest.raises(TargetRefused):
        refuse_source(Target("localhost", 3306, "u", ""), {"127.0.0.1:3306"})
    refuse_source(Target("127.0.0.1", 3307, "u", ""), {"127.0.0.1:3306"})


def test_exit_codes(tmp_path, capsys):
    base, slow, other = (tmp_path / name for name in ("a", "b", "c"))
    base.write_text(json.dumps(side(FAST)))
    slow.write_text(json.dumps(side(runs(9))))
    other.write_text(json.dumps(side(FAST, capture="z")))
    assert main(["compare", str(base), str(base)]) == 0
    assert main(["compare", str(base), str(slow)]) == 1
    assert main(["compare", str(base), str(other)]) == 2


def test_incomplete_replay_never_looks_clean(tmp_path, capsys):
    base, short = tmp_path / "a", tmp_path / "b"
    base.write_text(json.dumps(side(FAST)))
    short.write_text(json.dumps(side(FAST, session_failures=1)))
    assert main(["compare", str(base), str(short)]) == 2
    assert "INCOMPLETE" in capsys.readouterr().out
    assert main(["compare", str(base), str(base), "--repeat", str(short)]) == 2
    assert "INCOMPLETE" in capsys.readouterr().out


def test_results_do_not_fail_a_replay_with_writes():
    other = runs(0.1, "bb")
    assert compare(side(FAST), side(other))[0].regression
    [finding] = compare(side(FAST, allow_writes=True), side(other, allow_writes=True))
    assert finding.result_diff == 5 and not finding.regression


def test_error_seen_in_the_repeat_is_not_new():
    deadlock = side({"0": [100, 1213, 0, "", 0]})
    assert compare(side(FAST), deadlock)[0].new_errors == {1213: 1}
    assert not compare(side(FAST), deadlock, repeat=deadlock)[0].new_errors


def test_slow_statement_with_few_executions_is_listed():
    base, new = side(FAST), side({"0": [60_000_000, 0, 1, "aa", 0]})
    [finding] = compare(base, new)
    assert finding.few and not finding.regression
    text = render(base, new, [finding])
    assert "MAYBE SLOWER" in text and "1 had too few executions" in text


def outcomes(*errors, kind="read", captured=0):
    events = {str(i): [100, e, 0, "", captured] for i, e in enumerate(errors)}
    result = side(events)
    result["digests"]["t|d"]["kind"] = kind
    return result


def test_one_error_in_the_repeat_does_not_hide_many():
    base, new = side(runs(0.1)), outcomes(1213, 1213, 1213, 1213, 1213)
    few, many = outcomes(1213, 0, 0, 0, 0), outcomes(1213, 1213, 1213, 1213, 0)
    assert compare(base, new, repeat=few)[0].new_errors == {1213: 5}
    assert not compare(base, new, repeat=many)[0].new_errors


def test_a_failed_repeat_does_not_hide_another_result():
    failed = side({str(i): [100, 1213, 0, "", 0] for i in range(5)})
    [finding] = compare(side(FAST), side(runs(0.1, "bb")), repeat=failed)
    assert finding.result_diff == 5


def test_nothing_succeeded_on_base_is_no_verdict(tmp_path, capsys):
    denied = outcomes(*[1142] * 5)
    denied["digests"]["t|begin"] = {
        "sql": "begin", "kind": "session", "events": {"9": [10, 0, 0, "", 0]}, "plans": {}
    }  # fmt: skip
    path = tmp_path / "a"
    path.write_text(json.dumps(denied))
    assert main(["compare", str(path), str(path)]) == 2
    out = capsys.readouterr().out
    assert "NOTHING WAS TESTED" in out and "FAILED ON BOTH SIDES" in out and "1142 (5x)" in out


def test_new_failing_everything_is_still_a_regression(tmp_path, capsys):
    base, new = tmp_path / "a", tmp_path / "b"
    base.write_text(json.dumps(side(FAST)))
    new.write_text(json.dumps(outcomes(*[1142] * 5)))
    assert main(["compare", str(base), str(new)]) == 1


def test_an_error_of_the_original_run_is_not_listed():
    failed = outcomes(*[1054] * 5, captured=1054)
    assert not compare(failed, failed)[0].both_failed


def test_p95_is_not_the_maximum():
    base = {str(i): [100, 0, 1, "aa", 0] for i in range(20)}
    outlier = {**base, "19": [90_000, 0, 1, "aa", 0]}
    assert not compare(side(base), side(outlier))[0].slower


def test_behind_the_pace_is_reported():
    late = {"p95": 0.0, "max": 0.0, "behind_p95": 500.0}
    client, server = (side(FAST, client_late_ms={**late, "cpu": cpu}) for cpu in (0.95, 0.1))
    assert "latency is unreliable" in render(client, client, [])
    assert "behind the captured pace" in render(server, server, [])
    assert "unreliable" not in render(server, server, [])
