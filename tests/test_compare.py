import json

import pytest

from mysql_upgrade_replay.cli import main
from mysql_upgrade_replay.compare import compare, render
from mysql_upgrade_replay.replay import Target, TargetRefused, fingerprint, refuse_source


def step(key):
    return [{"table": "t", "type": "ref", "key": key, "key_len": "4", "rows": "1", "Extra": None}]


def side(events, key="k", **extra):
    group = {"sql": "select ?", "kind": "read", "events": events, "plans": {"0": step(key)}}
    return {
        "format": 1, "capture": "c", "label": "x", "version": "8", "allow_writes": False,
        "session_failures": 0, "client_late_ms": {"p95": 0.0, "max": 0.0}, "status": {},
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
