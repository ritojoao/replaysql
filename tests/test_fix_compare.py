from replaysql.compare import compare, render, report, verdict


def side(groups):
    return {
        "format": 4, "clock": "captured", "settings": {}, "window": [None, None],
        "statement_timeout": None, "capture": "c", "label": "x", "version": "8",
        "allow_writes": False, "session_failures": 0, "expected": 1, "executed": 1,
        "client_late_ms": {"p95": 0.0, "max": 0.0}, "status": {}, "notes": {},
        "digests": {
            key: {"sql": "select ?", "kind": "read", "events": events, "plans": {}}
            for key, events in groups.items()
        },
    }  # fmt: skip


def runs(*errors, first=0, us=100):
    return {str(first + i): [us, e, 0, "" if e else "aa", 0] for i, e in enumerate(errors)}


OK = runs(0, 0, 0, 0, 0)


def test_two_digests_of_one_shape_are_one_finding():
    base = side({"t|0xA": OK, "t|0xB": runs(0, 0, 0, 0, 0, first=5), "u|0xA": runs(0, first=10)})
    slow = side(
        {"t|0xA": runs(0, 0, 0, 0, 0, us=9000), "t|0xB": runs(0, 0, 0, 0, 0, first=5, us=9000)}
    )
    slow["digests"]["u|0xA"] = base["digests"]["u|0xA"]
    findings = compare(base, slow, repeat=base)
    assert len({f.id for f in findings}) == len(findings) == 2
    assert [f.count for f in findings] == [10, 1]
    assert findings[0].slower


def test_no_latency_is_shown_when_nothing_worked_on_both_sides():
    base, new = side({"t|d": OK}), side({"t|d": runs(*[1142] * 5)})
    findings = compare(base, new)
    text = render(base, new, findings)
    assert "there is no latency" in text and "Median" not in text
    [data] = report([base, new], findings, {})["findings"]
    assert data["timed_executions"] == 0 and data["median_ms"] == [0.0, 0.0]


def test_an_error_exactly_ratio_times_as_frequent_is_new():
    base, repeat = side({"t|d": OK}), side({"t|d": runs(1213, 0, 0, 0, 0)})
    new = side({"t|d": runs(1213, 1213, 0, 0, 0)})
    assert compare(base, new, repeat=repeat)[0].new_errors == {1213: 2}
    assert not compare(base, repeat, repeat=repeat, ratio=1)[0].new_errors


def test_a_statement_that_fails_only_on_base_is_not_a_pass():
    healthy = runs(0, 0, 0, 0, 0, first=5)
    base = side({"t|d": runs(*[1142] * 5), "u|d": healthy})
    new = side({"t|d": OK, "u|d": healthy})
    findings = compare(base, new)
    result = verdict([base, new], findings)
    assert (result.name, result.exit_code) == ("not_all_tested", 2)
    text = render(base, new, findings)
    assert "FAILED ON BASE ONLY" in text and "5 executions failed only on x" in text
    data = report([base, new], findings, {})["findings"]
    assert [f["failed_on_base"] for f in data if f["never_worked_on_base"]] == [{"1142": 5}]


def test_one_failure_on_base_keeps_the_exit_code():
    base, new = side({"t|d": runs(1213, 0, 0, 0, 0)}), side({"t|d": OK})
    findings = compare(base, new)
    assert findings[0].base_failed == {1213: 1}
    assert verdict([base, new], findings).exit_code == 0


def test_the_report_names_the_schema():
    base = side({"tenant_a|h": OK, "tenant_b|h": runs(0, 0, 0, 0, 0, first=5)})
    new = side(
        {
            "tenant_a|h": runs(0, 0, 0, 0, 0, us=9000),
            "tenant_b|h": runs(0, 0, 0, 0, 0, first=5, us=9000),
        }
    )
    text = render(base, new, compare(base, new))
    assert "Schema: tenant_a" in text and "Schema: tenant_b" in text
