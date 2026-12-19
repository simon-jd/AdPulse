import asyncio
from contextlib import nullcontext
from types import SimpleNamespace

import pytest

from scripts import ingest_load as load
from scripts import ingest_matrix as matrix


def test_order_pairs_each_rate_and_reverses_each_repetition():
    units = dict(matrix.plan())
    assert len(units) == 14 + 25
    assert len([k for k in units if k.startswith("fault-")]) == 7
    assert len([k for k in units if k.startswith("drain-")]) == 7
    for rate in (20, 50, 100, 160, 240):
        for rep in range(1, 6):
            order = units[f"rate-{rate}-{rep}"]
            assert order == matrix.faults.MODES[::1 if rep % 2 else -1]


def test_cpu_clock_reads_process_user_and_system_at_both_boundaries(monkeypatch):
    ticks = iter([(31, 50), (72, 59)])
    clock = 80

    def stat(_):
        user, system = next(ticks)
        return f"42 (app ) process) S 1 2 3 4 5 6 7 8 9 10 {user} {system} 999 999"

    async def advance(delay):
        nonlocal clock
        clock += round(delay * load.SECOND)

    monkeypatch.setattr(load, "monotonic_ns", lambda: clock)
    monkeypatch.setattr(load.Path, "read_text", stat)
    monkeypatch.setattr(load.os, "sysconf", lambda _: 100)
    monkeypatch.setattr(asyncio, "sleep", advance)
    config = dict(start_ns=80, warmup=30, stop_ns=80 + 150 * load.SECOND)
    cpu = asyncio.run(load.sample_cpu(42, config))
    first, last = cpu["samples"]
    assert first["sampled_ns"] == 80 + 30 * load.SECOND
    assert last["sampled_ns"] == config["stop_ns"]
    assert load.cpu_cost(cpu, 2000) == 250
    assert load.cpu_cost(cpu, 0) is None
    last["sampled_ns"] += 100_000_001
    assert load.cpu_cost(cpu, 2000) is None


def result(mode="A0", rep=1):
    return dict(mode=mode, rate=20, repetition=rep, scheduled=2400, outcomes={"ack": 2400},
                ack_events_in_window=240000, ack_events_per_second=2000, ack_latency_ns={"p99": 10**9},
                rejected_fraction=0, failure_fraction=0, send_lag_ns={"p99": 20_000_000},
                trace_file_missing=False, transactions=dict(missing_acks=0, repeated_ids=0), qualifies=True)


@pytest.mark.parametrize("changes", [
    dict(ack_latency_ns={"p99": 10**9 + 1}), dict(ack_latency_ns=None),
    dict(ack_events_in_window=0), dict(failure_fraction=0.01), dict(send_lag_ns={"p99": 20_000_001}),
    dict(trace_file_missing=True), dict(transactions=dict(missing_acks=1, repeated_ids=0)),
    dict(transactions=dict(missing_acks=0, repeated_ids=1)),
])
def test_capacity_limits_include_timeouts_and_missing_evidence(changes):
    row = result()
    assert matrix.qualifies(dict(row, failure_fraction=0.00999))
    assert not matrix.qualifies(dict(row, **changes))


def test_bad_round_is_retained_and_disqualifies_the_cell():
    rows = [result(rep=i) for i in matrix.REPEATS]
    assert matrix.cell(rows)["sustainable"]
    rows[1].update(failure_fraction=0.01, outcomes=dict(ack=2376, timeout=24),
                   ack_events_per_second=1980, qualifies=False)
    assert matrix.cell(rows) == dict(passing_rounds=4, sustainable=False, events_per_second=2000)
    with pytest.raises(RuntimeError):
        matrix.cell(rows[:-1])
    with pytest.raises(RuntimeError):
        matrix.cell(rows[:-1] + [rows[0]])
    unit = [result(mode, 2) for mode in matrix.faults.MODES[::-1]]
    unit[-1] = rows[1]
    matrix.validate_unit("rate-20-2", unit)
    with pytest.raises(RuntimeError):
        matrix.validate_unit("rate-20-2", unit[:-1])


def test_fault_units_require_all_cases_and_drain_evidence():
    rows = [dict(mode="D", case=case, passed=True, drain_ns=123, missing_ack_events=0,
                 differences=0, missing=0, pending=0, duplicate_clean_events=0, duplicate_business_keys=0)
            for case in range(1, 6)]
    matrix.validate_unit("drain-D", rows[:2])
    matrix.validate_unit("fault-D", rows[2:])
    rows[0]["drain_ns"] = 0
    rows[4]["duplicate_business_keys"] = 1
    for key, bad in (("drain-D", rows[:2]), ("fault-D", rows[2:]), ("fault-D", rows[2:4])):
        with pytest.raises(RuntimeError):
            matrix.validate_unit(key, bad)


def test_paired_modes_receive_the_same_load_and_their_own_collector_pid(monkeypatch, tmp_path):
    arguments = []
    pids = iter([302, 303])

    async def fake_run(args):
        arguments.append(args)
        return dict(ack_events_in_window=0, transactions={})

    monkeypatch.setattr(matrix, "lab", lambda *a, **kw: nullcontext())
    monkeypatch.setattr(matrix, "create_topics", lambda: None)
    monkeypatch.setattr(matrix.faults, "require_quorum", lambda _: 1)
    monkeypatch.setattr(matrix.faults, "collector", lambda *a: nullcontext(SimpleNamespace(pid=next(pids))))
    monkeypatch.setattr(load, "run", fake_run)
    for mode in ("A0", "C"):
        assert not matrix.capacity(tmp_path / mode, mode, 100, 4)["qualifies"]
    a, b = arguments
    assert (a.warmup, a.seconds, a.timeout, a.max_in_flight) == (30, 120, 5, 512)
    assert a.rate == b.rate == 100 and a.seed == b.seed
    assert (a.collector_pid, b.collector_pid) == (302, 303)
    assert a.output != b.output and a.trace != b.trace


def test_failed_faults_are_saved_to_both_case_and_unit_reports(monkeypatch, tmp_path):
    def unavailable(_):
        raise TimeoutError("broker startup")

    monkeypatch.setenv("ADPULSE_CPUSET", "24-31")
    # Model the pinned Linux client independently of the test runner OS.
    monkeypatch.setattr(matrix.faults.os, "sched_getaffinity", lambda _: {24, 25}, raising=False)
    monkeypatch.setattr(matrix.faults, "lab_nodes", unavailable)
    path = tmp_path / "rows.jsonl"
    with path.open("x") as rows, pytest.raises(TimeoutError):
        matrix.faults.run(tmp_path, "A0", 3, False, rows)
    [row] = matrix.read_jsonl(path)
    assert not row["passed"] and row["error"] == "TimeoutError: broker startup"
    assert row["client_cpus"] == [24, 25]
    assert matrix.json.loads((tmp_path / row["run"] / "result.json").read_text()) == row


def test_load_report_joins_cpu_and_trace_to_the_measured_cohort(monkeypatch, tmp_path):
    args = SimpleNamespace(output=tmp_path / "client", url=matrix.URL, max_in_flight=512, timeout=5,
                           rate=1, warmup=1, seconds=1, seed=456, collector_pid=123, trace=tmp_path / "txn")

    async def cpu(pid, config):
        assert pid == args.collector_pid
        return dict(ticks_per_second=100, samples=[dict(target_ns=n, sampled_ns=n, ticks=t)
                                                   for n, t in [(load.SECOND, 9), (2 * load.SECOND, 11)]])

    async def drive(client, config, samples, output):
        for i in range(2):
            t = i * load.SECOND
            row = dict(index=i, due_ns=t, sent_ns=t, end_ns=t + 100, outcome="ack", batch_id=str(i))
            output.write(load.canonical(row) + "\n")
        args.trace.write_text(load.canonical(dict(batch_ids=["1"], events=100, started_ns=load.SECOND,
                                                  committed_ns=load.SECOND + 90, begin_ns=1, raw_flush_ns=37,
                                                  manifest_ns=2, commit_ns=50)) + "\n")

    monkeypatch.setattr(load, "templates", lambda _: [])
    monkeypatch.setattr(load, "monotonic_ns", lambda: 0)
    monkeypatch.setattr(load, "sample_cpu", cpu)
    monkeypatch.setattr(load, "drive", drive)
    row = asyncio.run(load.run(args))
    assert matrix.qualifies(row)
    assert row["cpu_ms_per_1000_events"] == 200
    assert row["ack_events_in_window"] == 100 and row["transactions"]["count"] == 1
    assert matrix.json.loads((args.output / "summary.json").read_text()) == row
