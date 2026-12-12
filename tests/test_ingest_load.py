import asyncio
import io
import json
from unittest.mock import Mock

import httpx
import pytest

from adpulse import collector
from adpulse.common import read_jsonl, validator
from scripts import ingest_load as load


def test_generator_batches_are_linked_and_distinct():
    samples = load.templates(1788696000000)
    ids = set()
    validate = validator().validate
    for index in (0, 1, len(samples)):
        client, body = load.payload(samples, 712, index)
        data = json.loads(body)
        assert client == data["client_batch_id"] == f"load-712-{index}"
        assert len(data["events"]) == 100
        impressions, clicks = set(), set()
        for event in data["events"]:
            validate(event)
            assert event["event_id"] not in ids
            ids.add(event["event_id"])
            if event["event_type"] == "impression":
                impressions.add(event["impression_id"])
            elif event["event_type"] == "click":
                assert event["impression_id"] in impressions
                clicks.add(event["click_id"])
            else:
                assert event["click_id"] in clicks


def test_open_loop_does_not_wait_or_shift_arrivals_at_capacity(monkeypatch):
    # Hold both HTTP attempts until the scheduler has visited every deadline.
    now = 0
    sleep = asyncio.sleep
    release = asyncio.Event()

    async def advance(seconds):
        nonlocal now
        now += round(seconds * load.SECOND)
        if now == load.SECOND:
            release.set()
        await sleep(0)

    async def respond(request):
        await request.extensions["trace"]("http11.send_request_headers.started", {})
        await release.wait()
        if json.loads(request.content)["client_batch_id"] == "load-7-0":
            raise httpx.ReadTimeout("no response")
        return httpx.Response(503)

    async def run():
        config = dict(rate=4, warmup=0, seconds=1, start_ns=0, stop_ns=load.SECOND,
                      seed=7, timeout=2, max_in_flight=2)
        log = io.StringIO()
        async with httpx.AsyncClient(base_url="http://collector", transport=httpx.MockTransport(respond)) as client:
            await load.drive(client, config, [b"[]"], log)
        return sorted(map(json.loads, log.getvalue().splitlines()), key=lambda r: r["index"])

    monkeypatch.setattr(load, "monotonic_ns", lambda: now)
    monkeypatch.setattr(asyncio, "sleep", advance)
    rows = asyncio.run(run())
    assert [r["due_ns"] for r in rows] == [0, 250_000_000, 500_000_000, 750_000_000]
    assert [r["outcome"] for r in rows] == ["timeout", "rejected", "client_limit", "client_limit"]
    assert rows[0]["sent_ns"] < rows[1]["sent_ns"] < rows[0]["end_ns"]
    assert rows[2]["sent_ns"] is rows[3]["sent_ns"] is None


def test_http_status_alone_is_not_an_ack():
    row = dict(client_batch_id="load-7-0")
    ack = dict(client_batch_id="load-7-0", batch_id="one", accepted=100, manifest_sha256="a" * 64,
               receipt_ids=[f"one:{i}" for i in range(100)])
    assert load.classify(row, httpx.Response(202, json=ack)) == "ack"
    for broken in (dict(ack, accepted=1), dict(ack, client_batch_id="other"), dict(ack, receipt_ids=[]), {}):
        assert load.classify(row.copy(), httpx.Response(202, json=broken)) == "invalid_ack"
    assert load.classify({}, httpx.Response(500)) == "http_error"


def test_completion_window_and_scheduled_cohort_are_distinct():
    second = load.SECOND
    config = dict(start_ns=0, warmup=1, rate=2, seconds=2, stop_ns=3 * second)
    rows = [dict(index=i, due_ns=i * second // 2, sent_ns=i * second // 2 + 10,
                 outcome="ack", batch_id=str(i), end_ns=end)
            for i, end in enumerate([100, second, second + 100, 2 * second, 3 * second, 4 * second])]
    rows[3]["outcome"], rows[4]["outcome"] = "timeout", "rejected"
    txn = dict(batch_ids=["2", "5"], events=200, started_ns=100, committed_ns=120, begin_ns=1,
               raw_flush_ns=12, manifest_ns=2, commit_ns=5)
    report = load.summarize(config, rows, [txn])
    assert report["ack_events_in_window"] == 200  # warmup completion + slot 2, no drain inflation
    assert report["ack_events_per_second"] == 100
    assert report["outcomes"] == {"timeout": 1, "rejected": 1, "ack": 2}
    assert report["failure_fraction"] == 0.5 and report["rejected_fraction"] == 0.25
    assert report["ack_latency_ns"]["p50"] == 90
    assert report["ack_latency_ns"]["p99"] == 1_500_000_000 - 10
    txns = report["transactions"]
    assert txns["count"] == 1 and txns["events"]["mean"] == 200
    assert txns["missing_acks"] == txns["repeated_ids"] == 0
    assert txns["stages"]["raw_flush_ns"]["share"] == 0.6
    assert txns["stages"]["commit_ns"]["share"] == 0.25
    assert load.summarize(config, rows, [])["transactions"]["missing_acks"] == 2
    with pytest.raises(ValueError, match="arrival slots"):
        load.summarize(config, rows[:-1])


def test_collector_traces_committed_transactions_only(tmp_path, monkeypatch):
    path = tmp_path / "commits.jsonl"
    producer = Mock()
    producer.flush.return_value = 0

    def produce(topic, *, key, value, on_delivery=None):
        if on_delivery:
            message = Mock()
            message.topic.return_value = topic
            message.partition.return_value = message.offset.return_value = 0
            on_delivery(None, message)

    producer.produce.side_effect = produce
    monkeypatch.setattr("confluent_kafka.Producer", lambda options: producer)
    monkeypatch.setenv("COLLECTOR_TRACE_PATH", str(path))
    clock = iter([10, 12, 20, 23, 30] * 3)
    monkeypatch.setattr(collector, "monotonic_ns", lambda: next(clock))
    writer = collector.KafkaReceiptWriter()
    ack = writer.accept([{}], "first")
    producer.commit_transaction.assert_called_once_with(60)
    assert read_jsonl(path) == [dict(batch_ids=[ack["batch_id"]], events=1, started_ns=10, committed_ns=30,
                                     begin_ns=2, raw_flush_ns=8, manifest_ns=3, commit_ns=7)]
    producer.commit_transaction.side_effect = RuntimeError("commit failed")
    with pytest.raises(RuntimeError, match="commit failed"):
        writer.accept([{}], "second")
    producer.abort_transaction.assert_called_once_with(30)
    assert len(read_jsonl(path)) == 1
    producer.commit_transaction.side_effect = None
    writer.trace_path = tmp_path  # Unwritable as a file, but the transaction is durable.
    assert writer.accept([{}], "third")["accepted"] == 1


@pytest.mark.parametrize("bad_hash", [None, 123, "x", "a" * 63, "a" * 65, "g" * 64, "a" * 63 + "\n"])
def test_malformed_manifest_hash_is_a_failed_slot(bad_hash):
    row = dict(client_batch_id="load-7-0")
    ack = dict(client_batch_id="load-7-0", batch_id="one", accepted=100, manifest_sha256=bad_hash,
               receipt_ids=[f"one:{i}" for i in range(100)])
    assert load.classify(row, httpx.Response(202, json=ack)) == "invalid_ack"
    assert "batch_id" not in row and "manifest_sha256" not in row
