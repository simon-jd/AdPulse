import asyncio
import json
import threading
from contextlib import asynccontextmanager
from unittest.mock import Mock

import httpx
import pytest
from confluent_kafka import KafkaError, KafkaException
from fastapi.testclient import TestClient

from adpulse import collector
from adpulse.common import digest

BATCH = {"events": [{"event_id": "one"}], "client_batch_id": "retry-me"}


def producer_stub():
    producer = Mock()
    producer.flush.return_value = 0

    def produce(topic, *, key, value, on_delivery=None):
        if on_delivery:
            message = Mock()
            message.topic.return_value = topic
            message.partition.return_value = 0
            message.offset.return_value = 10
            on_delivery(None, message)

    producer.produce.side_effect = produce
    return producer


@pytest.fixture
def producer(monkeypatch):
    stub = producer_stub()
    monkeypatch.setattr("confluent_kafka.Producer", lambda options: stub)
    monkeypatch.setenv("COLLECTOR_MODE", "A")
    return stub


@asynccontextmanager
async def held_commit(producer):
    entered, release = threading.Event(), threading.Event()

    def commit(timeout):
        entered.set()
        assert release.wait(15), "test never released the Kafka worker"

    producer.commit_transaction.side_effect = commit
    app = collector.create_app()
    transport = httpx.ASGITransport(app=app)
    async with app.router.lifespan_context(app), httpx.AsyncClient(transport=transport, base_url="http://test") as client:
        try:
            async with asyncio.timeout(10):
                yield client, app.state.writer, entered, release
        finally:
            release.set()


def test_barrier_allows_one_of_fifty_and_health_stays_available(producer):
    async def run():
        barrier = asyncio.Barrier(50)
        results = asyncio.Queue()

        async def send(index):
            await barrier.wait()
            batch = dict(BATCH, client_batch_id=str(index))
            await results.put(await client.post("/v1/events", json=batch))

        async with held_commit(producer) as (client, writer, entered, release):
            tasks = [asyncio.create_task(send(i)) for i in range(50)]
            assert await asyncio.to_thread(entered.wait, 5)
            for _ in range(49):
                rejection = await results.get()
                assert rejection.status_code == 503 and rejection.headers["Retry-After"] == "1"
            probes = await asyncio.gather(*(client.get("/health") for _ in range(9)))
            assert all(r.status_code == 200 and r.json()["status"] == "ready" for r in probes)
            assert results.empty() and sum(t.done() for t in tasks) == 49
            producer.begin_transaction.assert_called_once()
            release.set()
            await asyncio.gather(*tasks)
            ack = results.get_nowait()
            assert ack.status_code == 202
            manifest = json.loads(producer.produce.call_args.kwargs["value"])
            assert ack.json()["manifest_sha256"] == digest(manifest)
            assert ack.json()["client_batch_id"] == manifest["client_batch_id"]
            assert ack.json()["receipt_ids"] == [manifest["batch_id"] + ":0"]
            producer.commit_transaction.assert_called_once_with(60)

    asyncio.run(run())


def test_cancelling_http_cannot_release_an_active_transaction(producer):
    async def run():
        async with held_commit(producer) as (client, writer, entered, release):
            request = asyncio.create_task(client.post("/v1/events", json=BATCH))
            assert await asyncio.to_thread(entered.wait, 5)
            request.cancel()
            with pytest.raises(asyncio.CancelledError):
                await request
            assert (await client.post("/v1/events", json=BATCH)).status_code == 503
            with pytest.raises(RuntimeError, match="busy"):
                writer.replace()
            producer.begin_transaction.assert_called_once()
            producer.abort_transaction.assert_not_called()
            release.set()
            # A marker in the single-worker executor runs after the completion callback.
            await asyncio.wrap_future(writer.executor.submit(lambda: None))
            assert (await client.post("/v1/events", json=BATCH)).status_code == 202
            assert producer.commit_transaction.call_count == 2

    asyncio.run(run())


@pytest.mark.parametrize("stage", ["begin", "delivery", "commit", "abort", "callback"])
def test_fencing_stays_closed_until_explicit_replacement(producer, monkeypatch, stage):
    error = KafkaError(KafkaError.PRODUCER_FENCED)
    if stage == "begin":
        producer.begin_transaction.side_effect = KafkaException(KafkaError(KafkaError._FENCED))
    elif stage == "delivery":
        producer.produce.side_effect = lambda *args, **kwargs: kwargs["on_delivery"](error, None)
    elif stage == "commit":
        producer.commit_transaction.side_effect = KafkaException(error)
    elif stage == "abort":
        producer.flush.return_value = 1
        producer.abort_transaction.side_effect = KafkaException(KafkaError(KafkaError.INVALID_PRODUCER_EPOCH))
    else:
        def factory(options):
            producer.flush.side_effect = lambda timeout: options["error_cb"](KafkaError(KafkaError._FATAL)) or 1
            return producer

        monkeypatch.setattr("confluent_kafka.Producer", factory)

    app = collector.create_app()
    with TestClient(app) as client:
        with pytest.raises(RuntimeError, match="still active"):
            app.state.writer.replace()
        assert client.post("/v1/events", json=BATCH).status_code == 503
        assert client.get("/health").status_code == 503
        replacement = producer_stub()
        monkeypatch.setattr("confluent_kafka.Producer", lambda options: replacement)
        retry = client.post("/v1/events", json=BATCH)
        assert retry.status_code == 503 and retry.headers["Retry-After"] == "1"
        producer.begin_transaction.assert_called_once()
        replacement.init_transactions.assert_not_called()
        app.state.writer.replace()
        replacement.init_transactions.assert_called_once_with(60)
        assert client.get("/health").status_code == 200
        assert client.post("/v1/events", json=BATCH).status_code == 202
        replacement.commit_transaction.assert_called_once_with(60)


def test_abortable_failure_reopens_slot_without_replacement(producer):
    producer.commit_transaction.side_effect = [KafkaException(KafkaError(KafkaError._TIMED_OUT)), None]
    with TestClient(collector.create_app()) as client:
        assert client.post("/v1/events", json=BATCH).status_code == 503
        producer.abort_transaction.assert_called_once_with(30)
        assert client.post("/v1/events", json=BATCH).status_code == 202
        producer.init_transactions.assert_called_once_with(60)


def test_default_is_blocking_and_unknown_mode_fails(monkeypatch, producer):
    monkeypatch.delenv("COLLECTOR_MODE")
    assert isinstance(collector.configured_writer(), collector.KafkaReceiptWriter)
    monkeypatch.setenv("COLLECTOR_MODE", "typo")
    with pytest.raises(ValueError, match="COLLECTOR_MODE"):
        collector.configured_writer()


@pytest.mark.parametrize("size", [2, 4, 8])
def test_pool_reserves_independent_producers_through_commit(monkeypatch, size):
    ids, stubs = [], []
    entered, release = threading.Barrier(size + 1), threading.Event()

    def commit(timeout):
        entered.wait(10)
        assert release.wait(10)

    def factory(options):
        ids.append(options["transactional.id"])
        stub = producer_stub()
        stub.commit_transaction.side_effect = commit
        stubs.append(stub)
        return stub

    monkeypatch.setattr("confluent_kafka.Producer", factory)
    monkeypatch.setenv("COLLECTOR_TRANSACTIONAL_ID", "pool")
    monkeypatch.setenv("COLLECTOR_MODE", "B")
    monkeypatch.setenv("COLLECTOR_PRODUCERS", str(size))

    async def run():
        app = collector.create_app()
        transport = httpx.ASGITransport(app=app)
        async with app.router.lifespan_context(app), httpx.AsyncClient(transport=transport, base_url="http://test") as client:
            assert ids == [f"pool-{i}" for i in range(size)]
            pending = [asyncio.create_task(client.post("/v1/events", json=dict(BATCH, client_batch_id=str(i))))
                       for i in range(size)]
            try:
                await asyncio.to_thread(entered.wait, 10)
                assert not any(task.done() for task in pending)
                pending[0].cancel()
                with pytest.raises(asyncio.CancelledError):
                    await pending[0]
                busy = await client.post("/v1/events", json=BATCH)
                assert busy.status_code == 503 and busy.headers["Retry-After"] == "1"
            finally:
                release.set()
            for i, response in enumerate(await asyncio.gather(*pending[1:]), 1):
                assert response.status_code == 202 and response.json()["client_batch_id"] == str(i)
        for stub in stubs:
            stub.begin_transaction.assert_called_once()
            stub.commit_transaction.assert_called_once_with(60)

    asyncio.run(run())


def test_pool_retires_only_fenced_members(monkeypatch):
    first, second = producer_stub(), producer_stub()
    error = KafkaException(KafkaError(KafkaError.PRODUCER_FENCED))
    first.begin_transaction.side_effect = error
    second.begin_transaction.side_effect = [None, None, error]
    factory = Mock(side_effect=[first, second])
    monkeypatch.setattr("confluent_kafka.Producer", factory)
    monkeypatch.setenv("COLLECTOR_MODE", "B")
    monkeypatch.setenv("COLLECTOR_PRODUCERS", "2")
    with TestClient(collector.create_app()) as client:
        assert client.post("/v1/events", json=BATCH).status_code == 503
        assert client.get("/health").status_code == 200
        assert client.post("/v1/events", json=BATCH).status_code == 202
        assert client.post("/v1/events", json=BATCH).status_code == 202
        assert client.post("/v1/events", json=BATCH).status_code == 503
        assert client.get("/health").status_code == 503
        assert client.post("/v1/events", json=BATCH).status_code == 503
    first.begin_transaction.assert_called_once()
    assert factory.call_count == 2
