from __future__ import annotations

import asyncio
import json
import logging
import os
import threading
import uuid
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from queue import Empty, SimpleQueue
from time import monotonic_ns

from fastapi import FastAPI, HTTPException, Request
from fastapi.responses import Response
from prometheus_client import Counter, Histogram, generate_latest, CONTENT_TYPE_LATEST
from starlette.concurrency import run_in_threadpool

from .common import canonical, digest, now_ms

ACCEPTED = Counter("adpulse_collector_accepted_events", "Durably acknowledged records")
FAILED = Counter("adpulse_collector_failed_batches", "Unacknowledged batches")
ACK_TIME = Histogram("adpulse_collector_ack_seconds", "Kafka transaction commit latency")
MAX_BYTES = 2 * 1024 * 1024


def record_commit(path, batch_ids, events, started, writing, flushed, committing, committed):
    """Optional lab trace. Never turn a committed batch into a retry on an I/O error."""
    row = dict(batch_ids=batch_ids, events=events, started_ns=started, committed_ns=committed,
               begin_ns=writing - started, raw_flush_ns=flushed - writing,
               manifest_ns=committing - flushed, commit_ns=committed - committing)
    try:
        with open(path, "a", encoding="utf-8") as trace:
            trace.write(canonical(row) + "\n")
    except OSError:
        logging.getLogger(__name__).exception("Cannot append collector transaction trace")


class KafkaReceiptWriter:
    def __init__(self, *, stop_on_fence=False, suffix=""):
        from confluent_kafka import Producer
        self.stopped = threading.Event()
        self.stop_on_fence = stop_on_fence
        self.prefix = os.getenv("TOPIC_PREFIX", "adpulse")
        self.trace_path = os.getenv("COLLECTOR_TRACE_PATH")
        options = {
            "bootstrap.servers": os.getenv("KAFKA_BOOTSTRAP_SERVERS", "localhost:19092"),
            "enable.idempotence": True, "acks": "all",
            "transactional.id": os.getenv("COLLECTOR_TRANSACTIONAL_ID", "adpulse-collector-1") + suffix,
            "transaction.timeout.ms": 900000, "message.timeout.ms": 30000,
        }
        if stop_on_fence:
            options["error_cb"] = self._observe_error
        self.producer = Producer(options)
        self.producer.init_transactions(60)
        self.lock = threading.Lock()

    def _observe_error(self, error):
        if not self.stop_on_fence:
            return
        from confluent_kafka import KafkaError, KafkaException
        if isinstance(error, KafkaException) and error.args:
            error = error.args[0]
        if isinstance(error, KafkaError) and (error.fatal() or error.code() in {
            KafkaError._FATAL, KafkaError._FENCED, KafkaError.PRODUCER_FENCED,
            KafkaError.INVALID_PRODUCER_EPOCH,
        }):
            self.stopped.set()

    def accept(self, events, client_batch_id):
        batch_id = str(uuid.uuid4())
        received_at = now_ms()
        packets = [dict(batch_id=batch_id, client_batch_id=client_batch_id, receipt_id=f"{batch_id}:{i}",
                        index=i, received_at=received_at, event=e) for i, e in enumerate(events)]
        delivery, errors = [], []

        def callback(receipt_id, payload_hash):
            def on_delivery(error, message):
                if error:
                    self._observe_error(error)
                    errors.append(str(error))
                else:
                    delivery.append(dict(receipt_id=receipt_id, topic=message.topic(), partition=message.partition(),
                                         offset=message.offset(), sha256=payload_hash))
            return on_delivery

        with self.lock, ACK_TIME.time():
            try:
                started = monotonic_ns()
                self.producer.begin_transaction()
                writing = monotonic_ns()
                for packet in packets:
                    event = packet["event"]
                    key = str(event.get("event_id", packet["receipt_id"])) if isinstance(event, dict) else packet["receipt_id"]
                    self.producer.produce(f"{self.prefix}.raw", key=key, value=canonical(packet),
                                          on_delivery=callback(packet["receipt_id"], digest(packet)))
                if self.producer.flush(30) or errors or len(delivery) != len(packets):
                    raise RuntimeError(f"Raw delivery failed: {errors}")
                flushed = monotonic_ns()
                manifest = dict(record_type="receipt", batch_id=batch_id, client_batch_id=client_batch_id,
                                received_at=received_at, count=len(packets),
                                records=sorted(delivery, key=lambda d: d["receipt_id"]),
                                receipt_ids=[p["receipt_id"] for p in packets])
                self.producer.produce(f"{self.prefix}.receipts", key=batch_id, value=canonical(manifest))
                committing = monotonic_ns()
                self.producer.commit_transaction(60)
                committed = monotonic_ns()
            except Exception as exc:
                FAILED.inc()
                self._observe_error(exc)
                if not self.stopped.is_set():
                    try:
                        self.producer.abort_transaction(30)
                    except Exception as abort_error:
                        self._observe_error(abort_error)
                raise
        if self.trace_path:
            record_commit(self.trace_path, [batch_id], len(packets), started, writing, flushed,
                          committing, committed)
        ACCEPTED.inc(len(packets))
        return dict(batch_id=batch_id, client_batch_id=client_batch_id, accepted=len(packets),
                    received_at=received_at, manifest_sha256=digest(manifest), receipt_ids=manifest["receipt_ids"])


class AdmissionRejected(Exception):
    pass


class SingleSlotWriter:
    """Admit before dispatch. Only the native worker's future can return the slot."""

    def __init__(self):
        self.writer = KafkaReceiptWriter(stop_on_fence=True)
        self.slot = threading.Lock()
        self.executor = ThreadPoolExecutor(max_workers=1, thread_name_prefix="collector")

    @property
    def ready(self):
        return not self.writer.stopped.is_set()

    async def accept_async(self, events, client_batch_id):
        if not self.slot.acquire(blocking=False):
            raise AdmissionRejected("Collector busy")
        try:
            if not self.ready:
                raise AdmissionRejected("Producer unavailable")
            work = self.executor.submit(self.writer.accept, events, client_batch_id)
        except BaseException:
            self.slot.release()
            raise
        # Cancelling the HTTP coroutine cannot cancel a running Kafka call.
        work.add_done_callback(lambda _: self.slot.release())
        return await asyncio.wrap_future(work)

    def replace(self):
        """Explicit local recovery. Never contend for a transactional ID on retry."""
        if not self.slot.acquire(blocking=False):
            raise RuntimeError("Collector busy")
        try:
            if self.ready:
                raise RuntimeError("Producer is still active")
            self.writer = KafkaReceiptWriter(stop_on_fence=True)
        finally:
            self.slot.release()

    def close(self):
        self.executor.shutdown()


class ProducerPool:
    """Reserve an independent transactional producer for each active request."""

    def __init__(self, size):
        if size not in {2, 4, 8}:
            raise ValueError("COLLECTOR_PRODUCERS must be 2, 4 or 8")
        self.writers = [KafkaReceiptWriter(stop_on_fence=True, suffix=f"-{i}") for i in range(size)]
        self.idle = SimpleQueue()
        for writer in self.writers:
            self.idle.put(writer)
        self.executor = ThreadPoolExecutor(max_workers=size, thread_name_prefix="collector")

    @property
    def ready(self):
        return any(not writer.stopped.is_set() for writer in self.writers)

    async def accept_async(self, events, client_batch_id):
        try:
            writer = self.idle.get_nowait()
        except Empty:
            raise AdmissionRejected("Collector busy" if self.ready else "Producer unavailable") from None
        try:
            work = self.executor.submit(writer.accept, events, client_batch_id)
        except BaseException:
            self.idle.put(writer)
            raise

        def release(_):
            # A fenced producer stays out of rotation until a deliberate restart.
            if not writer.stopped.is_set():
                self.idle.put(writer)

        work.add_done_callback(release)
        return await asyncio.wrap_future(work)

    def close(self):
        self.executor.shutdown()


def configured_writer():
    mode = os.getenv("COLLECTOR_MODE", "A0")
    if mode == "A0":
        return KafkaReceiptWriter()
    if mode == "A":
        return SingleSlotWriter()
    if mode == "B":
        return ProducerPool(int(os.getenv("COLLECTOR_PRODUCERS", "2")))
    raise ValueError(f"Unknown COLLECTOR_MODE: {mode}")


def create_app(writer=None):
    @asynccontextmanager
    async def lifespan(app):
        app.state.writer = writer or await run_in_threadpool(configured_writer)
        try:
            yield
        finally:
            if isinstance(app.state.writer, (SingleSlotWriter, ProducerPool)):
                await run_in_threadpool(app.state.writer.close)

    application = FastAPI(title="AdPulse collector", version="0.1.0", lifespan=lifespan)

    @application.get("/health")
    async def health():
        current = getattr(application.state, "writer", None)
        if current and not getattr(current, "ready", True):
            raise HTTPException(503, "Producer unavailable")
        return {"status": "ready" if current else "starting", "boundary": "kafka-transaction-commit"}

    @application.get("/metrics")
    def metrics():
        return Response(generate_latest(), media_type=CONTENT_TYPE_LATEST)

    @application.post("/v1/events", status_code=202)
    async def accept(request: Request):
        body = bytearray()
        async for chunk in request.stream():
            body.extend(chunk)
            if len(body) > MAX_BYTES:
                raise HTTPException(413, "Batch exceeds 2 MiB")
        try:
            batch = json.loads(body)
        except (ValueError, UnicodeDecodeError):
            raise HTTPException(400, "Invalid JSON") from None
        if not isinstance(batch, dict) or not isinstance(batch.get("events"), list) or not 1 <= len(batch["events"]) <= 1000:
            raise HTTPException(422, "events must contain 1–1000 records")
        client_id = batch.get("client_batch_id", "unspecified")
        if not isinstance(client_id, str) or len(client_id) > 200:
            raise HTTPException(422, "Invalid client_batch_id")
        current = application.state.writer
        try:
            if isinstance(current, (SingleSlotWriter, ProducerPool)):
                return await current.accept_async(batch["events"], client_id)
            return await run_in_threadpool(current.accept, batch["events"], client_id)
        except AdmissionRejected as exc:
            FAILED.inc()
            raise HTTPException(503, str(exc), headers={"Retry-After": "1"}) from exc
        except Exception as exc:
            # No acknowledged response before both events and receipt manifest commit.
            raise HTTPException(503, "Kafka commit not confirmed; retry with the same business event IDs") from exc

    return application


app = create_app()
