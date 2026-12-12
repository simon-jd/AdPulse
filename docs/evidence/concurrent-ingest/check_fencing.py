"""Functional check with two mode A collectors on a disposable local broker."""
import json
import os
import uuid
from contextlib import closing

from confluent_kafka import Consumer, KafkaError, TopicPartition
from confluent_kafka.admin import AdminClient, NewTopic
from fastapi.testclient import TestClient

from adpulse.archive import reconcile
from adpulse.collector import create_app
from adpulse.common import digest


def committed(bootstrap, topics, group):
    rows = []
    config = {"bootstrap.servers": bootstrap, "group.id": group, "enable.auto.commit": False,
              "enable.partition.eof": True, "isolation.level": "read_committed"}
    with closing(Consumer(config)) as consumer:
        pending = {(topic, p) for topic in topics for p in range(3)}
        consumer.assign([TopicPartition(t, p, 0) for t, p in pending])
        while pending:
            msg = consumer.poll(15)
            assert msg is not None, pending
            if msg.error():
                assert msg.error().code() == KafkaError._PARTITION_EOF, msg.error()
                pending.discard((msg.topic(), msg.partition()))
            else:
                rows.append(dict(topic=msg.topic(), partition=msg.partition(), offset=msg.offset(),
                                 value=json.loads(msg.value())))
    return rows


def main():
    bootstrap = "127.0.0.1:27592"
    prefix = "admission-" + uuid.uuid4().hex
    os.environ.update(KAFKA_BOOTSTRAP_SERVERS=bootstrap, COLLECTOR_MODE="A",
                      TOPIC_PREFIX=prefix, COLLECTOR_TRANSACTIONAL_ID=prefix)
    topics = [prefix + ".raw", prefix + ".receipts"]
    admin = AdminClient({"bootstrap.servers": bootstrap})
    for result in admin.create_topics([NewTopic(t, 3, 1) for t in topics]).values():
        result.result(timeout=30)

    acks = []
    statuses = {}

    def post(client, name, expected):
        response = client.post("/v1/events", json={"client_batch_id": name, "events": [{"event_id": name}]})
        statuses[name] = response.status_code
        assert response.status_code == expected, statuses
        if expected == 202:
            ack = response.json()
            assert ack["accepted"] == 1 and ack["client_batch_id"] == name
            acks.append(ack)
        return response

    app = create_app()
    with TestClient(app) as primary:
        post(primary, "initial", 202)
        with TestClient(create_app()) as successor:
            post(successor, "successor", 202)
            post(primary, "fenced", 503)
            assert primary.get("/health").status_code == 503
            assert post(primary, "stopped", 503).headers["Retry-After"] == "1"
        app.state.writer.replace()
        assert primary.get("/health").status_code == 200
        post(primary, "replaced", 202)

    rows = committed(bootstrap, topics, prefix)
    receipts = [r["value"] for r in rows if r["topic"] == topics[1]]
    assert len(receipts) == len(acks) == 3 and len(rows) == 6
    assert {m["batch_id"]: digest(m) for m in receipts} == {a["batch_id"]: a["manifest_sha256"] for a in acks}
    expected = [r for a in acks for r in a["receipt_ids"]]
    coverage = reconcile(rows, expected_receipts=expected)
    assert coverage["archived"] == len(expected) == 3 and coverage["archive_complete"]
    print(json.dumps(dict(statuses=statuses, matched_manifests=len(receipts),
                          archived=coverage["archived"], archive_missing=coverage["archive_missing"])))


if __name__ == "__main__":
    main()
