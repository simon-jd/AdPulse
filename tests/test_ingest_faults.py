from collections import Counter

import pytest

from adpulse.common import digest
from scripts.ingest_faults import INPUTS, verify_source


def fixture():
    event = {"event_id": "ev-1"}
    bodies = {"client": {"client_batch_id": "client", "events": [event]}}
    records = {}
    for offset, batch in enumerate(["timeout", "retry"]):
        rid = batch + ":0"
        raw = dict(receipt_id=rid, client_batch_id="client", batch_id=batch,
                   received_at=123, event=event.copy(), index=0)
        ref = dict(receipt_id=rid, topic=INPUTS[0], partition=0, offset=offset, sha256=digest(raw))
        manifest = dict(record_type="receipt", client_batch_id="client", count=1, batch_id=batch,
                        received_at=123, receipt_ids=[rid], records=[ref])
        records[INPUTS[0], 0, offset] = raw
        records[INPUTS[1], 1, offset] = manifest
    ack = dict(batch_id="retry", client_batch_id="client", accepted=1, received_at=123,
               manifest_sha256=digest(manifest), receipt_ids=["retry:0"])
    return records, bodies, [ack], Counter(client=2)


def test_replayed_input_requires_both_committed_manifests_and_matching_retry_ack():
    records, bodies, acks, copies = fixture()
    expected, manifests = verify_source(records, bodies, acks, copies)
    assert expected == {"timeout:0", "retry:0"} and set(manifests) == {"timeout", "retry"}
    with pytest.raises(RuntimeError, match="visible attempts"):
        verify_source(records, bodies, acks, Counter(client=1))


@pytest.mark.parametrize("damage", ["ack", "raw", "input", "orphan", "duplicate", "receipt", "missing"])
def test_source_rejects_bad_or_missing_records_including_unacknowledged_attempt(damage):
    records, bodies, acks, copies = fixture()
    if damage == "ack":
        acks[0]["manifest_sha256"] = "wrong"
    if damage == "raw":
        records[INPUTS[0], 0, 0]["event"]["event_id"] = "bad"
    if damage == "input":
        bodies["client"]["events"][0]["event_id"] = "wrong"
    if damage == "orphan":
        records[INPUTS[0], 0, 2] = records[INPUTS[0], 0, 0]
    if damage == "duplicate":
        records[INPUTS[1], 1, 2] = records[INPUTS[1], 1, 0]
    if damage == "receipt":
        records[INPUTS[1], 1, 0]["records"][0]["receipt_id"] = "retry:0"
    if damage == "missing":
        del records[INPUTS[1], 1, 1]
    with pytest.raises((RuntimeError, KeyError)):
        verify_source(records, bodies, acks, copies)
