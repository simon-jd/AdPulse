"""The compiled success path must never widen acceptance or change diagnostics."""

import random

from adpulse.common import validator
from adpulse.generator import generate
from adpulse.oracle import event_errors


def errors(events):
    return [(tuple(e.path), tuple(e.schema_path), e.message) for e in events]


def test_schema_success_and_rejections_match_draft_2020_12():
    reference = validator()
    check = event_errors()
    rng = random.Random(715)
    events = generate(users=500, seed=6253, scenario="mixed")["transport"]
    cases = [
        "AA\n",
        "ß",
        "XY",
        "JPY",
        "𐀀",
        "AB\x00",
        "A" * 128,
        "é" * 129,
        True,
        False,
        None,
        {},
        [],
        1.0,
        1.0001,
        1,
        -1,
        0,
        2**75,
        4102444800001,
    ]
    for event in events:
        key = rng.choice(list(reference.schema["properties"]))
        missing = rng.choice(list(event))
        for trial in (
            event,
            event | {key: rng.choice(cases)},
            {k: v for k, v in event.items() if k != missing},
            event | {"unknown": True, "app_id": None, "event_time": -1},
        ):
            assert errors(check(trial)) == errors(reference.iter_errors(trial))
    for other in (None, "not a row", {}, [events[0]], True, 1.0, 2**100):
        assert errors(check(other)) == errors(reference.iter_errors(other))


def test_valid_flat_events_skip_python_traversal_but_errors_keep_their_order(monkeypatch):
    reference = validator()
    check = event_errors()
    event = generate(users=1)["truth"][0]
    original = type(reference).iter_errors
    calls = []

    def counted(self, instance, *args, **kwargs):
        calls.append(instance)
        return original(self, instance, *args, **kwargs)

    monkeypatch.setattr(type(reference), "iter_errors", counted)
    assert list(check(event)) == []
    assert calls == []
    invalid = event | {"event_id": "", "event_time": "bad", "region": "AAA"}
    assert len(list(check(invalid))) >= 3
    assert calls[0] is invalid
