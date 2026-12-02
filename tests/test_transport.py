import json
from pathlib import Path
from typing import Any

import pytest

from soly_processing.transport import RejectedRecord, TransportEvent, validate_record

CASES = Path(__file__).resolve().parents[1] / "contracts/v1/examples/event-cases.json"
KEY = b"demo_001"
TICK = b'{"schema_version":1,"event_type":"tick","installation_id":"demo_001","ts":"2026-10-06T11:00:00.000000Z"}'


@pytest.mark.parametrize(
    "case",
    [
        pytest.param(case, id=case["name"])
        for case in json.loads(CASES.read_bytes())
        if case["contract"] == "kafka"
    ],
)
def test_published_kafka_examples(case: dict[str, Any]) -> None:
    event = case["event"]
    key = case.get("key", event.get("installation_id", "demo_001")).encode("utf-8")
    payload = json.dumps(event).encode("utf-8")
    if not case["valid"]:
        with pytest.raises(RejectedRecord) as exc:
            validate_record(key, payload)
        if "expected_code" in case:
            assert exc.value.code == case["expected_code"]
        if case.get("expected_pointer"):
            assert exc.value.pointer == case["expected_pointer"]
        return

    assert validate_record(key, payload) == TransportEvent(
        event["event_type"],
        key,
        event["ts"],
        event["entity_id"].encode() if "entity_id" in event else None,
        event["state"].encode() if "state" in event else None,
        event.get("measurement_kind"),
        event.get("valid_from"),
    )


@pytest.mark.parametrize(
    ("key", "payload", "code", "pointer"),
    [
        (None, TICK, "KEY_REQUIRED", "/installation_id"),
        (b"\xff", TICK, "KEY_UTF8", "/installation_id"),
        (b"", TICK, "KEY_MISMATCH", "/installation_id"),
        (KEY, None, "PAYLOAD_REQUIRED", "/"),
        (KEY, b"\xff", "PAYLOAD_UTF8", "/"),
        (KEY, b"{", "INVALID_JSON", "/"),
        (KEY, b"[]", "OBJECT_REQUIRED", "/"),
        (KEY, b'{"schema_version":1,"schema_version":2}', "DUPLICATE_MEMBER", "/"),
        (KEY, b'{"schema_version":NaN}', "INVALID_JSON", "/"),
        (KEY, TICK.replace(b":1,", b":1.0,"), "SCHEMA_VERSION", "/schema_version"),
        (KEY, TICK.replace(b"2026-10-06", b"2026-02-29"), "TIME_RANGE", "/ts"),
        (KEY, TICK.replace(b"2026-10-06", b"0000-01-01"), "TIME_RANGE", "/ts"),
    ],
)
def test_reject_wire_errors(
    key: bytes | None, payload: bytes | None, code: str, pointer: str
) -> None:
    with pytest.raises(RejectedRecord) as exc:
        validate_record(key, payload)
    assert (exc.value.code, exc.value.pointer) == (code, pointer)


def test_preserve_state_and_snapshot_boundary() -> None:
    key = "démø".encode()
    state = "\x00  Grüße 🌞\n\ud800"
    payload = json.dumps(
        dict(
            schema_version=1,
            event_type="measurement",
            installation_id=key.decode(),
            entity_id="sensor.pv",
            state=state,
            ts="0001-01-01T00:00:00.000001Z",
            measurement_kind="snapshot",
            valid_from="0001-01-01T00:00:00.000002Z",
        )
    ).encode()
    event = validate_record(key, payload)
    assert event == TransportEvent(
        "measurement",
        key,
        "0001-01-01T00:00:00.000001Z",
        b"sensor.pv",
        state.encode("utf-8", errors="surrogatepass"),
        "snapshot",
        "0001-01-01T00:00:00.000002Z",
    )
