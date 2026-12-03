"""Validate Kafka record bytes against the Soly v1 transport contract."""

import json
import re
from datetime import datetime
from typing import NamedTuple, NoReturn

_COMMON_FIELDS = {"schema_version", "event_type", "installation_id", "ts"}
_MEASUREMENT_FIELDS = _COMMON_FIELDS | {"entity_id", "state", "measurement_kind"}
_UTC_TIMESTAMP = re.compile(
    r"[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-5][0-9]\.[0-9]{6}Z"
)


class RejectedRecord(ValueError):
    def __init__(self, code: str, pointer: str) -> None:
        self.code = code
        self.pointer = pointer
        super().__init__(f"{code} field={pointer}")


class TransportEvent(NamedTuple):
    event_type: str
    installation_id: bytes
    ts: str
    entity_id: bytes | None = None
    raw_state: bytes | None = None
    measurement_kind: str | None = None
    valid_from: str | None = None


def _unique_members(pairs: list[tuple[str, object]]) -> dict[str, object]:
    members = dict(pairs)
    if len(members) != len(pairs):
        raise RejectedRecord("DUPLICATE_MEMBER", "/")
    return members


def _reject_constant(_: str) -> NoReturn:
    raise RejectedRecord("INVALID_JSON", "/")


def _read_object(payload: bytes | None) -> dict[str, object]:
    if payload is None:
        raise RejectedRecord("PAYLOAD_REQUIRED", "/")
    try:
        text = payload.decode("utf-8")
    except UnicodeDecodeError as error:
        raise RejectedRecord("PAYLOAD_UTF8", "/") from error
    try:
        event: object = json.loads(
            text, object_pairs_hook=_unique_members, parse_constant=_reject_constant
        )
    except RejectedRecord:
        raise
    except (ValueError, RecursionError) as error:
        raise RejectedRecord("INVALID_JSON", "/") from error
    if not isinstance(event, dict):
        raise RejectedRecord("OBJECT_REQUIRED", "/")
    return event


def _check_fields(event: dict[str, object], required: set[str]) -> None:
    missing = required - event.keys()
    if missing:
        raise RejectedRecord("REQUIRED_FIELD", f"/{min(missing)}")
    if event.keys() - required:
        # Point to the object rather than echoing an untrusted member name.
        raise RejectedRecord("UNEXPECTED_FIELD", "/")


def _identifier(value: object, pointer: str) -> bytes:
    if not isinstance(value, str) or not value or any(c.isspace() for c in value):
        raise RejectedRecord("IDENTIFIER", pointer)
    try:
        return value.encode("utf-8")
    except UnicodeEncodeError as error:
        raise RejectedRecord("IDENTIFIER", pointer) from error


def _time(value: object, pointer: str) -> tuple[str, datetime]:
    if not isinstance(value, str) or not _UTC_TIMESTAMP.fullmatch(value):
        raise RejectedRecord("TIME_FORMAT", pointer)
    try:
        return value, datetime.fromisoformat(value)
    except ValueError as error:
        raise RejectedRecord("TIME_RANGE", pointer) from error


def validate_record(key: bytes | None, payload: bytes | None) -> TransportEvent:
    if key is None:
        raise RejectedRecord("KEY_REQUIRED", "/installation_id")
    try:
        key.decode("utf-8")
    except UnicodeDecodeError as error:
        raise RejectedRecord("KEY_UTF8", "/installation_id") from error

    event = _read_object(payload)
    version = event.get("schema_version")
    if type(version) is not int or version != 1:
        raise RejectedRecord("SCHEMA_VERSION", "/schema_version")
    event_type = event.get("event_type")
    kind = event.get("measurement_kind")
    if event_type == "tick":
        _check_fields(event, _COMMON_FIELDS)
    elif event_type == "measurement":
        if kind == "snapshot":
            _check_fields(event, _MEASUREMENT_FIELDS | {"valid_from"})
        elif kind == "change":
            _check_fields(event, _MEASUREMENT_FIELDS)
        else:
            raise RejectedRecord("MEASUREMENT_KIND", "/measurement_kind")
    else:
        raise RejectedRecord("EVENT_TYPE", "/event_type")

    installation = _identifier(event["installation_id"], "/installation_id")
    if key != installation:
        raise RejectedRecord("KEY_MISMATCH", "/installation_id")
    ts, instant = _time(event["ts"], "/ts")
    if event_type == "tick":
        if instant.second % 10 or instant.microsecond:
            raise RejectedRecord("TICK_GRID", "/ts")
        return TransportEvent("tick", installation, ts)

    entity = _identifier(event["entity_id"], "/entity_id")
    state = event["state"]
    if not isinstance(state, str):
        raise RejectedRecord("STATE_TYPE", "/state")
    # Keep even escaped lone surrogates and NUL in JSON state strings reversible.
    raw_state = state.encode("utf-8", errors="surrogatepass")
    if kind == "snapshot":
        valid_from, boundary = _time(event["valid_from"], "/valid_from")
        if boundary < instant:
            raise RejectedRecord("SNAPSHOT_BOUNDARY", "/valid_from")
        return TransportEvent(
            "measurement", installation, ts, entity, raw_state, "snapshot", valid_from
        )
    return TransportEvent("measurement", installation, ts, entity, raw_state, "change")
