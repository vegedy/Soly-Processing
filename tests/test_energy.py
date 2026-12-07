"""Exercise the v1 energy core without a running service."""

import json
from collections import defaultdict
from datetime import UTC, datetime, timedelta, timezone
from decimal import Decimal, Inexact, localcontext
from itertools import permutations
from pathlib import Path
from typing import Any

import pytest

from soly_processing.energy import (
    EnergyCalculationError,
    EnergyMetric,
    InstallationProfile,
    Measurement,
    QualityIssue,
    QualityReason,
    ResolvedGroup,
    SensorRole,
    from_transport_event,
    integrate_interval,
    power_at,
    resolve_group,
)
from soly_processing.transport import validate_record

CONTRACT = Path(__file__).resolve().parents[1] / "contracts/v1"
START = datetime(2026, 10, 6, 11, tzinfo=UTC)
MINUTE = START + timedelta(minutes=1)
MICROSECOND = timedelta(microseconds=1)
USEC = 1_000_000
PROFILE_DATA = json.loads((CONTRACT / "examples/sensor-profile.json").read_text())
PROFILE = InstallationProfile(PROFILE_DATA["installation_id"], PROFILE_DATA["entities"])
ENTITIES = {role: entity for entity, role in PROFILE.entities}
SEQUENCES: list[dict[str, Any]] = json.loads(
    (CONTRACT / "examples/sequences.json").read_text()
)
WH_TOLERANCE = Decimal("1e-12")


def at(seconds: int) -> datetime:
    return START + timedelta(seconds=seconds)


def measured(role: SensorRole, raw: str, when: datetime = START) -> Measurement:
    return Measurement(PROFILE.installation_id, ENTITIES[role], raw, when)


def group(seconds: int = 0, **states: str) -> ResolvedGroup:
    return resolve_group(
        PROFILE,
        (measured(SensorRole(role), raw, at(seconds)) for role, raw in states.items()),
    )


def test_complete_minute_and_directional_energy() -> None:
    # Optional battery readings mirror the same load, and SOC can be invalid.
    first = group(
        pv="0.9",
        grid="0.3",
        battery_net="600",
        soc_1="unknown",
        shelly_1="600",
        shelly_2="600",
        wallbox="300",
    )
    result = integrate_interval(PROFILE, START, MINUTE, [first])
    power = power_at(result.next_state)
    assert power.house_w == Decimal(600)
    assert power.reading(SensorRole.PV).value == Decimal(900)
    assert power.reading(SensorRole.SOC_1).reason == QualityReason.INVALID_NUMERIC
    assert power.reading(SensorRole.SOC_2).reason == QualityReason.MISSING
    assert power.reading(SensorRole.SHELLY_1).value == Decimal(600)
    for metric, expected in (
        (EnergyMetric.HOUSE, 10),
        (EnergyMetric.PV, 15),
        (EnergyMetric.GRID_IMPORT, 5),
        (EnergyMetric.GRID_EXPORT, 0),
        (EnergyMetric.BATTERY_CHARGE, 10),
        (EnergyMetric.BATTERY_DISCHARGE, 0),
    ):
        coverage = result.energy(metric)
        assert coverage.covered_energy_wh == coverage.energy_wh == Decimal(expected)
        assert coverage.valid_microseconds == 60 * USEC
        assert not coverage.issues


def test_power_change_export_and_discharge() -> None:
    result = integrate_interval(
        PROFILE,
        START,
        MINUTE,
        [
            group(pv="0.9", grid="0.3", battery_net="600"),
            group(30, pv="1.1", grid="-0.2", battery_net="-300"),
        ],
    )
    power = power_at(result.next_state)
    assert power.house_w == 1200
    assert power.reading(SensorRole.GRID).value == -200
    assert power.reading(SensorRole.BATTERY_NET).value == -300
    assert result.energy(EnergyMetric.HOUSE).energy_wh == 15
    assert result.energy(EnergyMetric.GRID_IMPORT).energy_wh == Decimal("2.5")
    export = result.energy(EnergyMetric.GRID_EXPORT).energy_wh
    assert (
        export is not None and abs(export - Decimal("1.666666666667")) <= WH_TOLERANCE
    )
    assert result.energy(EnergyMetric.BATTERY_CHARGE).energy_wh == 5
    assert result.energy(EnergyMetric.BATTERY_DISCHARGE).energy_wh == Decimal("2.5")


def test_negative_house_power_is_signed_and_diagnosed() -> None:
    result = integrate_interval(
        PROFILE, START, MINUTE, [group(pv="0", grid="-0.6", battery_net="0")]
    )
    coverage = result.energy(EnergyMetric.HOUSE)
    assert power_at(result.next_state).house_w == -600
    assert coverage.energy_wh == -10
    assert coverage.valid_microseconds == 60 * USEC
    assert coverage.issues == {QualityIssue(QualityReason.NEGATIVE_HOUSE_POWER, None)}
    assert result.energy(EnergyMetric.GRID_EXPORT).energy_wh == 10


def test_quality_and_independent_coverage() -> None:
    conflict = resolve_group(
        PROFILE,
        [
            measured(SensorRole.BATTERY_NET, "0", at(30)),
            measured(SensorRole.BATTERY_NET, "0.0", at(30)),
            measured(SensorRole.BATTERY_NET, "0", at(30)),
        ],
    )
    result = integrate_interval(
        PROFILE,
        START,
        MINUTE,
        [
            group(pv="0.9", grid="0.3"),
            group(10, battery_net="600"),
            group(20, battery_net="unknown"),
            conflict,
            group(40, battery_net="unavailable"),
            group(50, battery_net="600"),
        ],
    )
    house = result.energy(EnergyMetric.HOUSE)
    assert house.energy_wh is None
    assert house.covered_energy_wh is not None
    assert abs(house.covered_energy_wh - Decimal("3.333333333333")) <= WH_TOLERANCE
    assert house.valid_microseconds == house.invalid_microseconds == 20 * USEC
    assert house.missing_microseconds == house.conflict_microseconds == 10 * USEC
    assert house.issues == {
        QualityIssue(reason, SensorRole.BATTERY_NET)
        for reason in (
            QualityReason.MISSING,
            QualityReason.INVALID_NUMERIC,
            QualityReason.CONFLICT,
        )
    }
    assert result.energy(EnergyMetric.PV).energy_wh == 15
    assert result.energy(EnergyMetric.GRID_IMPORT).energy_wh == 5
    export = result.energy(EnergyMetric.GRID_EXPORT)
    assert export.energy_wh == 0 and export.valid_microseconds == 60 * USEC
    charge = result.energy(EnergyMetric.BATTERY_CHARGE)
    discharge = result.energy(EnergyMetric.BATTERY_DISCHARGE)
    assert (
        charge.energy_wh is None and charge.covered_energy_wh == house.covered_energy_wh
    )
    assert discharge.energy_wh is None and discharge.covered_energy_wh == 0


def test_conflict_precedes_other_coverage_categories_but_preserves_their_reasons() -> (
    None
):
    mixed = resolve_group(
        PROFILE,
        [
            measured(SensorRole.GRID, "0"),
            measured(SensorRole.GRID, "-2"),
            measured(SensorRole.PV, "-1"),
        ],
    )
    house = integrate_interval(PROFILE, START, MINUTE, [mixed]).energy(
        EnergyMetric.HOUSE
    )
    assert house.energy_wh is house.covered_energy_wh is None
    assert house.conflict_microseconds == 60 * USEC
    assert (
        house.valid_microseconds
        == house.missing_microseconds
        == house.invalid_microseconds
        == 0
    )
    assert house.issues == {
        QualityIssue(QualityReason.CONFLICT, SensorRole.GRID),
        QualityIssue(QualityReason.OUT_OF_RANGE, SensorRole.PV),
        QualityIssue(QualityReason.MISSING, SensorRole.BATTERY_NET),
    }


def test_snapshot_microseconds_and_adjacent_intervals() -> None:
    snapshot = Measurement(
        PROFILE.installation_id,
        ENTITIES[SensorRole.PV],
        "3.6",
        at(-43200),
        START + MICROSECOND,
    )
    boundary = START + 2 * MICROSECOND
    end = boundary + MICROSECOND
    initial = group(grid="0", battery_net="0")
    pending = resolve_group(PROFILE, [snapshot])
    followup = resolve_group(PROFILE, [measured(SensorRole.PV, "0", boundary)])
    first = integrate_interval(PROFILE, START, boundary, [initial, pending])
    house = first.energy(EnergyMetric.HOUSE)
    assert house.covered_energy_wh == Decimal("0.000001")
    assert house.energy_wh is None
    assert house.missing_microseconds == house.valid_microseconds == 1
    assert power_at(first.next_state).house_w == 3600
    with pytest.raises(ValueError, match="outside"):
        integrate_interval(PROFILE, START, boundary, [initial, pending, followup])
    carried = integrate_interval(PROFILE, boundary, end, [], first.next_state)
    assert carried.energy(EnergyMetric.HOUSE).energy_wh == Decimal("0.000001")
    second = integrate_interval(PROFILE, boundary, end, [followup], first.next_state)
    zero = second.energy(EnergyMetric.HOUSE)
    assert zero.energy_wh == zero.covered_energy_wh == Decimal(0)
    assert zero.valid_microseconds == 1 and not zero.issues
    assert power_at(first.next_state).house_w == 3600


@pytest.mark.parametrize(
    "raw",
    [
        "unknown",
        "unavailable",
        "",
        "NaN",
        "sNaN",
        "Inf",
        "-Infinity",
        "text",
        "\x00",
        "\ud800",
    ],
)
def test_invalid_state_does_not_replace_missing_with_zero(raw: str) -> None:
    result = integrate_interval(
        PROFILE, START, MINUTE, [group(pv=raw, grid="0", battery_net="0")]
    )
    house = result.energy(EnergyMetric.HOUSE)
    assert house.covered_energy_wh is house.energy_wh is None
    assert house.invalid_microseconds == 60 * USEC
    assert house.issues == {QualityIssue(QualityReason.INVALID_NUMERIC, SensorRole.PV)}


@pytest.mark.parametrize(
    ("role", "raw"),
    [
        (SensorRole.PV, "-0.00001"),
        (SensorRole.WALLBOX, "-1"),
        (SensorRole.SOC_1, "-0.01"),
        (SensorRole.SOC_2, "100.0001"),
    ],
)
def test_v1_range_limits(role: SensorRole, raw: str) -> None:
    [(_, reading)] = resolve_group(PROFILE, [measured(role, raw)]).changes
    assert reading.value is None and reading.reason == QualityReason.OUT_OF_RANGE


def test_v1_catalog_roles_and_normalized_units() -> None:
    catalog = json.loads((CONTRACT / "sensor-catalog.json").read_text())["roles"]
    assert {row["role"] for row in catalog} == set(SensorRole)
    minimum = {
        ENTITIES[SensorRole(row["role"])]: row["role"]
        for row in catalog
        if row["required_in_source_profile"]
    }
    InstallationProfile(PROFILE.installation_id, minimum)
    for entity in minimum:
        with pytest.raises(ValueError, match="Missing required"):
            InstallationProfile(
                PROFILE.installation_id,
                {k: v for k, v in minimum.items() if k != entity},
            )
    for row in catalog:
        role = SensorRole(row["role"])
        [(_, reading)] = resolve_group(PROFILE, [measured(role, "1.25")]).changes
        assert reading.value == (
            Decimal(1250) if row["source_unit"] == "kW" else Decimal("1.25")
        )
    result = group(soc_1="0", soc_2="100", shelly_1="-150", pv="-0")
    assert all(reading.reason is None for _, reading in result.changes)


def test_rejects_bad_profiles_times_groups_and_carry() -> None:
    with pytest.raises(ValueError, match="only once"):
        InstallationProfile(
            PROFILE.installation_id,
            {**PROFILE_DATA["entities"], "sensor.mirror": "battery_net"},
        )
    with pytest.raises(ValueError, match="SensorRole"):
        InstallationProfile(
            PROFILE.installation_id,
            {**PROFILE_DATA["entities"], "sensor.other": "other"},
        )
    with pytest.raises(ValueError, match="whitespace"):
        InstallationProfile("invalid name", PROFILE_DATA["entities"])
    with pytest.raises(ValueError, match="offset"):
        measured(SensorRole.PV, "0", START.replace(tzinfo=None))
    with pytest.raises(ValueError, match="valid_from"):
        Measurement(
            PROFILE.installation_id, ENTITIES[SensorRole.PV], "0", START, at(-1)
        )
    with pytest.raises(ValueError, match="at least one"):
        resolve_group(PROFILE, [])
    with pytest.raises(ValueError, match="not bound"):
        resolve_group(
            PROFILE, [Measurement(PROFILE.installation_id, "sensor.other", "0", START)]
        )
    with pytest.raises(ValueError, match="installation"):
        resolve_group(
            PROFILE, [Measurement("other", ENTITIES[SensorRole.PV], "0", START)]
        )
    with pytest.raises(ValueError, match="one effective time"):
        resolve_group(
            PROFILE,
            [measured(SensorRole.PV, "0"), measured(SensorRole.GRID, "0", at(1))],
        )
    other = InstallationProfile("other", PROFILE_DATA["entities"])
    first = group(pv="0", grid="0", battery_net="0")
    with pytest.raises(ValueError, match="group does not match"):
        integrate_interval(other, START, MINUTE, [first])
    for misordered in ([first, first], [group(1, pv="0"), first]):
        with pytest.raises(ValueError, match="strictly increasing"):
            integrate_interval(PROFILE, START, MINUTE, misordered)
    with pytest.raises(ValueError, match="outside"):
        integrate_interval(PROFILE, START, MINUTE, [group(-1, pv="0")])
    with pytest.raises(ValueError, match="start < end"):
        integrate_interval(PROFILE, START, START, [])
    state = integrate_interval(PROFILE, START, MINUTE, [first]).next_state
    with pytest.raises(ValueError, match="Initial state"):
        integrate_interval(PROFILE, START, MINUTE, [], state)
    with pytest.raises(ValueError, match="Initial state"):
        integrate_interval(other, MINUTE, MINUTE + timedelta(minutes=1), [], state)


def test_arithmetic_has_fixed_context_and_reports_overflow() -> None:
    with localcontext() as context:
        context.prec = 2
        context.traps[Inexact] = True
        result = integrate_interval(
            PROFILE, START, MINUTE, [group(pv="0.9", grid="0.3", battery_net="601")]
        )
        with pytest.raises(EnergyCalculationError, match="Decimal range"):
            group(pv="1e1000000")
        with pytest.raises(EnergyCalculationError, match="Decimal range"):
            integrate_interval(PROFILE, START, MINUTE, [group(battery_net="1e999998")])
    energy = result.energy(EnergyMetric.HOUSE).energy_wh
    assert (
        energy is not None and abs(energy - Decimal("9.983333333333")) <= WH_TOLERANCE
    )


def test_transport_adapter_preserves_raw_state_and_normalizes_times() -> None:
    raw = " \x00Grüße\ud800\n"
    source_time = "2026-10-06T10:59:57.918502Z"
    payload = {
        "schema_version": 1,
        "event_type": "measurement",
        "installation_id": PROFILE.installation_id,
        "entity_id": ENTITIES[SensorRole.PV],
        "state": raw,
        "measurement_kind": "snapshot",
        "ts": source_time,
        "valid_from": "2026-10-06T11:00:00.000001Z",
    }
    event = validate_record(
        PROFILE.installation_id.encode(), json.dumps(payload).encode()
    )
    measurement = from_transport_event(event)
    assert measurement is not None and measurement.raw_state == raw
    assert measurement.ts == datetime.fromisoformat(source_time)
    assert measurement.effective_at == START + MICROSECOND
    same = measured(SensorRole.PV, "0", START.astimezone(timezone(timedelta(hours=2))))
    assert same.ts == START and same.ts.tzinfo == UTC


@pytest.mark.parametrize("sequence", SEQUENCES, ids=[row["name"] for row in SEQUENCES])
def test_published_v1_sequences_and_arrival_permutations(
    sequence: dict[str, Any],
) -> None:
    for arrival in permutations(sequence["events"]):
        candidates: dict[datetime, list[Measurement]] = defaultdict(list)
        for payload in arrival:
            event = validate_record(
                PROFILE.installation_id.encode(), json.dumps(payload).encode()
            )
            measurement = from_transport_event(event)
            if measurement is not None:
                candidates[measurement.effective_at].append(measurement)
        actual = []
        for when in sorted(candidates):
            for role, reading in resolve_group(PROFILE, candidates[when]).changes:
                actual.append((when, role, reading.value, reading.reason))
        expected: list[
            tuple[datetime, SensorRole, Decimal | None, QualityReason | None]
        ] = []
        for transition in sequence["expected"]:
            role = dict(PROFILE.entities)[transition["entity_id"]]
            when = datetime.fromisoformat(transition["at"])
            quality = transition["quality"]
            if quality == "valid":
                value = Decimal(transition["state"]) * (
                    1000 if role in (SensorRole.PV, SensorRole.GRID) else 1
                )
                expected.append((when, role, value, None))
            else:
                reason = (
                    QualityReason.CONFLICT
                    if quality == "conflict"
                    else QualityReason.INVALID_NUMERIC
                )
                expected.append((when, role, None, reason))
        assert sorted(actual) == sorted(expected)
