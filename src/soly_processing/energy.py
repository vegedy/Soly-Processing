"""Deterministic v1 power balance and energy integration for one installation."""

from collections.abc import Iterable, Iterator, Mapping
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime
from decimal import (
    ROUND_HALF_EVEN,
    Context,
    Decimal,
    DecimalException,
    InvalidOperation,
    Overflow,
    Underflow,
    localcontext,
)
from enum import StrEnum

from soly_processing.transport import TransportEvent


class SensorRole(StrEnum):
    PV = "pv"
    GRID = "grid"
    BATTERY_NET = "battery_net"
    SOC_1 = "soc_1"
    SOC_2 = "soc_2"
    SHELLY_1 = "shelly_1"
    SHELLY_2 = "shelly_2"
    WALLBOX = "wallbox"


class EnergyMetric(StrEnum):
    HOUSE = "house"
    PV = "pv"
    GRID_IMPORT = "grid_import"
    GRID_EXPORT = "grid_export"
    BATTERY_CHARGE = "battery_charge"
    BATTERY_DISCHARGE = "battery_discharge"


class QualityReason(StrEnum):
    MISSING = "missing"
    INVALID_NUMERIC = "invalid_numeric"
    OUT_OF_RANGE = "out_of_range"
    CONFLICT = "conflict"
    NEGATIVE_HOUSE_POWER = "negative_house_power"


class EnergyCalculationError(ArithmeticError):
    """A finite input or result exceeds the supported Decimal range."""


_CORE_ROLES = (SensorRole.PV, SensorRole.GRID, SensorRole.BATTERY_NET)
_SOC_ROLES = (SensorRole.SOC_1, SensorRole.SOC_2)
_REQUIRED_ROLES = frozenset((*_CORE_ROLES, *_SOC_ROLES))
_ZERO = Decimal(0)
_MICROSECONDS_PER_HOUR = 3_600_000_000
_DECIMAL_CONTEXT = Context(
    prec=34,
    rounding=ROUND_HALF_EVEN,
    Emin=-999999,
    Emax=999999,
    capitals=1,
    clamp=0,
    flags=[],
    traps=[InvalidOperation, Overflow, Underflow],
)


@contextmanager
def _arithmetic() -> Iterator[None]:
    try:
        with localcontext(_DECIMAL_CONTEXT):
            yield
    except DecimalException as error:
        raise EnergyCalculationError(
            "Energy calculation exceeds the Decimal range."
        ) from error


def _check_identifier(value: str, field_name: str) -> None:
    if not isinstance(value, str) or not value or any(char.isspace() for char in value):
        raise ValueError(
            f"{field_name} must be a nonempty identifier without whitespace."
        )
    value.encode("utf-8")


def _utc(value: datetime) -> datetime:
    if value.utcoffset() is None:
        raise ValueError("Time must include an explicit UTC offset.")
    return value.astimezone(UTC)


@dataclass(frozen=True, slots=True, init=False)
class InstallationProfile:
    """An instance of the v1 installation-to-entity mapping."""

    installation_id: str
    entities: tuple[tuple[str, SensorRole], ...]

    def __init__(self, installation_id: str, entities: Mapping[str, str]) -> None:
        _check_identifier(installation_id, "installation_id")
        bindings = []
        for entity, name in entities.items():
            _check_identifier(entity, "entity_id")
            bindings.append((entity, SensorRole(name)))
        roles = {role for _, role in bindings}
        if len(roles) != len(bindings):
            raise ValueError("Each sensor role may be bound only once.")
        if missing := _REQUIRED_ROLES - roles:
            raise ValueError(
                f"Missing required sensor roles: {', '.join(sorted(missing))}."
            )
        object.__setattr__(self, "installation_id", installation_id)
        object.__setattr__(self, "entities", tuple(sorted(bindings)))


@dataclass(frozen=True, slots=True)
class Measurement:
    installation_id: str
    entity_id: str
    raw_state: str = field(repr=False)
    ts: datetime
    valid_from: datetime | None = None

    def __post_init__(self) -> None:
        _check_identifier(self.installation_id, "installation_id")
        _check_identifier(self.entity_id, "entity_id")
        if not isinstance(self.raw_state, str):
            raise ValueError("Measurement state must be a raw string.")
        object.__setattr__(self, "ts", _utc(self.ts))
        if self.valid_from is not None:
            boundary = _utc(self.valid_from)
            if boundary < self.ts:
                raise ValueError("Snapshot valid_from must be at or after ts.")
            object.__setattr__(self, "valid_from", boundary)

    @property
    def effective_at(self) -> datetime:
        return self.valid_from if self.valid_from is not None else self.ts


def from_transport_event(event: TransportEvent) -> Measurement | None:
    """Adapt a validated event, preserving its original raw string and time fields."""
    if event.event_type == "tick":
        return None
    if event.entity_id is None or event.raw_state is None:
        raise ValueError("A validated measurement requires an entity and raw state.")
    return Measurement(
        event.installation_id.decode("utf-8"),
        event.entity_id.decode("utf-8"),
        event.raw_state.decode("utf-8", errors="surrogatepass"),
        datetime.fromisoformat(event.ts),
        datetime.fromisoformat(event.valid_from)
        if event.valid_from is not None
        else None,
    )


@dataclass(frozen=True, slots=True)
class SensorReading:
    """A normalized value in W or percent, or the reason it is unavailable."""

    value: Decimal | None
    reason: QualityReason | None = None


_MISSING = SensorReading(None, QualityReason.MISSING)


@dataclass(frozen=True, slots=True)
class ResolvedGroup:
    profile: InstallationProfile
    at: datetime
    changes: tuple[tuple[SensorRole, SensorReading], ...]


def _normalize(role: SensorRole, raw: str) -> SensorReading:
    try:
        value = Decimal(raw)
    except InvalidOperation:
        return SensorReading(None, QualityReason.INVALID_NUMERIC)
    if not value.is_finite():
        return SensorReading(None, QualityReason.INVALID_NUMERIC)
    if role in _SOC_ROLES and not 0 <= value <= 100:
        return SensorReading(None, QualityReason.OUT_OF_RANGE)
    if role in (SensorRole.PV, SensorRole.WALLBOX) and value < 0:
        return SensorReading(None, QualityReason.OUT_OF_RANGE)
    if role in (SensorRole.PV, SensorRole.GRID):
        value *= 1000
    else:
        value = +value
    return SensorReading(value)


def resolve_group(
    profile: InstallationProfile, measurements: Iterable[Measurement]
) -> ResolvedGroup:
    """Resolve one open group after all candidates for its effective UTC time arrive."""
    roles = dict(profile.entities)
    at = None
    states: dict[SensorRole, set[str]] = {}
    for measurement in measurements:
        if measurement.installation_id != profile.installation_id:
            raise ValueError("Measurement installation does not match the profile.")
        role = roles.get(measurement.entity_id)
        if role is None:
            raise ValueError("Measurement entity is not bound in the profile.")
        if at is None:
            at = measurement.effective_at
        elif at != measurement.effective_at:
            raise ValueError("A group must share one effective time.")
        states.setdefault(role, set()).add(measurement.raw_state)
    if at is None:
        raise ValueError("A group must contain at least one measurement.")
    with _arithmetic():
        changes = tuple(
            (
                role,
                SensorReading(None, QualityReason.CONFLICT)
                if len(values) > 1
                else _normalize(role, next(iter(values))),
            )
            for role, values in sorted(states.items())
        )
    return ResolvedGroup(profile, at, changes)


@dataclass(frozen=True, slots=True)
class IntervalState:
    """State at the right boundary of a finalized half-open interval."""

    profile: InstallationProfile
    at: datetime
    _readings: tuple[tuple[SensorRole, SensorReading], ...]


@dataclass(frozen=True, slots=True)
class QualityIssue:
    reason: QualityReason
    role: SensorRole | None


@dataclass(frozen=True, slots=True)
class PowerSnapshot:
    house_w: Decimal | None
    house_issues: frozenset[QualityIssue]
    readings: tuple[tuple[SensorRole, SensorReading], ...]

    def reading(self, role: SensorRole) -> SensorReading:
        return dict(self.readings).get(role, _MISSING)


def _house_power(
    readings: Mapping[SensorRole, SensorReading],
) -> tuple[Decimal | None, frozenset[QualityIssue]]:
    pv, grid, battery = (readings[role].value for role in _CORE_ROLES)
    if pv is None or grid is None or battery is None:
        return None, frozenset(
            QualityIssue(reason, role)
            for role in _CORE_ROLES
            if (reason := readings[role].reason) is not None
        )
    house = pv + grid - battery
    if house < 0:
        return house, frozenset(
            {QualityIssue(QualityReason.NEGATIVE_HOUSE_POWER, None)}
        )
    return house, frozenset()


def power_at(state: IntervalState) -> PowerSnapshot:
    """Return the power carried into the next interval before applying its groups."""
    with _arithmetic():
        house, issues = _house_power(dict(state._readings))
    return PowerSnapshot(house, issues, state._readings)


@dataclass(frozen=True, slots=True)
class EnergyCoverage:
    covered_energy_wh: Decimal | None
    energy_wh: Decimal | None
    valid_microseconds: int
    missing_microseconds: int
    invalid_microseconds: int
    conflict_microseconds: int
    issues: frozenset[QualityIssue]


@dataclass(frozen=True, slots=True)
class IntervalResult:
    start: datetime
    end: datetime
    energies: tuple[tuple[EnergyMetric, EnergyCoverage], ...]
    next_state: IntervalState

    def energy(self, metric: EnergyMetric) -> EnergyCoverage:
        return dict(self.energies)[metric]


@dataclass(slots=True)
class _Accumulator:
    watt_microseconds: Decimal = _ZERO
    valid: int = 0
    missing: int = 0
    invalid: int = 0
    conflict: int = 0
    issues: set[QualityIssue] = field(default_factory=set)

    def add(
        self, power: Decimal | None, issues: frozenset[QualityIssue], width: int
    ) -> None:
        self.issues.update(issues)
        if power is not None:
            self.watt_microseconds += power * width
            self.valid += width
        else:
            reasons = {issue.reason for issue in issues}
            if QualityReason.CONFLICT in reasons:
                self.conflict += width
            elif reasons - {QualityReason.MISSING}:
                self.invalid += width
            else:
                self.missing += width

    def result(self, width: int) -> EnergyCoverage:
        covered = (
            self.watt_microseconds / _MICROSECONDS_PER_HOUR if self.valid else None
        )
        return EnergyCoverage(
            covered,
            covered if self.valid == width else None,
            self.valid,
            self.missing,
            self.invalid,
            self.conflict,
            frozenset(self.issues),
        )


def _microseconds(start: datetime, end: datetime) -> int:
    delta = end - start
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


def integrate_interval(
    profile: InstallationProfile,
    start: datetime,
    end: datetime,
    groups: Iterable[ResolvedGroup],
    initial_state: IntervalState | None = None,
) -> IntervalResult:
    """Integrate a caller-finalized interval with zero-order hold and exact time."""
    start, end = _utc(start), _utc(end)
    if end <= start:
        raise ValueError("An interval must have start < end.")
    if initial_state is None:
        readings = dict.fromkeys((role for _, role in profile.entities), _MISSING)
    else:
        if initial_state.profile != profile or initial_state.at != start:
            raise ValueError(
                "Initial state must belong to this profile at interval start."
            )
        readings = dict(initial_state._readings)
    totals = {metric: _Accumulator() for metric in EnergyMetric}

    def accumulate(width: int) -> None:
        if width == 0:
            return
        house, issues = _house_power(readings)
        totals[EnergyMetric.HOUSE].add(house, issues, width)
        pv = readings[SensorRole.PV]
        totals[EnergyMetric.PV].add(pv.value, _sensor_issues(SensorRole.PV, pv), width)
        for role, positive, negative in (
            (SensorRole.GRID, EnergyMetric.GRID_IMPORT, EnergyMetric.GRID_EXPORT),
            (
                SensorRole.BATTERY_NET,
                EnergyMetric.BATTERY_CHARGE,
                EnergyMetric.BATTERY_DISCHARGE,
            ),
        ):
            reading = readings[role]
            value, issues = reading.value, _sensor_issues(role, reading)
            totals[positive].add(
                max(_ZERO, value) if value is not None else None, issues, width
            )
            totals[negative].add(
                max(_ZERO, value.copy_negate()) if value is not None else None,
                issues,
                width,
            )

    with _arithmetic():
        cursor = start
        previous = None
        for group in groups:
            if group.profile != profile:
                raise ValueError("Time group does not match the interval profile.")
            if not start <= group.at < end:
                raise ValueError("Time group lies outside the half-open interval.")
            if previous is not None and group.at <= previous:
                raise ValueError("Time groups must be in strictly increasing order.")
            accumulate(_microseconds(cursor, group.at))
            readings.update(group.changes)
            cursor = previous = group.at
        accumulate(_microseconds(cursor, end))
        width = _microseconds(start, end)
        energies = tuple(
            (metric, total.result(width)) for metric, total in totals.items()
        )
    next_state = IntervalState(profile, end, tuple(sorted(readings.items())))
    return IntervalResult(start, end, energies, next_state)


def _sensor_issues(role: SensorRole, reading: SensorReading) -> frozenset[QualityIssue]:
    return (
        frozenset({QualityIssue(reading.reason, role)})
        if reading.reason
        else frozenset()
    )
