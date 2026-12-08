"""UTC window boundaries, pending measurements and v1 result rows."""

import json
from collections.abc import Iterator
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import ROUND_HALF_EVEN, Context, Decimal, InvalidOperation, localcontext

from soly_processing.energy import (
    EnergyCalculationError,
    InstallationProfile,
    IntervalResult,
    IntervalState,
    Measurement,
    integrate_interval,
    resolve_group,
)

EPOCH = datetime(1970, 1, 1, tzinfo=UTC)
MINUTE_US = 60_000_000
WH_QUANTUM = Decimal("1e-12")

type Pending = dict[int, dict[str, set[str]]]


def epoch_us(at: datetime) -> int:
    delta = at - EPOCH
    return (delta.days * 86400 + delta.seconds) * 1_000_000 + delta.microseconds


def instant(us: int) -> datetime:
    return EPOCH + timedelta(microseconds=us)


def minute_start(us: int) -> int:
    return us // MINUTE_US * MINUTE_US


@dataclass(frozen=True, slots=True)
class Evaluation:
    id: str
    start_us: int
    end_us: int

    def __post_init__(self) -> None:
        if self.end_us <= self.start_us:
            raise ValueError("Evaluation start must precede end.")
        if not self.id or "\x00" in self.id or any(c.isspace() for c in self.id):
            raise ValueError(
                "Evaluation ID must be nonempty and contain no whitespace or NUL."
            )
        self.id.encode("utf-8")

    def interval(self, window_us: int) -> tuple[int, int]:
        return max(self.start_us, window_us), min(self.end_us, window_us + MINUTE_US)

    def closing_timer(self, window_us: int) -> int:
        # Ceiling: a fractional-ms endpoint must not close early.
        return (self.interval(window_us)[1] + 999) // 1000


@dataclass(frozen=True, slots=True)
class Cursor:
    window_us: int
    readings: IntervalState | None = None

    def is_late(self, effective_us: int, watermark_ms: int) -> bool:
        # A watermark closes all records timestamped in its millisecond bucket.
        return effective_us < self.window_us or effective_us // 1000 <= watermark_ms


def remember(pending: Pending, measurement: Measurement, effective_us: int) -> None:
    candidates = pending.setdefault(effective_us, {}).setdefault(
        measurement.entity_id, set()
    )
    # Two distinct raw values are already sufficient to make this group conflict.
    if len(candidates) < 2:
        candidates.add(measurement.raw_state)


def evaluate_window(
    evaluation: Evaluation,
    cursor: Cursor,
    profile: InstallationProfile,
    pending: Pending,
) -> IntervalResult:
    start, end = evaluation.interval(cursor.window_us)
    groups = []
    for effective_us, entities in sorted(pending.items()):
        at = instant(effective_us)
        groups.append(
            resolve_group(
                profile,
                (
                    Measurement(profile.installation_id, entity, raw, at)
                    for entity, states in entities.items()
                    for raw in states
                ),
            )
        )
    return integrate_interval(
        profile, instant(start), instant(end), groups, cursor.readings
    )


def wh_text(value: Decimal | None) -> str | None:
    if value is None:
        return None
    try:
        with localcontext(Context(prec=38, rounding=ROUND_HALF_EVEN)):
            return format(value.quantize(WH_QUANTUM), "f")
    except InvalidOperation as error:
        raise EnergyCalculationError("Energy does not fit DECIMAL(38,12).") from error


def result_rows(
    evaluation: Evaluation, window_us: int, result: IntervalResult
) -> Iterator[tuple[object, ...]]:
    start, end = evaluation.interval(window_us)
    partial = end - start != MINUTE_US
    installation = result.next_state.profile.installation_id.encode("utf-8")
    for metric, coverage in result.energies:
        reasons = sorted(
            (issue.reason.value, issue.role or "") for issue in coverage.issues
        )
        yield (
            evaluation.id,
            installation,
            window_us,
            metric.value,
            1,
            evaluation.start_us,
            evaluation.end_us,
            window_us + MINUTE_US,
            start,
            end,
            partial,
            wh_text(coverage.covered_energy_wh),
            None if partial else wh_text(coverage.energy_wh),
            coverage.valid_microseconds,
            coverage.missing_microseconds,
            coverage.invalid_microseconds,
            coverage.conflict_microseconds,
            json.dumps(
                [{"reason": reason, "role": role or None} for reason, role in reasons],
                separators=(",", ":"),
            ),
        )
