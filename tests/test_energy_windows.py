"""Check window boundaries, buffered groups and the checkpoint state shape."""

import pickle
from decimal import Decimal
from itertools import permutations

import pytest

from soly_processing.energy import (
    EnergyCalculationError,
    EnergyMetric,
    InstallationProfile,
    Measurement,
)
from soly_processing.energy_windows import (
    MINUTE_US,
    Cursor,
    Evaluation,
    Pending,
    epoch_us,
    evaluate_window,
    instant,
    minute_start,
    remember,
    result_rows,
    wh_text,
)

PROFILE = InstallationProfile(
    "demo",
    {
        "pv": "pv",
        "grid": "grid",
        "battery": "battery_net",
        "soc1": "soc_1",
        "soc2": "soc_2",
    },
)


def hold(pending: Pending, entity: str, raw: str, us: int) -> None:
    measurement = Measurement(
        PROFILE.installation_id, entity, raw, instant(us - 10), instant(us)
    )
    remember(pending, measurement, epoch_us(measurement.effective_at))


def test_exact_boundaries_and_partial_state_transfer() -> None:
    evaluation = Evaluation("demo", -500_000, MINUTE_US + 5)
    assert minute_start(evaluation.start_us) == -MINUTE_US
    assert evaluation.closing_timer(MINUTE_US) == 60_001
    lead = Cursor(-MINUTE_US)
    pending: Pending = {}
    for entity, state in [("pv", "0.9"), ("grid", "0.3"), ("battery", "600")]:
        hold(pending, entity, state, -1)
    first = evaluate_window(evaluation, lead, PROFILE, pending)
    assert first.energy(EnergyMetric.HOUSE).valid_microseconds == 1
    row = next(result_rows(evaluation, lead.window_us, first))
    assert row[10:17] == (True, "0.000000166667", None, 1, 499_999, 0, 0)
    carried = Cursor(0, first.next_state)
    restored = pickle.loads(pickle.dumps(carried))
    assert restored == carried
    second = evaluate_window(evaluation, restored, PROFILE, {})
    assert second.energy(EnergyMetric.HOUSE).energy_wh == Decimal(10)
    trailing = evaluate_window(
        evaluation, Cursor(MINUTE_US, second.next_state), PROFILE, {}
    )
    row = next(result_rows(evaluation, MINUTE_US, trailing))
    assert row[10:17] == (True, "0.000000833333", None, 5, 0, 0, 0)


def test_open_group_permutations_and_quality() -> None:
    evaluation = Evaluation("demo", 0, MINUTE_US)
    equivalent = None
    for order in permutations(("0", "0", "0.0", "1")):
        pending: Pending = {}
        for entity, raw in [("pv", "0.9"), ("grid", "0.3"), ("battery", "600")]:
            hold(pending, entity, raw, 0)
        for raw in order:
            hold(pending, "battery", raw, 20_000_001)
        hold(pending, "pv", "0.6", 20_000_001)
        hold(pending, "battery", "600", 30_000_002)
        result = evaluate_window(evaluation, Cursor(0), PROFILE, pending)
        coverage = result.energy(EnergyMetric.HOUSE)
        assert coverage.conflict_microseconds == 10_000_001
        assert coverage.valid_microseconds == 49_999_999
        assert coverage.energy_wh is None
        if equivalent is None:
            equivalent = coverage
        assert coverage == equivalent


def test_late_millisecond_bucket_and_restored_cursor() -> None:
    assert Cursor(0).is_late(999, 0)
    assert not Cursor(0).is_late(1000, 0)
    assert Cursor(MINUTE_US).is_late(MINUTE_US - 1, -(2**63))
    assert not Cursor(MINUTE_US).is_late(MINUTE_US, -(2**63))


def test_postgres_precision_and_overflow() -> None:
    assert wh_text(Decimal("0.0000000000005")) == "0.000000000000"
    assert wh_text(Decimal("0.0000000000015")) == "0.000000000002"
    assert wh_text(Decimal("-1e25")) == "-10000000000000000000000000.000000000000"
    with pytest.raises(EnergyCalculationError, match=r"DECIMAL\(38,12\)"):
        wh_text(Decimal("1e26"))
