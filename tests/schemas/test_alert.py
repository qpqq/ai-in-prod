"""Сохранение исходного времени и области поиска между процессами."""

import json
from pathlib import Path

import pytest

from incident_investigator.schemas.alert import Alert, SearchWindow

PAYMENT = json.loads(Path('scenarios/payment.json').read_text())


def test_equivalent_offsets_share_window() -> None:
    """Разные записи одной минуты задают тот же алерт и границы в UTC."""
    alert = Alert.parse(PAYMENT | {'started_at': '2026-12-01T06:14:00+03:00'})
    assert alert == Alert.parse(PAYMENT)

    window = SearchWindow.before(alert)
    assert window.to_record() == {
        'service': 'payment-service',
        'dataset': 'payments-v2',
        'from': '2026-12-01T02:59:00+00:00',
        'to': '2026-12-01T03:14:00+00:00',
    }
    assert SearchWindow.from_record(window.to_record()) == window


def test_reject_extra_fields() -> None:
    """В снимке не должны оказаться неизвестные параметры источника запроса."""
    with pytest.raises(ValueError, match='fields'):
        Alert.parse(PAYMENT | {'priority': 10})
