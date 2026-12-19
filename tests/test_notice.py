"""Проверка границы между внутренним разбором и текстом для пользователей."""

from dataclasses import asdict

import pytest

from incident_investigator.enums import Component, IncidentStatus
from incident_investigator.notice import MAX_MESSAGE_CHARS, MAX_TITLE_CHARS, Notice, prepare_notice


@pytest.mark.parametrize(
    'suggestion',
    [
        {},
        'Publish now',
        {'title': 'Payments', 'message': '  '},
        {'title': 'Payments', 'message': 'Found DB_POOL_SIZE in S1.'},
        {'title': 'Payments', 'message': 'Everything is resolved.'},
        {'title': 'Payments', 'message': 'See https://internal.example'},
        {'title': 'Payments', 'message': 'Investigating.', 'component': 'file_uploads'},
        {'title': 'Payments', 'message': 'Investigating.', 'status': 'resolved'},
        {'title': 'X' * (MAX_TITLE_CHARS + 1), 'message': 'Investigating.'},
        {'title': 'Payments', 'message': 'X' * (MAX_MESSAGE_CHARS + 1)},
    ],
)
def test_invalid_suggestion_uses_template(suggestion: object) -> None:
    """Неподходящий текст заменяется до показа инженеру, вместе с заголовком."""
    notice = prepare_notice('payment-service', suggestion)
    assert notice == prepare_notice('payment-service', None)
    assert notice.component == Component.PAYMENTS
    assert notice.status == IncidentStatus.INVESTIGATING


def test_receiver_never_rewrites_approved_notice() -> None:
    """Получатель отклоняет испорченное сообщение без подстановки шаблона."""
    notice = prepare_notice('upload-service', None)
    assert Notice.parse(asdict(notice)) == notice

    with pytest.raises(ValueError):
        Notice.parse(asdict(notice) | {'message': 'Deployment a81f2c9 failed.'})
