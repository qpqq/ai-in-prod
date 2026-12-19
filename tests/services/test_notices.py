"""Проверка границы между внутренним разбором и текстом для пользователей."""

import pytest

from incident_investigator.schemas.enums import Component, IncidentStatus
from incident_investigator.schemas.notice import MAX_MESSAGE_CHARS, MAX_TITLE_CHARS
from incident_investigator.services.notices import prepare_notice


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
