"""Проверка решений в контексте уже прочитанных источников."""

import pytest

from incident_investigator.schemas.enums import Action
from incident_investigator.services.investigation.context import (
    MAX_READS,
    Context,
    InvestigationError,
    Observation,
    validate_decision,
)

LOG: Observation = {
    'action': Action.LOGS,
    'arguments': {'level': 'ERROR', 'contains': '', 'limit': 3, 'minutes': 15},
    'id': 'S1',
    'data': {'matches': 12},
}


def test_unread_citation_is_rejected() -> None:
    """Даже существующий файл нельзя цитировать до чтения инструментом."""
    context = Context({}, {}, [LOG])
    draft = {'action': 'draft', 'hypothesis': 'h', 'limitations': 'l', 'next_check': 'c', 'sources': ['S2']}

    with pytest.raises(InvestigationError, match='unread source'):
        validate_decision(draft, context)


def test_actions_are_bounded() -> None:
    """Сначала нужно прочитать документ. После исчерпания бюджета остаётся только черновик."""
    context = Context({}, {}, [])
    assert Action.DRAFT not in context.allowed

    exhausted = Context({}, {}, [LOG] * MAX_READS)
    assert exhausted.allowed == [Action.DRAFT]

    with pytest.raises(InvestigationError, match='unavailable'):
        validate_decision({'action': 'search_logs'}, exhausted)

    with pytest.raises(InvestigationError, match='Unexpected tool fields'):
        validate_decision({'action': 'search_logs', 'path': '/tmp/other'}, context)


def test_repeated_query_requires_new_filters() -> None:
    """Подстановка значений по умолчанию не позволяет дважды выполнить одинаковый поиск."""
    context = Context({}, {}, [LOG])

    with pytest.raises(InvestigationError, match='Repeated'):
        validate_decision({'action': 'search_logs', 'arguments': {'level': 'ERROR'}}, context)

    decision = validate_decision({'action': 'search_logs', 'arguments': {'contains': 'Timeout'}}, context)
    assert decision['arguments']['contains'] == 'timeout'


@pytest.mark.parametrize(
    'args', [{'limit': 4}, {'limit': True}, {'minutes': 16}, {'path': '../private'}, {'level': 'X'}]
)
def test_invalid_filters(args: dict[str, object]) -> None:
    """Отсеять неподдерживаемые параметры до планирования чтения."""

    with pytest.raises(InvestigationError, match='filters'):
        validate_decision({'action': 'search_logs', 'arguments': args}, Context({}, {}, []))


def test_config_requires_observed_pair() -> None:
    """Модель не может заказать произвольный файл либо конфигурацию сорвавшегося выпуска."""
    release = {'previous_revision': '123abcd', 'revision': 'abc1234', 'status': 'failed'}
    item: Observation = {'action': Action.DEPLOYMENTS, 'arguments': {}, 'id': 'S1', 'data': {'releases': [release]}}
    context = Context({}, {}, [item])
    assert Action.CONFIG not in context.allowed

    release['status'] = 'success'
    # Успех открывает инструмент, но подменить одну из ревизий всё ещё нельзя.
    assert Action.CONFIG in context.allowed

    with pytest.raises(InvestigationError, match='observed release'):
        validate_decision({'action': 'diff_config', 'arguments': {'before': '123abcd', 'after': '999abcd'}}, context)
