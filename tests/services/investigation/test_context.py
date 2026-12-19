"""Проверка решений в контексте уже прочитанных источников."""

from dataclasses import asdict, replace

import pytest

from incident_investigator.schemas.enums import Action
from incident_investigator.schemas.investigation import DraftDecision, Observation, ToolQuery
from incident_investigator.services.investigation.context import (
    MAX_READS,
    Context,
    InvestigationError,
)


def test_unread_citation_is_rejected(context: Context, log_read: Observation) -> None:
    """Даже существующий файл нельзя цитировать до чтения инструментом."""
    context = replace(context, reads=[log_read])
    draft = {'action': 'draft', 'hypothesis': 'h', 'limitations': 'l', 'next_check': 'c', 'sources': ['S2']}

    with pytest.raises(InvestigationError, match='unread source'):
        context.validate_decision(draft)


def test_actions_are_bounded(context: Context, log_read: Observation) -> None:
    """Сначала нужно прочитать документ. После исчерпания бюджета остаётся только черновик."""
    assert Action.DRAFT not in context.allowed

    exhausted = replace(context, reads=[log_read] * MAX_READS)
    assert exhausted.allowed == [Action.DRAFT]

    with pytest.raises(InvestigationError, match='unavailable'):
        exhausted.validate_decision({'action': 'search_logs'})

    with pytest.raises(InvestigationError, match='Unexpected tool fields'):
        context.validate_decision({'action': 'search_logs', 'path': '/tmp/other'})


def test_repeated_query_requires_new_filters(context: Context, log_read: Observation) -> None:
    """Подстановка значений по умолчанию не позволяет дважды выполнить одинаковый поиск."""
    context = replace(context, reads=[log_read])

    with pytest.raises(InvestigationError, match='Repeated'):
        context.validate_decision({'action': 'search_logs', 'arguments': {'level': 'ERROR'}})

    decision = context.validate_decision({'action': 'search_logs', 'arguments': {'contains': 'Timeout'}})
    assert isinstance(decision, ToolQuery)
    assert decision.arguments['contains'] == 'timeout'


@pytest.mark.parametrize(
    'args', [{'limit': 4}, {'limit': True}, {'minutes': 16}, {'path': '../private'}, {'level': 'X'}]
)
def test_invalid_filters(context: Context, args: dict[str, object]) -> None:
    """Отсеять неподдерживаемые параметры до планирования чтения."""

    with pytest.raises(InvestigationError, match='filters'):
        context.validate_decision({'action': 'search_logs', 'arguments': args})


def test_config_requires_observed_pair(context: Context) -> None:
    """Модель не может заказать произвольный файл либо конфигурацию сорвавшегося выпуска."""
    release = {'previous_revision': '123abcd', 'revision': 'abc1234', 'status': 'failed'}
    item = Observation(Action.DEPLOYMENTS, {}, 'S1', {'releases': [release]})
    context = replace(context, reads=[item])
    assert Action.CONFIG not in context.allowed

    release['status'] = 'success'
    # Успех открывает инструмент, но подменить одну из ревизий всё ещё нельзя.
    assert Action.CONFIG in context.allowed

    with pytest.raises(InvestigationError, match='observed release'):
        context.validate_decision({'action': 'diff_config', 'arguments': {'before': '123abcd', 'after': '999abcd'}})


def test_draft_after_empty_read(context: Context) -> None:
    """Пустая выдача не подтверждает догадку, даже когда ответ по форме корректен."""
    empty = Observation(Action.LOGS, {}, None, {})
    context = replace(context, reads=[empty])
    raw = {
        'action': 'draft',
        'hypothesis': 'A failed deployment',
        'sources': [],
        'limitations': 'No matching logs',
        'next_check': 'Check metrics',
    }

    decision = context.validate_decision(raw)
    assert isinstance(decision, DraftDecision)
    assert decision.draft.hypothesis == 'Insufficient evidence'
    assert decision.notice.component == 'payments'

    # Одобряющий видит две отдельные части и после сохранения результата в JSON.
    assert set(asdict(decision)) == {'draft', 'notice'}
