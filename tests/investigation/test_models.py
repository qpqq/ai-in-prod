"""Контракт HTTP-клиента и проверки решения без сетевых обращений."""

import json

import httpx
import pytest

from incident_investigator.investigation.context import (
    MAX_READS,
    Context,
    InvestigationError,
    Observation,
    validate_decision,
)
from incident_investigator.investigation.models import ChatModel
from incident_investigator.schemas.enums import Action

LOG: Observation = {
    'action': Action.LOGS,
    'arguments': {'level': 'ERROR', 'contains': '', 'limit': 3, 'minutes': 15},
    'id': 'S1',
    'data': {'matches': 12},
}


def test_http_request_uses_only_read_evidence() -> None:
    """Транспорт в памяти принимает запрос и возвращает следующий шаг без запуска модели."""
    context = Context({'service': 'payments'}, {}, [LOG])

    def respond(request: httpx.Request) -> httpx.Response:
        """Проверить видимость данных и ограничение генерации на границе клиента."""
        body = json.loads(request.content)
        assert body['model'] == 'fixture'
        assert body['max_tokens'] > 0

        prompt = json.loads(body['messages'][-1]['content'])
        assert prompt['observations'] == [LOG]
        assert 'search_logs' in prompt['allowed']
        assert 'draft' in prompt['allowed']

        return httpx.Response(
            200,
            json={
                'choices': [
                    {'message': {'content': '{"action":"query_metrics","arguments":{"names":["db_pool_size"]}}'}}
                ]
            },
        )

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        model = ChatModel(client, 'https://example.invalid/chat/completions', 'fixture')
        assert validate_decision(model.decide(context).decision, context) == {
            'action': Action.METRICS,
            'arguments': {'names': ['db_pool_size']},
        }


def test_http_failure_does_not_expose_response() -> None:
    """В журнал должна попасть причина отказа без содержимого ответа провайдера."""
    transport = httpx.MockTransport(lambda _: httpx.Response(503, text='private upstream error'))
    with httpx.Client(transport=transport) as client:
        model = ChatModel(client, 'https://example.invalid/chat/completions', 'fixture')
        with pytest.raises(InvestigationError, match=r'^Model HTTP status 503$'):
            model.decide(Context({}, {}, []))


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


def test_reasoning_and_token_accounting() -> None:
    """В журнал попадают только числовые поля расхода, даже если API вернул больше данных."""

    def respond(request: httpx.Request) -> httpx.Response:
        """Проверить настройки вызова и вернуть независимые данные модели и сервера."""
        body = json.loads(request.content)
        assert body['reasoning_effort'] == 'none'
        assert body['max_tokens'] == 1024

        return httpx.Response(
            200,
            json={
                'usage': {'prompt_tokens': 410, 'completion_tokens': 10, 'extra': 'private'},
                'choices': [{'message': {'content': '{"action":"list_metrics"}', 'reasoning_content': 'private'}}],
            },
        )

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        model = ChatModel(client, 'https://example.invalid', 'fixture', reasoning_effort='none', max_tokens=1024)
        reply = model.decide(Context({}, {}, []))

    assert reply.decision == {'action': 'list_metrics'}
    assert reply.usage == {'prompt_tokens': 410, 'completion_tokens': 10}


def test_truncated_reply() -> None:
    """Если провайдер потратил лимит на рассуждения, причина понятна даже при пустом JSON."""

    def respond(request: httpx.Request) -> httpx.Response:
        """Имитировать достижение лимита токенов без передачи нестандартных параметров."""
        assert 'reasoning_effort' not in json.loads(request.content)
        return httpx.Response(200, json={'choices': [{'finish_reason': 'length', 'message': {'content': ''}}]})

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        model = ChatModel(client, 'https://example.invalid', 'fixture')
        with pytest.raises(InvestigationError, match='output token limit'):
            model.decide(Context({}, {}, []))
