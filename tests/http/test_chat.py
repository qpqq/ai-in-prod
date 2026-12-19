"""Контракт HTTP-клиента и проверки решения без сетевых обращений."""

import json
from dataclasses import asdict, replace

import httpx
import pytest

from incident_investigator.http.chat import ChatModel
from incident_investigator.schemas.enums import Action
from incident_investigator.schemas.investigation import Observation, ToolQuery
from incident_investigator.services.investigation.context import (
    Context,
    InvestigationError,
)


def test_http_request_uses_only_read_evidence(context: Context, log_read: Observation) -> None:
    """Транспорт в памяти принимает запрос и возвращает следующий шаг без запуска модели."""
    context = replace(context, reads=[log_read])

    def respond(request: httpx.Request) -> httpx.Response:
        """Проверить видимость данных и ограничение генерации на границе клиента."""
        body = json.loads(request.content)
        assert body['model'] == 'fixture'
        assert body['max_tokens'] > 0

        prompt = json.loads(body['messages'][-1]['content'])
        assert prompt['observations'] == [asdict(log_read)]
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
        assert context.validate_decision(model.decide(context).decision) == ToolQuery(
            Action.METRICS, {'names': ['db_pool_size']}
        )


def test_http_failure_does_not_expose_response(context: Context) -> None:
    """В журнал должна попасть причина отказа без содержимого ответа провайдера."""
    transport = httpx.MockTransport(lambda _: httpx.Response(503, text='private upstream error'))
    with httpx.Client(transport=transport) as client:
        model = ChatModel(client, 'https://example.invalid/chat/completions', 'fixture')
        with pytest.raises(InvestigationError, match=r'^Model HTTP status 503$'):
            model.decide(context)


def test_reasoning_and_token_accounting(context: Context) -> None:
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
        reply = model.decide(context)

    assert reply.decision == {'action': 'list_metrics'}
    assert reply.usage == {'prompt_tokens': 410, 'completion_tokens': 10}


def test_truncated_reply(context: Context) -> None:
    """Если провайдер потратил лимит на рассуждения, причина понятна даже при пустом JSON."""

    def respond(request: httpx.Request) -> httpx.Response:
        """Имитировать достижение лимита токенов без передачи нестандартных параметров."""
        assert 'reasoning_effort' not in json.loads(request.content)
        return httpx.Response(200, json={'choices': [{'finish_reason': 'length', 'message': {'content': ''}}]})

    with httpx.Client(transport=httpx.MockTransport(respond)) as client:
        model = ChatModel(client, 'https://example.invalid', 'fixture')
        with pytest.raises(InvestigationError, match='output token limit'):
            model.decide(context)
