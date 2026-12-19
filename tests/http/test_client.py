"""Проверки подтверждения со стороны внешнего сервиса статуса."""

import json

import httpx
import pytest

from incident_investigator.http.client import StatusPageClient
from incident_investigator.services.notices import prepare_notice
from incident_investigator.services.publication import StatusPageError


@pytest.mark.parametrize('number', [None, True, 0, -1, '42'])
def test_invalid_receipt(number: object) -> None:
    """Ответ 200 без корректного номера не подтверждает публикацию."""

    def respond(request: httpx.Request) -> httpx.Response:
        """Подменить только транспорт, сохранив разбор ответа в клиенте."""
        assert request.url.path == '/incidents'
        assert request.headers['Idempotency-Key'] == 'key'
        assert set(json.loads(request.content)) == {'component', 'status', 'title', 'message'}
        return httpx.Response(200, json={'incident_id': number})

    with (
        httpx.Client(base_url='http://status-page', transport=httpx.MockTransport(respond)) as client,
        pytest.raises(StatusPageError, match='incident ID'),
    ):
        StatusPageClient(client).publish('key', prepare_notice('payment-service', None))
