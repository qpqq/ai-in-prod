"""Клиент тестового сервиса статуса. Воркер не открывает базу получателя."""

from dataclasses import asdict

import httpx

from incident_investigator.schemas.notice import Notice
from incident_investigator.services.publication import StatusPageError

from . import DEFAULT_PORT, RETRYABLE_STATUSES

DEFAULT_STATUS_PAGE_URL = f'http://127.0.0.1:{DEFAULT_PORT}'
STATUS_PAGE_TIMEOUT_SECONDS = 5


class StatusPageClient:
    """HTTP-контракт регистрации и просмотра инцидентов."""

    def __init__(self, client: httpx.Client) -> None:
        """Использовать выделенный клиент без заголовков доступа к модели."""
        self.client = client

    def _response(self, request: httpx.Request) -> dict[str, object]:
        """Проверить ответ, не записывая в диагностику тело чужого сервиса."""
        try:
            response = self.client.send(request)
            response.raise_for_status()
            body = response.json()
        except httpx.HTTPStatusError as exc:
            code = exc.response.status_code
            raise StatusPageError(f'Status service HTTP status {code}', retryable=code in RETRYABLE_STATUSES) from None
        except httpx.NetworkError, httpx.TimeoutException, httpx.RemoteProtocolError:
            # Получатель мог уже зафиксировать инцидент. Воркер повторит исходный ключ.
            raise StatusPageError('Status service delivery unconfirmed', retryable=True) from None
        except httpx.HTTPError:
            raise StatusPageError('Status service request failed, delivery unconfirmed') from None
        except ValueError:
            raise StatusPageError('Invalid status service response') from None

        if not isinstance(body, dict):
            raise StatusPageError('Expected a status service response object')
        return body

    def publish(self, key: str, notice: Notice) -> int:
        """Подтвердить публикацию только по номеру, присвоенному получателем."""
        request = self.client.build_request('POST', '/incidents', headers={'Idempotency-Key': key}, json=asdict(notice))
        number = self._response(request).get('incident_id')

        if type(number) is not int or number < 1:
            raise StatusPageError('Missing incident ID')
        return number

    def incidents(self) -> dict[str, object]:
        """Прочитать журнал независимо от состояния локальной очереди."""
        return self._response(self.client.build_request('GET', '/incidents'))
