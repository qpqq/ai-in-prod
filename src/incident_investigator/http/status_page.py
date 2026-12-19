"""Тестовый HTTP-сервер для локальной сети Docker или loopback."""

import json
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from typing import cast

from sqlalchemy.exc import SQLAlchemyError

from incident_investigator.services.status_page import PublicationConflict, StatusPageService

MAX_NOTICE_BYTES = 8 * 1024
SOCKET_TIMEOUT_SECONDS = 10


class StatusPageServer(ThreadingHTTPServer):
    """Каждый запрос обслуживает отдельный поток со своей сессией сервиса статуса."""

    def __init__(self, address: tuple[str, int], service: StatusPageService) -> None:
        """Привязать сервис к экземпляру сервера, чтобы тесты могли использовать разные базы."""
        self.service = service
        super().__init__(address, StatusPageHandler)


class StatusPageHandler(BaseHTTPRequestHandler):
    """Преобразование HTTP-запросов в вызовы сервиса статуса."""

    timeout = SOCKET_TIMEOUT_SECONDS

    @property
    def service(self) -> StatusPageService:
        """Получить сервис своего экземпляра стенда."""
        return cast(StatusPageServer, self.server).service

    def _send(self, status: HTTPStatus, body: dict[str, object]) -> None:
        """Отправить один JSON-документ после завершения операции сервиса."""
        content = json.dumps(body, ensure_ascii=False).encode()
        self.send_response(status)
        self.send_header('Content-Type', 'application/json; charset=utf-8')
        self.send_header('Content-Length', str(len(content)))
        self.end_headers()
        self.wfile.write(content)

    def do_GET(self) -> None:
        """Отдельная проверка готовности не читает весь журнал публикаций."""
        if self.path == '/health':
            self._send(HTTPStatus.OK, {'ready': True})
        elif self.path == '/incidents':
            self._send(HTTPStatus.OK, self.service.incidents())
        else:
            self._send(HTTPStatus.NOT_FOUND, {'error': 'Unknown endpoint'})

    def do_POST(self) -> None:
        """Принять ограниченное по размеру тело и различить создание, повтор и конфликт."""
        if self.path != '/incidents':
            self._send(HTTPStatus.NOT_FOUND, {'error': 'Unknown endpoint'})
            return

        if self.headers.get_content_type() != 'application/json':
            self._send(HTTPStatus.UNSUPPORTED_MEDIA_TYPE, {'error': 'Expected JSON'})
            return

        try:
            # Стенд принимает JSON с известным размером. Ограничиваем чтение до разбора тела.
            length = int(self.headers.get('Content-Length', '0'))
            if not 0 < length <= MAX_NOTICE_BYTES:
                raise ValueError

            key = self.headers.get('Idempotency-Key', '').strip()
            notice = json.loads(self.rfile.read(length))
            number, created = self.service.register(key, notice)

        except ValueError, RecursionError:
            self._send(HTTPStatus.BAD_REQUEST, {'error': 'Invalid notice or idempotency key'})
            return
        except PublicationConflict:
            self._send(HTTPStatus.CONFLICT, {'error': 'Key belongs to another incident'})
            return
        except SQLAlchemyError:
            self._send(HTTPStatus.SERVICE_UNAVAILABLE, {'error': 'StatusPage storage unavailable'})
            return

        # К этому моменту запись уже закоммичена. Потеря ответа не удаляет публикацию.
        status = HTTPStatus.CREATED if created else HTTPStatus.OK
        self._send(status, {'incident_id': number})
