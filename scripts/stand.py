"""Общий HTTP-получатель и проверка условий эксперимента."""

from collections.abc import Generator
from contextlib import contextmanager
from dataclasses import dataclass
from http import HTTPStatus
from pathlib import Path
from threading import Thread

from incident_investigator.bootstrap import open_status_page
from incident_investigator.http.status_page import StatusPageHandler


def require(condition: bool, message: str) -> None:
    """Прервать опыт при нарушении гарантии даже при запуске Python с оптимизацией."""
    if not condition:
        raise RuntimeError(message)


@dataclass(frozen=True)
class Delivery:
    """Результат регистрации на стороне получателя до отправки HTTP-ответа."""

    key: str
    incident_id: int
    status: int
    dropped: bool


@contextmanager
def receiver(directory: Path, deliveries: list[Delivery], *, drop_first: bool = False) -> Generator[str]:
    """Запустить сервис статуса на свободном порту с отдельной базой на каждый опыт."""

    class Handler(StatusPageHandler):
        """Перехватываем только отправку ответа после коммита публикации."""

        def _send(self, status: HTTPStatus, body: dict[str, object]) -> None:
            """Один раз закрыть соединение до отправки заголовков и тела."""
            if self.command == 'POST':
                drop = drop_first and not deliveries and status == HTTPStatus.CREATED
                number = body['incident_id']
                if not isinstance(number, int):
                    raise ValueError('Missing incident ID')
                deliveries.append(Delivery(self.headers['Idempotency-Key'], number, status, drop))
                if drop:
                    self.close_connection = True
                    return
            super()._send(status, body)

        def log_message(self, format: str, *args: object) -> None:
            """Сведения о доставке уже записаны в структурированный журнал."""

    with open_status_page(directory, '127.0.0.1', 0) as server:
        server.RequestHandlerClass = Handler
        thread = Thread(target=server.serve_forever, kwargs={'poll_interval': 0.02})
        thread.start()
        try:
            yield f'http://127.0.0.1:{server.server_port}'
        finally:
            server.shutdown()
            thread.join()
