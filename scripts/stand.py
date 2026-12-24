"""Общий HTTP-получатель и проверка условий эксперимента."""

import hashlib
import json
import platform
import sqlite3
from collections.abc import Generator, Iterable
from contextlib import contextmanager
from dataclasses import dataclass
from http import HTTPStatus
from importlib.metadata import version
from pathlib import Path
from threading import Thread

from incident_investigator.bootstrap import open_status_page
from incident_investigator.http.status_page import StatusPageHandler


def environment() -> dict[str, str]:
    """Зафиксировать версии из процесса, который действительно проводит опыт."""
    return {
        'os': platform.system(),
        'arch': platform.machine(),
        'python': platform.python_version(),
        'sqlite': sqlite3.sqlite_version,
        'sqlalchemy': version('sqlalchemy'),
        'httpx': version('httpx'),
    }


def inputs(snapshots: Path, alerts: Iterable[Path]) -> dict[str, str]:
    """Сверять алерты и снимки независимо от каталога запуска и времени создания файлов."""
    files = {}
    for alert in alerts:
        files[alert.name] = hashlib.sha256(alert.read_bytes()).hexdigest()
        root = snapshots / json.loads(alert.read_text())['dataset']
        require(root.is_dir(), 'Missing dataset')

        # Одного seed мало, если между сериями поменялись логи или формулы генератора.
        for path in sorted(root.rglob('*')):
            if path.is_file():
                files[path.relative_to(snapshots).as_posix()] = hashlib.sha256(path.read_bytes()).hexdigest()
    return files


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
