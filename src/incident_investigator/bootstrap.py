"""Сборка зависимостей команд и воркера в пределах одного процесса."""

import os
import sqlite3
from collections.abc import Generator
from contextlib import contextmanager
from functools import partial
from pathlib import Path

import httpx
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import sessionmaker

from incident_investigator.db.sqlite import open_database, transaction
from incident_investigator.db.tables import Base
from incident_investigator.enums import ModelMode
from incident_investigator.investigation.models import DEFAULT_OUTPUT_TOKENS, MAX_OUTPUT_TOKENS, ChatModel
from incident_investigator.investigation.simulator import Simulator
from incident_investigator.investigation.sources import read_source
from incident_investigator.services.investigation import InvestigationService
from incident_investigator.services.jobs import JobError, JobService


@contextmanager
def open_jobs(directory: Path) -> Generator[JobService]:
    """Открыть общую для процессов очередь и подготовить схему при первом запуске."""
    try:
        directory.mkdir(parents=True, exist_ok=True)
        with open_database(directory / 'investigations.sqlite3') as engine:
            sessions = sessionmaker(engine)

            # Два процесса могут впервые запуститься на одном пустом томе.
            # Проверку наличия таблиц и их создание выполняем под общей блокировкой.
            with transaction(sessions, write=True) as session:
                Base.metadata.create_all(session.connection())

            yield JobService(sessions)
    except (OSError, sqlite3.Error, SQLAlchemyError) as exc:
        raise JobError(f'Cannot access the job database in {directory}: {exc}') from exc


def _model_token() -> str | None:
    """Прочитать секрет только при запуске HTTP-воркера, не включая его в диагностику."""
    token = os.getenv('INCIDENT_MODEL_KEY')
    path = os.getenv('INCIDENT_MODEL_KEY_FILE')

    # Не подставляем ключ из окружения вместо явно выбранного файла.
    if token and path:
        raise JobError('Set either INCIDENT_MODEL_KEY or INCIDENT_MODEL_KEY_FILE')

    if path:
        try:
            token = Path(path).read_text(encoding='utf-8').strip()
        except OSError, UnicodeError:
            raise JobError('Cannot read INCIDENT_MODEL_KEY_FILE') from None

    if not path and not token:
        return None

    if not token or not token.isascii() or not token.isprintable() or ' ' in token:
        raise JobError('Invalid model key')

    return token


@contextmanager
def open_investigation(jobs: JobService, mode: ModelMode) -> Generator[InvestigationService]:
    """Настройки сети читаем только при явном выборе HTTP, включая запуски из Compose."""
    root = Path(os.getenv('INCIDENT_SNAPSHOTS', 'scenarios/snapshots'))
    if not root.is_dir():
        raise JobError(f'Missing snapshots in {root}. Run python -m incident_investigator.telemetry first')

    # Один и тот же снимок доступен обоим режимам. Модель не выбирает каталог.
    reader = partial(read_source, root)
    if mode == ModelMode.SIMULATED:
        yield InvestigationService(jobs, Simulator(), reader)
        return

    url = os.getenv('INCIDENT_MODEL_URL', '')
    name = os.getenv('INCIDENT_MODEL_NAME', '')
    token = _model_token()
    effort = os.getenv('INCIDENT_MODEL_REASONING_EFFORT') or None

    if not url or not name:
        raise JobError('HTTP mode requires INCIDENT_MODEL_URL and INCIDENT_MODEL_NAME')

    # Верхний предел действует и при ручной настройке воркера.
    try:
        max_tokens = int(os.getenv('INCIDENT_MODEL_MAX_TOKENS', str(DEFAULT_OUTPUT_TOKENS)))
    except ValueError:
        raise JobError('INCIDENT_MODEL_MAX_TOKENS must be an integer') from None

    if not 1 <= max_tokens <= MAX_OUTPUT_TOKENS:
        raise JobError(f'INCIDENT_MODEL_MAX_TOKENS must be between 1 and {MAX_OUTPUT_TOKENS}')

    try:
        endpoint = httpx.URL(url)
    except httpx.InvalidURL:
        raise JobError('Invalid model URL') from None

    if not endpoint.host or endpoint.scheme not in {'http', 'https'} or endpoint.userinfo:
        raise JobError('Expected an HTTP(S) model URL without embedded credentials')

    # Для локального сервера допускаем HTTP. За пределами машины ключ передаём только по TLS.
    if token and endpoint.scheme != 'https' and endpoint.host not in {'localhost', '127.0.0.1', '::1'}:
        raise JobError('A remote model with an API key requires HTTPS')

    headers = {'Authorization': f'Bearer {token}'} if token else {}
    with httpx.Client(headers=headers, trust_env=False) as client:
        model = ChatModel(client, url, name, reasoning_effort=effort, max_tokens=max_tokens)
        yield InvestigationService(jobs, model, reader)
