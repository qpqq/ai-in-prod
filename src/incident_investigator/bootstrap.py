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
from incident_investigator.investigation.models import ChatModel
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
    token = os.getenv('INCIDENT_MODEL_KEY')
    if not url or not name:
        raise JobError('HTTP mode requires INCIDENT_MODEL_URL and INCIDENT_MODEL_NAME')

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
        yield InvestigationService(jobs, ChatModel(client, url, name), reader)
