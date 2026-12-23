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
from incident_investigator.db.tables.incident import StatusPageBase
from incident_investigator.http.chat import DEFAULT_OUTPUT_TOKENS, MAX_OUTPUT_TOKENS, ChatModel
from incident_investigator.http.client import DEFAULT_STATUS_PAGE_URL, STATUS_PAGE_TIMEOUT_SECONDS, StatusPageClient
from incident_investigator.http.status_page import StatusPageServer
from incident_investigator.schemas.investigation import ModelMode
from incident_investigator.schemas.scheduling import SchedulingPolicy
from incident_investigator.services.execution import ExecutionService
from incident_investigator.services.investigation.service import InvestigationService
from incident_investigator.services.investigation.simulator import Simulator
from incident_investigator.services.investigation.sources import read_source
from incident_investigator.services.jobs import JobError, JobService
from incident_investigator.services.publication import PublicationService
from incident_investigator.services.retry import RetryPolicy
from incident_investigator.services.scheduling import DEFAULT_SCHEDULING
from incident_investigator.services.status_page import StatusPageService
from incident_investigator.worker import Worker


@contextmanager
def open_jobs(directory: Path) -> Generator[JobService]:
    """Открыть общую для процессов очередь и подготовить схему при первом запуске."""
    try:
        directory.mkdir(parents=True, exist_ok=True)
        with open_database(directory / 'investigations.sqlite3') as engine:
            sessions = sessionmaker(engine, info={'queue_dir': directory.resolve()})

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
def open_investigation(execution: ExecutionService, mode: ModelMode) -> Generator[InvestigationService]:
    """Настройки сети читаем только при явном выборе HTTP, включая запуски из Compose."""
    root = Path(os.getenv('INCIDENT_SNAPSHOTS', 'scenarios/snapshots'))
    if not root.is_dir():
        raise JobError(f'Missing snapshots in {root}. Run python -m incident_investigator.telemetry first')

    # Один и тот же снимок доступен обоим режимам. Модель не выбирает каталог.
    reader = partial(read_source, root)
    if mode == ModelMode.SIMULATED:
        yield InvestigationService(execution, Simulator(), reader)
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
        yield InvestigationService(execution, model, reader)


@contextmanager
def open_status_page(directory: Path, host: str, port: int) -> Generator[StatusPageServer]:
    """Подготовить только базу получателя и освободить порт при остановке."""
    try:
        directory.mkdir(parents=True, exist_ok=True)
        with open_database(directory / 'status_page.sqlite3') as engine:
            StatusPageBase.metadata.create_all(engine)
            service = StatusPageService(sessionmaker(engine))

            with StatusPageServer((host, port), service) as server:
                yield server
    except (OSError, OverflowError, SQLAlchemyError) as exc:
        raise JobError(f'Cannot run status service: {exc}') from exc


@contextmanager
def open_status_page_client() -> Generator[StatusPageClient]:
    """Переиспользовать HTTP-соединения в пределах одного запуска воркера."""
    url = os.getenv('INCIDENT_STATUS_URL', DEFAULT_STATUS_PAGE_URL)
    try:
        endpoint = httpx.URL(url)
    except httpx.InvalidURL:
        raise JobError('Invalid status service URL') from None

    if endpoint.scheme not in {'http', 'https'} or not endpoint.host or endpoint.userinfo:
        raise JobError('Expected an HTTP(S) status service URL without credentials')

    with httpx.Client(base_url=endpoint, timeout=STATUS_PAGE_TIMEOUT_SECONDS, trust_env=False) as client:
        yield StatusPageClient(client)


@contextmanager
def open_worker(
    jobs: JobService,
    mode: ModelMode,
    policy: RetryPolicy,
    *,
    scheduling: SchedulingPolicy = DEFAULT_SCHEDULING,
) -> Generator[Worker]:
    """Собрать один воркер и закрыть его HTTP-клиенты при выходе из цикла."""
    # Оба исполнителя и восстановление сверяют сроки по одним часам и правилам повтора.
    execution = ExecutionService(jobs.sessions, policy=policy, clock=jobs.clock, scheduling=scheduling)
    with open_investigation(execution, mode) as investigation, open_status_page_client() as client:
        publication = PublicationService(execution, client.publish)
        yield Worker(jobs, execution, investigation, publication)
