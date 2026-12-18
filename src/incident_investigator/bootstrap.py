"""Сборка зависимостей команд и воркера в пределах одного процесса."""

import sqlite3
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path

from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import sessionmaker

from incident_investigator.db.sqlite import open_database, transaction
from incident_investigator.db.tables import Base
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
