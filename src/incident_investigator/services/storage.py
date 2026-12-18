"""Проверка хранилища без изменений в рабочей базе."""

import sqlite3
from collections.abc import Callable
from contextlib import AbstractContextManager
from pathlib import Path
from tempfile import TemporaryDirectory

from sqlalchemy import Engine
from sqlalchemy.exc import SQLAlchemyError
from sqlalchemy.orm import Session

from incident_investigator.db.managers.probe import ProbeManager
from incident_investigator.db.sqlite import open_database

PROBE_VALUE = 42


class StorageCheckError(Exception):
    """Проверка каталога или временной базы завершилась ошибкой."""


def check_storage(
    directory: Path,
    *,
    database_factory: Callable[[Path], AbstractContextManager[Engine]] = open_database,
) -> str:
    """Проверить видимость записи между соединениями и вернуть версию SQLite.

    Фабрика получает путь внутри временного каталога. Перед удалением каталога
    её контекст должен закрыть все соединения с проверочной базой.
    """
    try:
        directory.mkdir(parents=True, exist_ok=True)
        # Держим первое соединение открытым и после commit. Иначе пул может
        # выдать его же читателю, и проверка двух соединений потеряет смысл.
        with (
            TemporaryDirectory(dir=directory) as tmp,
            database_factory(Path(tmp) / 'probe.sqlite3') as engine,
            engine.connect() as connection,
        ):
            with Session(connection) as writer, writer.begin():
                probe = ProbeManager(writer)
                probe.create_table()
                probe.add(PROBE_VALUE)

            with Session(engine) as reader:
                if ProbeManager(reader).read() != PROBE_VALUE:
                    raise StorageCheckError('Committed data is not visible to a second connection')
    except (OSError, sqlite3.Error, SQLAlchemyError) as exc:
        raise StorageCheckError(str(exc)) from exc

    return sqlite3.sqlite_version
