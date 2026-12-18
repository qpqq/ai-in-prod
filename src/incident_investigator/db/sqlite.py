"""Подключение к файловой базе SQLite."""

import sqlite3
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path

from sqlalchemy import URL, Engine, create_engine


@contextmanager
def open_database(path: Path) -> Generator[Engine]:
    """Включить WAL и закрыть пул до удаления файла или каталога базы."""
    # URL.create сохраняет спецсимволы пути, в том числе вопросительный знак.
    engine = create_engine(URL.create('sqlite', database=str(path)))
    try:
        with engine.connect() as connection:
            mode = connection.exec_driver_sql('PRAGMA journal_mode = WAL').scalar_one()
            if mode != 'wal':
                raise sqlite3.OperationalError(f'Expected WAL, got {mode}')

        yield engine
    finally:
        engine.dispose()
