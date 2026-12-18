"""Подключение к файловой базе SQLite и границы коротких операций записи."""

import sqlite3
import time
from collections.abc import Generator
from contextlib import contextmanager
from pathlib import Path

from sqlalchemy import URL, Engine, create_engine, event
from sqlalchemy.exc import OperationalError
from sqlalchemy.orm import Session, sessionmaker
from sqlalchemy.pool import ConnectionPoolEntry

BUSY_TIMEOUT_SECONDS = 10
WAL_ATTEMPTS = 5
WAL_BACKOFF_SECONDS = 0.01


def _configure_connection(connection: sqlite3.Connection, _entry: ConnectionPoolEntry) -> None:
    """Включить проверку ссылок для каждого нового соединения пула."""
    connection.execute('PRAGMA foreign_keys = ON')


def _enable_wal(engine: Engine) -> None:
    """При одновременном открытии новой базы дать первому процессу включить WAL."""
    for attempt in range(WAL_ATTEMPTS):
        try:
            with engine.connect() as connection:
                mode = connection.exec_driver_sql('PRAGMA journal_mode = WAL').scalar_one()
                if mode != 'wal':
                    raise sqlite3.OperationalError(f'Expected WAL, got {mode}')
            return
        except OperationalError as exc:
            # При смене режима SQLite может сразу вернуть BUSY, минуя busy_timeout.
            # Повторяем только настройку, до начала любых операций с данными.
            if getattr(exc.orig, 'sqlite_errorcode', None) != sqlite3.SQLITE_BUSY or attempt + 1 == WAL_ATTEMPTS:
                raise
            time.sleep(WAL_BACKOFF_SECONDS * 2**attempt)


@contextmanager
def open_database(path: Path) -> Generator[Engine]:
    """Включить WAL и закрыть пул до удаления файла или каталога базы."""
    # Управляем началом транзакций явно. В частности, очередь требует
    # получить право на запись до выбора очередного шага.
    engine = create_engine(
        URL.create('sqlite', database=str(path)),
        connect_args={'autocommit': sqlite3.LEGACY_TRANSACTION_CONTROL, 'timeout': BUSY_TIMEOUT_SECONDS},
    )
    event.listen(engine, 'connect', _configure_connection)
    try:
        _enable_wal(engine)
        yield engine
    finally:
        engine.dispose()


@contextmanager
def transaction(sessions: sessionmaker[Session], *, write: bool = False) -> Generator[Session]:
    """Открыть согласованный снимок чтения или зарезервировать запись до первого SELECT."""
    with sessions.begin() as session:
        session.connection().exec_driver_sql('BEGIN IMMEDIATE' if write else 'BEGIN')
        yield session
