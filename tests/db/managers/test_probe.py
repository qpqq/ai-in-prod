"""Проверка границы транзакции между менеджером и вызывающим кодом."""

from pathlib import Path

from sqlalchemy.orm import Session

from incident_investigator.db.managers.probe import ProbeManager
from incident_investigator.db.sqlite import open_database


def test_manager_leaves_transaction_to_caller(tmp_path: Path) -> None:
    """Даже после отправки INSERT в SQLite вызывающий код может откатить запись."""
    with open_database(tmp_path / 'check.sqlite3') as engine, Session(engine) as session:
        manager = ProbeManager(session)
        with session.begin():
            manager.create_table()

        manager.add(7)
        session.flush()
        assert manager.read() == 7
        session.rollback()

        with Session(engine) as reader:
            assert ProbeManager(reader).read() is None
