"""Операции с контрольной записью во временной базе."""

from sqlalchemy.orm import Session

from incident_investigator.db.tables.probe import Probe


class ProbeManager:
    """Работает в сессии вызывающего сервиса и не завершает транзакцию."""

    def __init__(self, session: Session) -> None:
        """Сохранить сессию для операций с одной базой."""
        self.session = session

    def create_table(self) -> None:
        """Создать таблицу только в переданной временной базе."""
        Probe.metadata.create_all(self.session.connection())

    def add(self, value: int) -> None:
        """Добавить контрольное значение в текущую транзакцию."""
        self.session.add(Probe(id=1, value=value))

    def read(self) -> int | None:
        """Вернуть записанное значение или None, если строка пока не видна."""
        row = self.session.get(Probe, 1)
        return row.value if row is not None else None
