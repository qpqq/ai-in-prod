"""Схема временной базы для проверки записи и чтения."""

from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column


class ProbeBase(DeclarativeBase):
    """Отдельный реестр, чтобы проверочная таблица не попала в рабочую схему."""


class Probe(ProbeBase):
    """Контрольное значение, которое нужно прочитать из другого соединения."""

    __tablename__ = 'probe'

    id: Mapped[int] = mapped_column(primary_key=True)
    value: Mapped[int]
