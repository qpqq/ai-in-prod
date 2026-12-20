"""Схема отдельной базы публичного сервиса."""

from sqlalchemy.orm import DeclarativeBase, Mapped, mapped_column

from incident_investigator.schemas.notice import Component, IncidentStatus

from . import enum_type


class StatusPageBase(DeclarativeBase):
    """Реестр получателя без таблиц внутренней очереди."""


class Incident(StatusPageBase):
    """Один инцидент на ключ доставки. Внутреннего отчёта в этой базе нет."""

    __tablename__ = 'incidents'

    id: Mapped[int] = mapped_column(primary_key=True)
    key: Mapped[str] = mapped_column(unique=True)
    created_at: Mapped[float]

    # Явная схема исключает сохранение произвольного объекта из HTTP-запроса.
    component: Mapped[Component] = mapped_column(enum_type(Component))
    status: Mapped[IncidentStatus] = mapped_column(enum_type(IncidentStatus))
    title: Mapped[str]
    message: Mapped[str]
