"""Описание общей схемы рабочих таблиц."""

from enum import StrEnum

from sqlalchemy import Enum
from sqlalchemy.orm import DeclarativeBase


class Base(DeclarativeBase):
    """Реестр рабочих таблиц расследований, отдельный от проверки хранилища."""


def enum_type(enum: type[StrEnum]) -> Enum:
    """Хранить значения из контракта JSON, а не Python-имена элементов перечисления."""
    return Enum(
        enum, native_enum=False, validate_strings=True, values_callable=lambda members: [m.value for m in members]
    )
