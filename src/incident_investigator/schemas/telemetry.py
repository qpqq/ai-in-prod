"""Значения полей в логах приложений и журнале выпусков стенда."""

from enum import StrEnum


class LogLevel(StrEnum):
    """Уровни журнала приложения для точного поиска."""

    DEBUG = 'DEBUG'
    INFO = 'INFO'
    WARNING = 'WARNING'
    ERROR = 'ERROR'
    CRITICAL = 'CRITICAL'


class DeploymentStatus(StrEnum):
    """Результат выпуска в журнале CI/CD."""

    SUCCESS = 'success'
    FAILED = 'failed'
