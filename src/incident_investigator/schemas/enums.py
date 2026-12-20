"""Имена шагов и состояния, общие для сервисов, хранилища и внешних интерфейсов."""

from enum import StrEnum


class JobStatus(StrEnum):
    """Состояние всего расследования, включая ожидание решения инженера."""

    QUEUED = 'QUEUED'
    RUNNING = 'RUNNING'
    WAITING_EVENT = 'WAITING_EVENT'
    SUCCEEDED = 'SUCCEEDED'
    REJECTED = 'REJECTED'
    FAILED = 'FAILED'
    CANCELLED = 'CANCELLED'
    TIMED_OUT = 'TIMED_OUT'


class StepStatus(StrEnum):
    """Результат отдельного шага не определяет итог всей задачи."""

    QUEUED = 'QUEUED'
    RUNNING = 'RUNNING'
    SUCCEEDED = 'SUCCEEDED'
    FAILED = 'FAILED'
    CANCELLED = 'CANCELLED'
    TIMED_OUT = 'TIMED_OUT'


class AttemptStatus(StrEnum):
    """Исход одного запуска. EXPIRED оставляет исход внешнего вызова неизвестным."""

    RUNNING = 'RUNNING'
    SUCCEEDED = 'SUCCEEDED'
    FAILED = 'FAILED'
    EXPIRED = 'EXPIRED'
    TIMED_OUT = 'TIMED_OUT'


class StepName(StrEnum):
    """Вид работы, по которому воркер выбирает обработчик."""

    PREPARE = 'prepare'
    INVESTIGATE = 'investigate'
    READ = 'read'
    PUBLISH = 'publish'


class Action(StrEnum):
    """Доступные решения. Публикацией управляет отдельный процесс согласования."""

    LOGS = 'search_logs'
    LIST_METRICS = 'list_metrics'
    METRICS = 'query_metrics'
    DEPLOYMENTS = 'list_deployments'
    CONFIG = 'diff_config'
    DRAFT = 'draft'


class ModelMode(StrEnum):
    """Явный выбор реализации при запуске воркера."""

    SIMULATED = 'simulated'
    HTTP = 'http'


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


class EventType(StrEnum):
    """Решения инженера, доступные через внешний интерфейс."""

    APPROVE = 'approve'
    REJECT = 'reject'


class EventOutcome(StrEnum):
    """Результат приёма события сохраняется независимо от дальнейшей судьбы задачи."""

    ACCEPTED = 'accepted'
    WRONG_STATE = 'wrong_state'
    WRONG_APPROVAL = 'wrong_approval'
    EXPIRED = 'expired'


class Component(StrEnum):
    """Публичные названия функций платформы, независимые от имён внутренних сервисов."""

    PAYMENTS = 'payments'
    FILE_UPLOADS = 'file_uploads'


class IncidentStatus(StrEnum):
    """Пока стенд принимает только первое уведомление о расследовании."""

    INVESTIGATING = 'investigating'
