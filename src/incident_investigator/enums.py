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


class StepName(StrEnum):
    """Вид работы, по которому воркер выбирает обработчик."""

    PREPARE = 'prepare'
    INVESTIGATE = 'investigate'
