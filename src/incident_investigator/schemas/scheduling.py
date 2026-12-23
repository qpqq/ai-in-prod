"""Политики выдачи готовых шагов."""

from enum import StrEnum


class SchedulingPolicy(StrEnum):
    """Единица планирования — один шаг расследования."""

    FIFO = 'fifo'
    ROUND_ROBIN = 'round-robin'
