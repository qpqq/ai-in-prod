"""Ограничения повторных запусков и признак временной ошибки вызова."""

from dataclasses import dataclass

DEFAULT_LEASE_SECONDS = 120
DEFAULT_RETRY_DELAY = 1
DEFAULT_MAX_ATTEMPTS = 3
MAX_ATTEMPTS = 10


@dataclass(frozen=True)
class RetryPolicy:
    """Срок владения шагом и пауза перед первым повтором в секундах."""

    lease_seconds: float = DEFAULT_LEASE_SECONDS
    delay_seconds: float = DEFAULT_RETRY_DELAY

    def __post_init__(self) -> None:
        """Не допустить отрицательных сроков, NaN и неограниченного ожидания."""
        if not 0 < self.lease_seconds <= 3600 or not 0 < self.delay_seconds <= 3600:
            raise ValueError('Lease and retry delay must be positive and at most 3600 seconds')

    def delay(self, number: int) -> float:
        """Удваивать паузу после каждой следующей неудачной попытки."""
        return self.delay_seconds * 2 ** (number - 1)


class CallError(Exception):
    """Ошибки данных и контракта по умолчанию завершают шаг сразу."""

    def __init__(self, message: str, *, retryable: bool = False) -> None:
        """Передать решение о повторе отдельно от текста диагностики."""
        super().__init__(message)
        self.retryable = retryable
