"""Общие для очереди ограничения приёма и исполнения."""

from dataclasses import dataclass

# Тип INTEGER в SQLite занимает до восьми байт со знаком.
MAX_LIMIT = 2**63 - 1


@dataclass(frozen=True)
class Limits:
    """Максимум незавершённых заявок и одновременно занятых исполнителей."""

    max_jobs: int = 100
    max_running: int = 4
    per_tenant: int = 3

    def __post_init__(self) -> None:
        """Проверить настройки до изменения общей конфигурации."""
        if any(
            type(n) is not int or not 1 <= n <= MAX_LIMIT for n in (self.max_jobs, self.max_running, self.per_tenant)
        ):
            raise ValueError(f'All limits must be integers between 1 and {MAX_LIMIT}')
        if self.per_tenant > self.max_running:
            raise ValueError('Per-tenant limit cannot exceed the global execution limit')
