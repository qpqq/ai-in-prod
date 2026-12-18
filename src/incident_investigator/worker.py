"""Цикл отдельного процесса, который выполняет готовые шаги."""

import time
from collections.abc import Callable

from incident_investigator.services.jobs import JobService

POLL_INTERVAL_SECONDS = 0.5


def run_worker(
    jobs: JobService,
    *,
    once: bool,
    emit: Callable[[dict[str, object]], None],
) -> None:
    """Обрабатывать очередь до остановки или выполнить одну попытку выбора работы."""
    while True:
        result = jobs.prepare_next()
        if result is not None:
            emit(result)
        elif once:
            emit({'status': 'IDLE'})

        if once:
            return
        if result is None:
            # При пустой очереди процесс спит без открытой транзакции.
            time.sleep(POLL_INTERVAL_SECONDS)
