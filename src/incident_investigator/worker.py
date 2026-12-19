"""Цикл отдельного процесса, который выполняет готовые шаги."""

import time
from collections.abc import Callable

from incident_investigator.services.investigation.service import InvestigationService
from incident_investigator.services.jobs import JobService
from incident_investigator.services.publication import PublicationService

POLL_INTERVAL_SECONDS = 0.5


def run_worker(
    jobs: JobService,
    investigation: InvestigationService,
    publication: PublicationService,
    *,
    once: bool,
    drain: bool,
    emit: Callable[[dict[str, object]], None],
) -> None:
    """Обрабатывать очередь постоянно, до её опустошения или ровно один шаг."""
    while True:
        # Один проход цикла соответствует одному сохранённому шагу, даже если задача длинная.
        result = jobs.expire_waiter() or publication.run_next() or jobs.prepare_next() or investigation.run_next()
        if result is not None:
            emit(result)
            if once:
                return
            continue

        # Задачи на согласовании не удерживают процесс в режиме --drain.
        if drain:
            return

        if once:
            emit({'status': 'IDLE'})
            return

        # При пустой очереди процесс спит без открытой транзакции.
        time.sleep(POLL_INTERVAL_SECONDS)
