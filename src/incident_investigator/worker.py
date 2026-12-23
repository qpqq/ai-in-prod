"""Цикл отдельного процесса, который выполняет готовые шаги."""

import time
from collections.abc import Callable

from incident_investigator.schemas.execution import StepName
from incident_investigator.services.execution import ExecutionService
from incident_investigator.services.investigation.service import InvestigationService
from incident_investigator.services.jobs import JobService
from incident_investigator.services.publication import PublicationService

POLL_INTERVAL_SECONDS = 0.5


class Worker:
    """Выбирает очередную операцию и управляет временем жизни цикла."""

    def __init__(
        self,
        jobs: JobService,
        execution: ExecutionService,
        investigation: InvestigationService,
        publication: PublicationService,
    ) -> None:
        """Получить уже настроенные сервисы на время работы процесса."""
        self.jobs = jobs
        self.execution = execution
        self.investigation = investigation
        self.publication = publication

    def run_once(self) -> dict[str, object] | None:
        """Выполнить первую доступную операцию без ожидания и вывода в терминал."""
        # Просроченные попытки и согласования не должны ждать опустошения очереди.
        maintenance = self.execution.recover_next() or self.jobs.expire_waiter()
        if maintenance is not None:
            return maintenance

        # Все четыре вида шагов участвуют в одном выборе. До коммита только
        # готовим вызов, чтобы соседний воркер не получил тот же шаг.
        with self.execution.scheduler.next_step() as ready:
            if ready is None:
                return None
            if ready.step.name == StepName.PREPARE:
                return self.jobs.prepare(ready)
            if ready.step.name == StepName.PUBLISH:
                run = self.publication.claim(ready)
            else:
                run = self.investigation.claim(ready)

        return run()

    def run(self, *, once: bool, drain: bool, emit: Callable[[dict[str, object]], None]) -> None:
        """Обрабатывать очередь постоянно, до её опустошения или до первой операции."""
        while True:
            result = self.run_once()
            if result is not None:
                emit(result)
                if once:
                    return
                continue

            if once:
                emit({'status': 'IDLE'})
                return

            # Ждём отложенных повторов, но согласование не удерживает процесс в режиме --drain.
            if drain and not self.execution.has_pending_attempts():
                return

            time.sleep(POLL_INTERVAL_SECONDS)
