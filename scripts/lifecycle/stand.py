"""Проверка ожидания между двумя независимыми запусками процесса."""

import multiprocessing
import os
from concurrent.futures import ProcessPoolExecutor
from dataclasses import dataclass
from functools import partial
from pathlib import Path

import httpx

from incident_investigator.bootstrap import open_jobs
from incident_investigator.http.client import StatusPageClient
from incident_investigator.schemas.events import EventOutcome, EventType
from incident_investigator.schemas.execution import JobStatus
from incident_investigator.services.execution import ExecutionService
from incident_investigator.services.investigation.service import InvestigationService
from incident_investigator.services.investigation.simulator import Simulator
from incident_investigator.services.investigation.sources import read_source
from incident_investigator.services.jobs import JobService
from incident_investigator.services.publication import PublicationService
from incident_investigator.worker import Worker

from ..stand import require
from .trace import Trace


@dataclass(frozen=True)
class Stand:
    """Общие пути и адрес получателя, доступные после перезапуска."""

    directory: Path
    snapshots: Path
    url: str

    def worker(self, jobs: JobService, client: httpx.Client) -> Worker:
        """Всегда использовать симулятор и снимки опыта независимо от окружения CLI."""
        # В опытах с дедлайном часы меняются после создания воркера.
        execution = ExecutionService(jobs.sessions, clock=lambda: jobs.clock())
        reader = partial(read_source, self.snapshots)
        investigation = InvestigationService(execution, Simulator(), reader)
        publication = PublicationService(execution, StatusPageClient(client).publish)
        return Worker(jobs, execution, investigation, publication)

    def drain(self, job: int) -> WaitState:
        """Открыть собственные соединения в дочернем процессе и выполнить всю доступную работу."""
        with open_jobs(self.directory) as jobs, httpx.Client(base_url=self.url, trust_env=False) as client:
            worker = self.worker(jobs, client)
            worker.run(once=False, drain=True, emit=lambda _: None)
            state = jobs.status(job)
            return WaitState(os.getpid(), state.status, state.deadline, state.approval_id)


@dataclass(frozen=True)
class WaitState:
    """Что видит сам воркер в момент освобождения очереди."""

    pid: int
    status: JobStatus
    deadline: float
    approval_id: str | None


def restart(stand: Stand, trace: Trace, job: int) -> tuple[WaitState, WaitState]:
    """Закрыть один процесс и проверить корреляцию до и после запуска следующего."""
    context = multiprocessing.get_context('spawn')
    with ProcessPoolExecutor(1, mp_context=context) as first:
        before = first.submit(stand.drain, job).result()

    with ProcessPoolExecutor(1, mp_context=context) as second:
        after = second.submit(stand.drain, job).result()
        require(before.pid != after.pid, 'Worker did not restart')
        require(before.status == after.status == JobStatus.WAITING_EVENT, 'Lost wait state')
        require(before.deadline == after.deadline, 'Deadline changed after restart')
        require(bool(before.approval_id) and before.approval_id == after.approval_id, 'Lost approval ID')

        # Одного факта сохранения ID мало. Проверяем, какой ответ действительно продолжит работу.
        wrong = trace.send(job, 'wrong', EventType.APPROVE, 'unrelated')
        require(wrong.outcome == EventOutcome.WRONG_APPROVAL, 'Unrelated approval accepted')
        trace.send(job, 'review', EventType.APPROVE, before.approval_id)
        published = second.submit(stand.drain, job).result()
        require(published.pid == after.pid and published.status == JobStatus.SUCCEEDED, 'Restarted worker failed')

    return before, after
