"""Четыре независимых воркера и источник внешних одобрений."""

import time
from dataclasses import dataclass
from functools import partial
from multiprocessing.queues import Queue
from multiprocessing.synchronize import Event
from pathlib import Path
from queue import Empty

import httpx

from incident_investigator.bootstrap import open_jobs
from incident_investigator.http.client import StatusPageClient
from incident_investigator.schemas.events import EventOutcome, EventType
from incident_investigator.schemas.execution import JobStatus
from incident_investigator.schemas.scheduling import SchedulingPolicy
from incident_investigator.services.events import EventService
from incident_investigator.services.execution import ExecutionService
from incident_investigator.services.investigation.context import Context, ModelReply
from incident_investigator.services.investigation.service import InvestigationService
from incident_investigator.services.investigation.simulator import Simulator
from incident_investigator.services.investigation.sources import read_source
from incident_investigator.services.jobs import JobService
from incident_investigator.services.publication import PublicationService
from incident_investigator.worker import Worker

from ..stand import require
from .workload import DECISION_MS, POLL_MS, REVIEW_MS, Scenario


class DelayedSimulator(Simulator):
    """Добавить задержку только в вызов модели, за пределами транзакции."""

    def decide(self, context: Context) -> ModelReply:
        """Сценарий записан в идентификатор алерта при подаче."""
        scenario = Scenario(context.alert.alert_id.split('-')[0])
        time.sleep(DECISION_MS[scenario] / 1000)
        return super().decide(context)


@dataclass(frozen=True)
class Review:
    """Минимальные данные для ответа на запрос согласования."""

    job_id: int
    approval_id: str
    due: float


def approve(jobs: JobService, reviews: Queue[Review], stop: Event) -> None:
    """Доставить решения из отдельного потока, пока источник продолжает подачу."""
    service = EventService(jobs)
    while not stop.is_set():
        try:
            review = reviews.get(timeout=0.1)
        except Empty:
            continue

        time.sleep(max(0, review.due - time.monotonic()))
        receipt = service.submit(review.job_id, f'ok-{review.job_id}', EventType.APPROVE, review.approval_id)
        require(receipt.outcome in (EventOutcome.ACCEPTED, EventOutcome.EXPIRED), 'Unexpected approval outcome')


@dataclass(frozen=True)
class Stand:
    """Пути одной изолированной очереди и адрес её получателя."""

    directory: Path
    snapshots: Path
    url: str
    policy: SchedulingPolicy

    def serve(self, ready: Event, stop: Event, reviews: Queue[Review]) -> None:
        """Открыть соединения в дочернем процессе и выполнять штатный цикл по одному шагу."""
        with open_jobs(self.directory) as jobs, httpx.Client(base_url=self.url, trust_env=False) as client:
            # Общая шкала на одном хосте. Сроки и журнал не зависят от коррекции системного времени.
            jobs.clock = time.monotonic
            execution = ExecutionService(jobs.sessions, scheduling=self.policy, clock=jobs.clock)
            investigation = InvestigationService(execution, DelayedSimulator(), partial(read_source, self.snapshots))
            publication = PublicationService(execution, StatusPageClient(client).publish)
            worker = Worker(jobs, execution, investigation, publication)
            ready.set()

            while not stop.is_set():
                result = worker.run_once()
                if result is None:
                    time.sleep(POLL_MS / 1000)
                elif result['status'] == JobStatus.WAITING_EVENT:
                    # Ожидание инженера не задерживает следующий шаг этого воркера.
                    payload = result['result']
                    job = result['job_id']
                    if not isinstance(payload, dict) or not isinstance(job, int):
                        raise RuntimeError('Invalid draft')
                    reviews.put(Review(job, payload['approval_id'], time.monotonic() + REVIEW_MS / 1000))
