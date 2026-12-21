"""Управляемые сбои в отдельных процессах воркера и в HTTP-ответах получателя."""

import json
import os
import signal
import time
from enum import StrEnum
from pathlib import Path
from typing import Any

import httpx

from incident_investigator.bootstrap import open_jobs
from incident_investigator.http.client import STATUS_PAGE_TIMEOUT_SECONDS, StatusPageClient
from incident_investigator.schemas.alert import SearchWindow
from incident_investigator.schemas.events import EventType
from incident_investigator.schemas.execution import JobStatus, StepName
from incident_investigator.schemas.investigation import Action
from incident_investigator.services.events import EventService
from incident_investigator.services.execution import ExecutionService
from incident_investigator.services.investigation.context import Context, InvestigationError, ModelReply
from incident_investigator.services.investigation.service import InvestigationService
from incident_investigator.services.investigation.simulator import Simulator
from incident_investigator.services.investigation.sources import read_source
from incident_investigator.services.publication import PublicationService
from incident_investigator.services.retry import RetryPolicy
from incident_investigator.worker import Worker

# Короткие интервалы стенда кратны периоду опроса очереди.
POLICY = RetryPolicy(lease_seconds=1.5, delay_seconds=0.5)
MAX_ATTEMPTS = 3
TIMEOUT = 60


class Scenario(StrEnum):
    """Условия одного прогона на том же алерте и снимке."""

    BASELINE = 'baseline'
    BETWEEN = 'between_steps'
    DURING = 'during_model'
    LOST_ACK = 'lost_ack'
    TRANSIENT = 'transient'
    PERMANENT = 'permanent'


class Marker(StrEnum):
    """Точки измерения в журнале дочерних процессов."""

    READY = 'ready'
    MODEL = 'model'
    TOOL = 'tool'
    KILL = 'kill'
    TERMINAL = 'terminal'


class Probe(Simulator):
    """Считать входы в модель и инструмент независимо от сохранённых результатов шага."""

    def __init__(self, directory: Path, snapshots: Path, fault: Scenario) -> None:
        """Писать метки в общий для старого и нового процессов файл."""
        self.path = directory / 'trace.jsonl'
        self.snapshots = snapshots
        self.fault = fault

    def mark(self, kind: Marker, **fields: object) -> None:
        """Закрыть файл перед возможным SIGKILL, чтобы не потерять последний вызов."""
        entry = {'at_ns': time.monotonic_ns(), 'pid': os.getpid(), 'kind': kind, **fields}
        with self.path.open('a') as stream:
            print(json.dumps(entry), file=stream)

    def decide(self, context: Context) -> ModelReply:
        """Ввести отказ на решении после первого сохранённого чтения логов."""
        self.mark(Marker.MODEL, reads=len(context.reads))
        if len(context.reads) == 1:
            if self.fault == Scenario.TRANSIENT:
                raise InvestigationError('Simulated temporary failure', retryable=True)
            if self.fault == Scenario.PERMANENT:
                raise InvestigationError('Simulated permanent failure')

        reply = super().decide(context)
        if self.fault == Scenario.DURING and len(context.reads) == 1:
            # Вычисление состоялось, но вызывающая сторона не получила ответ.
            self.crash()

        return reply

    def read(self, window: SearchWindow, action: Action, args: dict[str, Any]) -> dict[str, Any]:
        """Выполнить обычное чтение сгенерированных файлов."""
        self.mark(Marker.TOOL, action=action)
        return read_source(self.snapshots, window, action, args)

    def crash(self) -> None:
        """Немедленно остановить только текущий тестовый процесс."""
        self.mark(Marker.KILL)
        signal.raise_signal(signal.SIGKILL)


def run_worker(directory: Path, snapshots: Path, url: str, fault: Scenario) -> None:
    """Собрать обычный цикл воркера с наблюдаемыми вызовами и тестовым согласованием."""
    probe = Probe(directory, snapshots, fault)
    with (
        open_jobs(directory) as jobs,
        httpx.Client(base_url=url, timeout=STATUS_PAGE_TIMEOUT_SECONDS, trust_env=False) as client,
    ):
        execution = ExecutionService(jobs.sessions, policy=POLICY, clock=jobs.clock)
        investigation = InvestigationService(execution, probe, probe.read)
        publication = PublicationService(execution, StatusPageClient(client).publish)
        worker = Worker(jobs, execution, investigation, publication)

        def observe(event: dict[str, object]) -> None:
            """Привязать остановку и ответ инженера к уже зафиксированному переходу."""
            if event.get('step') == StepName.READ and fault == Scenario.BETWEEN:
                probe.crash()

            if event['status'] == JobStatus.WAITING_EVENT:
                # Одинаковое автоматическое согласование исключает паузу оператора из сравнения.
                job_id = event['job_id']
                if not isinstance(job_id, int):
                    raise RuntimeError('Missing job ID')
                approval = jobs.status(job_id).approval_id
                if not approval:
                    raise RuntimeError('Missing approval')
                EventService(jobs).submit(job_id, 'review', EventType.APPROVE, approval)
            elif event['status'] in (JobStatus.SUCCEEDED, JobStatus.FAILED):
                probe.mark(Marker.TERMINAL)

        probe.mark(Marker.READY)
        worker.run(once=False, drain=True, emit=observe)
