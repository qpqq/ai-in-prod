"""Метки отправки HTTP-запроса и вмешательство в работу дочернего процесса."""

import json
import multiprocessing
import os
import signal
import time
from enum import StrEnum
from pathlib import Path

import httpx

from incident_investigator.bootstrap import open_jobs, open_worker
from incident_investigator.http.chat import ChatModel
from incident_investigator.schemas.events import EventType
from incident_investigator.schemas.execution import JobStatus, StepName
from incident_investigator.schemas.investigation import ModelMode
from incident_investigator.services.events import EventService
from incident_investigator.services.investigation.context import Context, ModelReply
from incident_investigator.services.retry import RetryPolicy

from ..stand import require


class Scenario(StrEnum):
    """Три вмешательства на одном и том же участке расследования."""

    BASELINE = 'baseline'
    BETWEEN = 'between_steps'
    DURING = 'during_model'
    CANCEL = 'cancel_running'


class Marker(StrEnum):
    """События стенда с едиными монотонными часами для обоих процессов."""

    READY = 'ready'
    CALL = 'call'
    SENT = 'sent'
    REPLY = 'reply'
    KILL = 'kill'
    CANCEL = 'cancel'
    CANCELLED = 'cancelled'
    DISCARDED = 'discarded'
    DRAFT = 'draft'
    TERMINAL = 'terminal'


class Probe:
    """Наблюдать HTTP-клиент модели без записи ключей, заголовков и сырого ответа."""

    mode = ModelMode.HTTP

    def __init__(self, path: Path, model: ChatModel, events: EventService, job_id: int, case: Scenario) -> None:
        """Подключить наблюдение только к запросам модели в изолированном процессе."""
        self.path = path
        self.model = model
        self.name = model.name
        self.events = events
        self.job_id = job_id
        self.case = case
        self.reads = 0
        model.client.event_hooks['request'].append(self._observe_request)

    def mark(self, kind: Marker, **fields: object) -> None:
        """Закрыть файл перед возможной остановкой процесса."""
        row = {'at_ns': time.monotonic_ns(), 'kind': kind, 'pid': os.getpid(), **fields}
        with self.path.open('a') as stream:
            print(json.dumps(row), file=stream)

    def _observe_request(self, request: httpx.Request) -> None:
        """Подписаться на события транспорта до начала передачи тела."""
        request.extensions['trace'] = self._trace

    def _trace(self, name: str, _info: object) -> None:
        """Отметить передачу тела транспорту до чтения ответа от сервера."""
        if not name.endswith('.send_request_body.complete'):
            return

        self.mark(Marker.SENT, reads=self.reads)
        if self.reads != 1:
            return

        # Отправка не доказывает, что провайдер принял запрос или закончил вычисление.
        if self.case == Scenario.DURING:
            self.crash()
        elif self.case == Scenario.CANCEL:
            self.mark(Marker.CANCEL)
            receipt = self.events.submit(self.job_id, 'stop', EventType.CANCEL)
            self.mark(Marker.CANCELLED)
            require(receipt.status == JobStatus.CANCELLED, 'Cancellation failed')

    def decide(self, context: Context) -> ModelReply:
        """Записать известный расход даже для ответа, отброшенного после отмены."""
        self.reads = len(context.reads)
        self.mark(Marker.CALL, reads=self.reads)
        reply = self.model.decide(context)
        self.mark(Marker.REPLY, reads=self.reads, usage=reply.usage)
        return reply

    def crash(self) -> None:
        """Завершить только тестовый воркер, оставив очередь без изменений."""
        require(multiprocessing.parent_process() is not None, 'Expected a child process')
        self.mark(Marker.KILL)
        signal.raise_signal(signal.SIGKILL)

    def observe(self, event: dict[str, object]) -> None:
        """Остановиться после коммита чтения или сразу согласовать готовый черновик."""
        if self.case == Scenario.BETWEEN and event.get('step') == StepName.READ:
            self.crash()

        if event.get('discarded'):
            self.mark(Marker.DISCARDED)

        if event['status'] == JobStatus.WAITING_EVENT:
            self.mark(Marker.DRAFT)
            approval = self.events.jobs.status(self.job_id).approval_id
            require(bool(approval), 'Missing approval')

            # Повторяем одно решение с тем же event_id. Никакой паузы на действия человека.
            receipt = self.events.submit(self.job_id, 'review', EventType.APPROVE, approval)
            duplicate = self.events.submit(self.job_id, 'review', EventType.APPROVE, approval)
            require(receipt == duplicate, 'Approval changed on redelivery')
        elif JobStatus(str(event['status'])).terminal:
            self.mark(Marker.TERMINAL)


def run_worker(directory: Path, snapshots: Path, url: str, job_id: int, case: Scenario) -> None:
    """Взять штатные настройки модели и изолировать данные и получателя в дочернем процессе."""
    os.environ['INCIDENT_SNAPSHOTS'] = str(snapshots)
    os.environ['INCIDENT_STATUS_URL'] = url
    with open_jobs(directory) as jobs, open_worker(jobs, ModelMode.HTTP, RetryPolicy()) as worker:
        model = worker.investigation.model
        if not isinstance(model, ChatModel):
            raise RuntimeError('Expected an HTTP model')

        probe = Probe(directory / 'trace.jsonl', model, EventService(jobs), job_id, case)
        worker.investigation.model = probe
        probe.mark(Marker.READY)
        worker.run(once=False, drain=True, emit=probe.observe)
