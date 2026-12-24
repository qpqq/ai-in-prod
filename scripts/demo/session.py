"""Сценарии живого показа с отдельными базами, процессами и получателями."""

import json
import os
import subprocess
import sys
import time
from contextlib import ExitStack
from dataclasses import asdict
from enum import StrEnum
from pathlib import Path
from tempfile import TemporaryDirectory

import httpx

from incident_investigator.bootstrap import open_jobs
from incident_investigator.http.client import StatusPageClient
from incident_investigator.schemas.events import EventType
from incident_investigator.schemas.execution import JobStatus
from incident_investigator.schemas.investigation import ModelMode
from incident_investigator.services.events import EventService

from ..stand import Delivery, receiver


class Scene(StrEnum):
    """Два независимых расследования, чтобы сбой не зависел от ответа API."""

    PAYMENT = 'payment'
    UPLOAD = 'upload'


class Action(StrEnum):
    """Команды, доступные из интерфейса презентации."""

    START = 'start'
    APPROVE = 'approve'
    REJECT = 'reject'
    PAUSE = 'pause'
    KILL = 'kill'
    RESTART = 'restart'
    PREPARE = 'prepare'
    PUBLISH = 'publish'
    RETRY = 'retry'
    RESET = 'reset'


class DemoSession:
    """Одна заявка, одна приватная очередь и управляемый процесс."""

    def __init__(self, scene: Scene, snapshots: Path, key: Path | None) -> None:
        """Подготовить изолированное окружение с настоящим HTTP-получателем."""
        self.scene = scene
        self.mode = ModelMode.HTTP if scene == Scene.PAYMENT else ModelMode.SIMULATED
        self.child: subprocess.Popen[bytes] | None = None
        self.killed: int | None = None
        self.deliveries: list[Delivery] = []

        with ExitStack() as stack:
            self.path = Path(stack.enter_context(TemporaryDirectory()))
            self.jobs = stack.enter_context(open_jobs(self.path))
            self.url = stack.enter_context(receiver(self.path, self.deliveries, drop_first=scene == Scene.UPLOAD))
            client = stack.enter_context(httpx.Client(base_url=self.url, trust_env=False, timeout=2))
            self.status_page = StatusPageClient(client)
            alert = json.loads(Path(f'scenarios/{scene}.json').read_text())
            self.job_id = self.jobs.submit('demo', scene, alert)
            self.stack = stack.pop_all()

        self.snapshots = snapshots
        self.key = key

    def close(self) -> None:
        """Не оставлять дочерний процесс после перезапуска сцены."""
        if self.child and self.child.poll() is None:
            self.child.kill()
            self.child.wait()
        self.stack.close()

    def _launch(self, action: Action) -> None:
        """Запускать только заданный модуль, не принимая пути, PID или аргументы от браузера."""
        env = {k: v for k, v in os.environ.items() if not k.startswith('INCIDENT_')}
        env.update(
            INCIDENT_DATA_DIR=str(self.path),
            INCIDENT_SNAPSHOTS=str(self.snapshots),
            INCIDENT_STATUS_URL=self.url,
            DEMO_MODE=self.mode,
            DEMO_ACTION=action,
        )
        if self.mode == ModelMode.HTTP:
            if not self.key or not self.key.is_file():
                raise ValueError('DeepSeek is offline. Switch to Replay.')
            env['INCIDENT_MODEL_KEY_FILE'] = str(self.key)

        self.child = subprocess.Popen([sys.executable, '-m', 'scripts.demo.worker'], env=env)

    def review(self, action: Action, approval_id: str, reason: str | None = None) -> None:
        """Принять решение только для того черновика, который инженер видел в браузере."""
        if self.scene != Scene.PAYMENT or action not in (Action.APPROVE, Action.REJECT):
            raise ValueError('This scene has no payment draft.')
        if self.child is None or self.child.poll() is None:
            raise ValueError('Wait for the investigation to complete.')

        job = self.jobs.status(self.job_id)
        if job.status != JobStatus.WAITING_EVENT or job.approval_id != approval_id:
            raise ValueError('This draft is no longer waiting for review.')

        # Сервис событий проверяет дедлайн под блокировкой. Отказ не создаёт работы для воркера.
        receipt = EventService(self.jobs).submit(
            self.job_id, 'review', EventType(action.value), approval_id, reason=reason
        )
        if receipt.status == JobStatus.QUEUED:
            self._launch(action)

    def perform(self, action: Action) -> None:
        """Сверить точку вмешательства с состоянием очереди и дочернего процесса."""
        child = self.child
        if child is None:
            if (self.scene == Scene.PAYMENT and action == Action.START) or (
                self.scene == Scene.UPLOAD and action in (Action.PAUSE, Action.PREPARE)
            ):
                self._launch(action)
                return
            raise ValueError('Start this scene first.')

        if self.scene == Scene.PAYMENT:
            raise ValueError('Reset the investigation before starting again.')

        if child.poll() is None:
            if action != Action.KILL or not (self.path / 'checkpoint').is_file():
                raise ValueError('Wait for the worker to reach the checkpoint.')
            child.kill()
            child.wait()
            self.killed = child.pid
            (self.path / 'checkpoint').unlink()
            return

        job = self.jobs.status(self.job_id)
        if action == Action.RESTART and self.killed == child.pid and job.status == JobStatus.QUEUED:
            self._launch(action)
        elif action == Action.PUBLISH and job.status == JobStatus.WAITING_EVENT:
            events = EventService(self.jobs)
            # Повторно доставляем одно событие с тем же ID до запуска публикации.
            for _ in range(2):
                events.submit(self.job_id, 'review', EventType.APPROVE, job.approval_id)
            self._launch(action)
        elif action == Action.RETRY and len(self.deliveries) == 1 and job.status == JobStatus.QUEUED:
            self._launch(action)
        else:
            raise ValueError('This action is unavailable in the current state.')

    def view(self) -> dict[str, object]:
        """Сопоставить состояние заявки с независимым ответом получателя."""
        child = self.child
        code = child.poll() if child else None
        job = self.jobs.status(self.job_id)
        when = job.steps[-1].history[-1].retry_at if job.steps[-1].history else None
        return {
            'pid': child.pid if child else None,
            'active': bool(child and code is None),
            'checkpoint': (self.path / 'checkpoint').is_file(),
            'killed': self.killed,
            'error': bool(code and child and child.pid != self.killed)
            or job.status in (JobStatus.FAILED, JobStatus.TIMED_OUT),
            'job': asdict(job),
            'retryIn': max(0, when - time.time()) if when else 0,
            'posts': [asdict(d) for d in self.deliveries],
            'incidents': self.status_page.incidents()['incidents'] if self.deliveries else [],
        }
