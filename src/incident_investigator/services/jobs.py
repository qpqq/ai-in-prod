"""Приём алертов, чтение состояния и подготовка входных данных расследования."""

import time
from collections.abc import Callable, Mapping
from datetime import UTC, datetime, timedelta

from sqlalchemy.orm import Session, sessionmaker

from incident_investigator.db.managers.event import EventManager
from incident_investigator.db.managers.job import JobManager
from incident_investigator.db.managers.step import StepManager
from incident_investigator.db.sqlite import transaction
from incident_investigator.db.tables.event import Event
from incident_investigator.db.tables.job import Job
from incident_investigator.db.tables.step import Step
from incident_investigator.schemas.enums import JobStatus, StepName, StepStatus
from incident_investigator.services.investigation import LOOKBACK_MINUTES
from incident_investigator.services.notices import COMPONENTS

MAX_ALERT_BYTES = 4096
DEFAULT_TIMEOUT_SECONDS = 15 * 60
MAX_TIMEOUT_SECONDS = 2**31 - 1
DEFAULT_PRIORITY = 0
DEFAULT_MAX_ATTEMPTS = 3
LOOKBACK = timedelta(minutes=LOOKBACK_MINUTES)
ALERT_FIELDS = ('alert_id', 'service', 'severity', 'started_at', 'symptom', 'dataset')


class JobError(Exception):
    """Заявку нельзя принять или найти по указанным параметрам."""


def _validate_alert(data: object) -> dict[str, str]:
    """Сохранить только известные поля и привести время наблюдения к UTC."""
    if not isinstance(data, dict) or set(data) != set(ALERT_FIELDS):
        raise JobError(f'Expected a JSON object with fields: {", ".join(ALERT_FIELDS)}')

    alert: dict[str, str] = {}
    for field in ALERT_FIELDS:
        value = data[field]
        if not isinstance(value, str) or not value.strip():
            raise JobError(f'Expected a non-empty string for {field}')
        alert[field] = value.strip()

    if sum(len(value.encode()) for value in alert.values()) > MAX_ALERT_BYTES:
        raise JobError('Alert exceeds the input limit')

    try:
        started = datetime.fromisoformat(alert['started_at'])
        if started.tzinfo is None:
            raise ValueError
        started = started.astimezone(UTC)
        if started < datetime.min.replace(tzinfo=UTC) + LOOKBACK:
            raise ValueError
        alert['started_at'] = started.isoformat()
    except (ValueError, OverflowError) as exc:
        raise JobError('Expected started_at in ISO 8601 format with a UTC offset') from exc
    return alert


def _search_window(alert: Mapping[str, str]) -> dict[str, str]:
    """Выбрать данные перед сигналом, включая изменения перед сбоем."""
    end = datetime.fromisoformat(alert['started_at'])
    return {
        'service': alert['service'],
        'dataset': alert['dataset'],
        'from': (end - LOOKBACK).isoformat(),
        'to': end.isoformat(),
    }


def event_result(event: Event) -> dict[str, object]:
    """Отдать сохранённый результат решения без копии отчёта в каждой записи журнала."""
    return {
        'event_id': event.id,
        'job_id': event.job_id,
        'type': event.type,
        'payload': event.payload,
        'received_at': event.received_at,
        'outcome': event.outcome,
        'status': event.status,
    }


class JobService:
    """Каждая операция использует собственную сессию и возвращает данные вне ORM."""

    def __init__(self, sessions: sessionmaker[Session], *, clock: Callable[[], float] = time.time) -> None:
        """Получить фабрику сессий и источник времени в секундах Unix."""
        self.sessions = sessions
        self.clock = clock

    def submit(
        self,
        tenant_id: str,
        request_key: str,
        data: object,
        *,
        timeout: int = DEFAULT_TIMEOUT_SECONDS,
    ) -> int:
        """Принять заявку ровно один раз для пары из команды и ключа."""
        tenant_id, request_key = tenant_id.strip(), request_key.strip()
        if not tenant_id or not request_key:
            raise JobError('Tenant and request key must not be empty')
        if not 0 < timeout <= MAX_TIMEOUT_SECONDS:
            raise JobError(f'Timeout must be between 1 and {MAX_TIMEOUT_SECONDS} seconds')
        alert = _validate_alert(data)

        with transaction(self.sessions, write=True) as session:
            jobs = JobManager(session)
            previous = jobs.by_key(tenant_id, request_key)
            if previous is not None:
                if previous.alert != alert or previous.timeout_seconds != timeout:
                    raise JobError('Request key already used with different parameters')
                return previous.id

            if alert['service'] not in COMPONENTS:
                raise JobError('No public component configured for this service')

            now = self.clock()
            job = Job(
                tenant_id=tenant_id,
                request_key=request_key,
                alert=alert,
                created_at=now,
                deadline=now + timeout,
                timeout_seconds=timeout,
                priority=DEFAULT_PRIORITY,
                max_attempts=DEFAULT_MAX_ATTEMPTS,
                status=JobStatus.QUEUED,
            )
            job_id = jobs.add(job)
            StepManager(session).add(
                Step(job_id=job_id, name=StepName.PREPARE, status=StepStatus.QUEUED, queued_at=now)
            )
            return job_id

    def status(self, job_id: int) -> dict[str, object]:
        """Прочитать заявку и шаги из одного снимка базы."""
        with transaction(self.sessions) as session:
            job = JobManager(session).get(job_id)
            if job is None:
                raise JobError(f'Job {job_id} not found')

            steps = StepManager(session).for_job(job_id)

            events = EventManager(session).for_job(job_id)
            report = next((event.report for event in events if event.report is not None), None)
            last_result = steps[-1].result or {}

            # Черновик останется доступен и после добавления шага публикации.
            draft_result = next((step.result for step in reversed(steps) if step.result and 'draft' in step.result), {})

            return {
                'events': [event_result(event) for event in events],
                'final_report': report,
                'incident_id': last_result.get('incident_id'),
                'draft': draft_result.get('draft'),
                'notice': draft_result.get('notice'),
                'approval_id': draft_result.get('approval_id'),
                'job_id': job.id,
                'tenant_id': job.tenant_id,
                'alert': job.alert,
                'status': job.status,
                'created_at': job.created_at,
                'deadline': job.deadline,
                'priority': job.priority,
                'max_attempts': job.max_attempts,
                'steps': [
                    {
                        'step_id': step.id,
                        'name': step.name,
                        'status': step.status,
                        'attempts': step.attempts,
                        'queued_at': step.queued_at,
                        'finished_at': step.finished_at,
                        'result': step.result,
                    }
                    for step in steps
                ],
            }

    def expire_waiter(self) -> dict[str, object] | None:
        """Закрыть просроченное ожидание даже без нового события от инженера."""
        with transaction(self.sessions, write=True) as session:
            now = self.clock()
            job = JobManager(session).expired_waiter(now)
            if job is None:
                return None

            # Черновик уже завершён. Корректируем только состояние самой заявки.
            job.status = JobStatus.TIMED_OUT
            return {'job_id': job.id, 'status': job.status, 'deadline': job.deadline}

    def prepare_next(self) -> dict[str, object] | None:
        """Подготовить одну заявку. При падении до коммита она останется в очереди."""
        # Шаг только преобразует локальные данные. Внешние вызовы относятся
        # к следующему шагу и не должны удерживать блокировку на запись.
        with transaction(self.sessions, write=True) as session:
            steps = StepManager(session)
            pair = steps.first_queued(StepName.PREPARE)
            if pair is None:
                return None

            job, step = pair
            now = self.clock()
            step.finished_at = now

            if now >= job.deadline:
                job.status = JobStatus.TIMED_OUT
                step.status = StepStatus.TIMED_OUT
            else:
                step.attempts += 1
                step.result = dict(_search_window(job.alert))
                step.status = StepStatus.SUCCEEDED
                steps.add(Step(job_id=job.id, name=StepName.INVESTIGATE, status=StepStatus.QUEUED, queued_at=now))

            return {
                'job_id': job.id,
                'step_id': step.id,
                'step': step.name,
                'step_status': step.status,
                'status': job.status,
                'attempts': step.attempts,
                'result': step.result,
            }
