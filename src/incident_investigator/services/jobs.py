"""Приём алертов, чтение состояния и подготовка входных данных расследования."""

import time
from collections.abc import Callable
from dataclasses import asdict

from sqlalchemy.orm import Session, sessionmaker

from incident_investigator.db.managers.event import EventManager
from incident_investigator.db.managers.job import JobManager
from incident_investigator.db.managers.step import StepManager
from incident_investigator.db.sqlite import transaction
from incident_investigator.db.tables.job import Job
from incident_investigator.db.tables.step import Step
from incident_investigator.schemas.alert import Alert, SearchWindow
from incident_investigator.schemas.enums import JobStatus, StepName, StepStatus
from incident_investigator.schemas.investigation import Draft
from incident_investigator.schemas.jobs import JobDetails, StepDetails
from incident_investigator.schemas.notice import Notice

from .notices import COMPONENTS
from .receipts import event_receipt

DEFAULT_TIMEOUT_SECONDS = 15 * 60
MAX_TIMEOUT_SECONDS = 2**31 - 1
DEFAULT_PRIORITY = 0
DEFAULT_MAX_ATTEMPTS = 3


class JobError(Exception):
    """Заявку нельзя принять или найти по указанным параметрам."""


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

        try:
            alert = Alert.parse(data)
        except ValueError as exc:
            raise JobError(str(exc)) from exc

        snapshot = asdict(alert)

        with transaction(self.sessions, write=True) as session:
            jobs = JobManager(session)
            previous = jobs.by_key(tenant_id, request_key)
            if previous is not None:
                if previous.alert != snapshot or previous.timeout_seconds != timeout:
                    raise JobError('Request key already used with different parameters')
                return previous.id

            if alert.service not in COMPONENTS:
                raise JobError('No public component configured for this service')

            now = self.clock()
            job = Job(
                tenant_id=tenant_id,
                request_key=request_key,
                alert=snapshot,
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

    def status(self, job_id: int) -> JobDetails:
        """Прочитать заявку и шаги из одного снимка базы."""
        with transaction(self.sessions) as session:
            job = JobManager(session).get(job_id)
            if job is None:
                raise JobError(f'Job {job_id} not found')

            steps = StepManager(session).for_job(job_id)
            events = EventManager(session).for_job(job_id)
            report = next((event.report for event in events if event.report is not None), None)
            incident_id = (steps[-1].result or {}).get('incident_id')

            # Черновик останется доступен и после добавления шага публикации.
            review = next((step.result for step in reversed(steps) if step.result and 'draft' in step.result), {})
            draft = review.get('draft')
            notice = review.get('notice')
            approval_id = review.get('approval_id')

            return JobDetails(
                job_id=job.id,
                tenant_id=job.tenant_id,
                alert=Alert(**job.alert),
                status=job.status,
                created_at=job.created_at,
                deadline=job.deadline,
                priority=job.priority,
                max_attempts=job.max_attempts,
                steps=[self._step_details(step) for step in steps],
                events=[event_receipt(event) for event in events],
                draft=Draft(**draft) if isinstance(draft, dict) else None,
                notice=Notice.from_record(notice) if isinstance(notice, dict) else None,
                approval_id=approval_id if isinstance(approval_id, str) else None,
                final_report=report,
                incident_id=incident_id if type(incident_id) is int else None,
            )

    @staticmethod
    def _step_details(step: Step) -> StepDetails:
        """Снять значения шага до выхода из транзакции чтения."""
        return StepDetails(
            step_id=step.id,
            name=step.name,
            status=step.status,
            attempts=step.attempts,
            queued_at=step.queued_at,
            finished_at=step.finished_at,
            result=step.result,
        )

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
                window = SearchWindow.before(Alert(**job.alert))
                step.result = dict(window.to_record())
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
