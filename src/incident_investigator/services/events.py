"""Согласование черновика и отмена незавершённой заявки."""

from uuid import uuid4

from sqlalchemy.orm import Session

from incident_investigator.db.managers.event import EventManager
from incident_investigator.db.managers.job import JobManager
from incident_investigator.db.managers.step import StepManager
from incident_investigator.db.sqlite import transaction
from incident_investigator.db.tables.event import Event
from incident_investigator.db.tables.job import Job
from incident_investigator.db.tables.step import Step
from incident_investigator.schemas.events import EventOutcome, EventReceipt, EventType
from incident_investigator.schemas.execution import JobStatus, StepName, StepStatus

from .execution import ExecutionService
from .jobs import JobError, JobService
from .receipts import event_receipt


class EventService:
    """Одно внешнее событие применяется к заявке не более одного раза."""

    def __init__(self, jobs: JobService) -> None:
        """Использовать общую очередь и часы расследования."""
        self.jobs = jobs

    def submit(
        self,
        job_id: int,
        event_id: str,
        kind: EventType,
        approval_id: str | None = None,
        *,
        reason: str | None = None,
    ) -> EventReceipt:
        """Принять решение либо вернуть сохранённый результат его первой доставки."""
        event_id = event_id.strip()
        if not event_id:
            raise JobError('Event ID must not be empty')
        payload = self._payload(kind, approval_id, reason)

        with transaction(self.jobs.sessions, write=True) as session:
            events = EventManager(session)
            previous = events.get(event_id)

            # Проверка предшествует чтению состояния. Раннее решение не должно ожить при повторе.
            if previous is not None:
                if previous.job_id != job_id or previous.type != kind or previous.payload != payload:
                    raise JobError('Event ID already used with different parameters')
                return event_receipt(previous)

            job = JobManager(session).get(job_id)
            if job is None:
                raise JobError(f'Job {job_id} not found')

            event = Event(id=event_id, job_id=job_id, type=kind, payload=payload, received_at=self.jobs.clock())
            event.outcome = self._apply(session, job, event)
            event.status = job.status
            events.add(event)

            return event_receipt(event)

    @staticmethod
    def _payload(kind: EventType, approval_id: str | None, reason: str | None) -> dict[str, str]:
        """Нормализовать данные до сверки повторной доставки с исходным событием."""
        if kind == EventType.CANCEL:
            if approval_id is not None:
                raise JobError('Cancellation applies to the whole job')
            if reason is None:
                return {}
            if not reason.strip():
                raise JobError('Cancellation reason must not be empty')
            return {'reason': reason.strip()}

        if not approval_id or not approval_id.strip():
            raise JobError('Approval ID must not be empty')

        payload = {'approval_id': approval_id.strip()}
        if kind == EventType.REJECT:
            if not reason or not reason.strip():
                raise JobError('Rejection requires a reason')
            payload['reason'] = reason.strip()
        elif kind != EventType.APPROVE or reason is not None:
            raise JobError('Invalid approval decision')

        return payload

    @classmethod
    def _apply(cls, session: Session, job: Job, event: Event) -> EventOutcome:
        """Проверить конечное состояние и дедлайн под той же блокировкой, что и у воркера."""
        if job.status.terminal:
            return EventOutcome.EXPIRED if job.status == JobStatus.TIMED_OUT else EventOutcome.WRONG_STATE

        # На границе дедлайна даже корректная отмена уже опоздала.
        if event.received_at >= job.deadline:
            ExecutionService.interrupt(session, job, event.received_at, JobStatus.TIMED_OUT)
            return EventOutcome.EXPIRED

        if event.type == EventType.CANCEL:
            ExecutionService.interrupt(session, job, event.received_at, JobStatus.CANCELLED)
            return EventOutcome.ACCEPTED

        if job.status != JobStatus.WAITING_EVENT:
            return EventOutcome.WRONG_STATE

        return cls._review(StepManager(session), job, event)

    @staticmethod
    def _review(steps: StepManager, job: Job, event: Event) -> EventOutcome:
        """Применить решение инженера только к ожидающему согласования черновику."""
        last = steps.latest(job.id)
        if last is None or not last.result or 'draft' not in last.result:
            raise JobError('Waiting job has no draft')

        if last.result['approval_id'] != event.payload['approval_id']:
            return EventOutcome.WRONG_APPROVAL

        if event.type == EventType.REJECT:
            job.status = JobStatus.REJECTED
            return EventOutcome.ACCEPTED

        # Нельзя одобрить публичный текст задним числом для старых черновиков без него.
        if 'notice' not in last.result:
            raise JobError('This draft predates public notices. Submit a new investigation')

        # Ключ доставки создаётся один раз. Внешний сервис не получает даже номер согласования.
        event.report = {
            'job_id': job.id,
            'tenant_id': job.tenant_id,
            'alert': job.alert,
            'approval_id': event.payload['approval_id'],
            'event_id': event.id,
            'draft': last.result['draft'],
            'notice': last.result['notice'],
            'publication_key': uuid4().hex,
        }

        steps.add(Step(job_id=job.id, name=StepName.PUBLISH, status=StepStatus.QUEUED, queued_at=event.received_at))
        job.status = JobStatus.QUEUED
        return EventOutcome.ACCEPTED
