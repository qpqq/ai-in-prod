"""Отправка уже согласованного снимка без повторного вызова модели."""

from collections.abc import Callable

from incident_investigator.db.managers.event import EventManager
from incident_investigator.db.managers.step import StepManager
from incident_investigator.db.sqlite import transaction
from incident_investigator.schemas.enums import StepName
from incident_investigator.schemas.notice import Notice

from .execution import finish, start
from .jobs import JobError, JobService
from .retry import CallError

type Publish = Callable[[str, Notice], int]


class StatusPageError(CallError):
    """Не удалось подтвердить результат запроса к сервису статуса."""


class PublicationService:
    """Связать шаг публикации с решением инженера и подтверждением сервиса статуса."""

    def __init__(self, jobs: JobService, publish: Publish) -> None:
        """Получить общую очередь и операцию регистрации инцидента."""
        self.jobs = jobs
        self.publish = publish

    def run_next(self) -> dict[str, object] | None:
        """Забрать одну согласованную публикацию и записать результат HTTP-вызова."""
        with transaction(self.jobs.sessions, write=True) as session:
            now = self.jobs.clock()
            pair = StepManager(session).first_queued(now, StepName.PUBLISH)
            if pair is None:
                return None

            job, step = pair
            approval = EventManager(session).approval(job.id)
            if approval is None or approval.report is None:
                raise JobError(f'Job {job.id} has no approved report')

            key = approval.report.get('publication_key')
            attempt = start(
                session,
                job,
                step,
                now,
                self.jobs.policy,
                event_id=approval.id,
                publication_key=key if isinstance(key, str) else None,
            )
            event = {**attempt.log(), 'event_id': approval.id, 'key': key}
            raw = approval.report.get('notice')

        if attempt.expired:
            return event

        # В старой очереди могут остаться одобрения на передачу полного отчёта.
        # Без согласованного уведомления завершаем шаг, не обращаясь к внешнему сервису.
        result: dict[str, object] = {'event_id': event['event_id'], 'key': key}
        try:
            if not isinstance(key, str) or not key:
                raise ValueError
            notice = Notice.parse(raw)
        except ValueError:
            result['error'] = 'Missing or invalid approved notice or publication key'
            return {**event, **finish(self.jobs, attempt, result)}

        # Во время HTTP-запроса очередь уже разблокирована.
        retryable = False
        try:
            result['incident_id'] = self.publish(key, notice)
        except StatusPageError as exc:
            retryable = exc.retryable
            result['error'] = str(exc)

        return {**event, **finish(self.jobs, attempt, result, retryable=retryable)}
