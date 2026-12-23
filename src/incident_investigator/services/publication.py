"""Отправка уже согласованного снимка без повторного вызова модели."""

from collections.abc import Callable
from functools import partial

from incident_investigator.db.managers.event import EventManager
from incident_investigator.schemas.execution import StepName
from incident_investigator.schemas.notice import Notice

from .execution import ExecutionService, Lease
from .jobs import JobError
from .retry import CallError
from .scheduling import StepContext

type Publish = Callable[[str, Notice], int]


class StatusPageError(CallError):
    """Не удалось подтвердить результат запроса к сервису статуса."""


class PublicationService:
    """Связать шаг публикации с решением инженера и подтверждением сервиса статуса."""

    def __init__(self, execution: ExecutionService, publish: Publish) -> None:
        """Получить общую очередь и операцию регистрации инцидента."""
        self.execution = execution
        self.publish = publish

    def run_next(self) -> dict[str, object] | None:
        """Забрать одну согласованную публикацию и записать результат HTTP-вызова."""
        with self.execution.scheduler.next_step(StepName.PUBLISH) as ready:
            if ready is None:
                return None
            run = self.claim(ready)

        return run()

    def claim(self, ready: StepContext) -> Callable[[], dict[str, object]]:
        """Снять копию одобренного сообщения и зарегистрировать попытку доставки."""
        approval = EventManager(ready.session).approval(ready.job.id)
        if approval is None or approval.report is None:
            raise JobError(f'Job {ready.job.id} has no approved report')

        key = approval.report.get('publication_key')
        raw = approval.report.get('notice')
        attempt = self.execution.start(
            ready,
            event_id=approval.id,
            publication_key=key if isinstance(key, str) else None,
        )
        return partial(self._deliver, attempt, raw)

    def _deliver(self, attempt: Lease, raw: object) -> dict[str, object]:
        """Отправить сообщение после освобождения блокировки и сохранить квитанцию."""
        if attempt.timed_out:
            return attempt.log()

        # В старой очереди могут остаться одобрения на передачу полного отчёта.
        # Без согласованного уведомления завершаем шаг, не обращаясь к внешнему сервису.
        key = attempt.publication_key
        result: dict[str, object] = {'event_id': attempt.event_id, 'key': key}
        try:
            if not isinstance(key, str) or not key:
                raise ValueError
            notice = Notice.parse(raw)
        except ValueError:
            result['error'] = 'Missing or invalid approved notice or publication key'
            return self.execution.finish(attempt, result)

        # Во время HTTP-запроса очередь уже разблокирована.
        retryable = False
        try:
            result['incident_id'] = self.publish(key, notice)
        except StatusPageError as exc:
            retryable = exc.retryable
            result['error'] = str(exc)

        return self.execution.finish(attempt, result, retryable=retryable)
