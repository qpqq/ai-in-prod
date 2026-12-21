"""Захват шага, сохранение результата и восстановление незавершённых вызовов."""

import time
from collections.abc import Callable, Generator
from contextlib import contextmanager
from dataclasses import dataclass

from sqlalchemy.orm import Session, sessionmaker

from incident_investigator.db.managers.attempt import AttemptManager
from incident_investigator.db.managers.job import JobManager
from incident_investigator.db.managers.step import StepManager
from incident_investigator.db.sqlite import transaction
from incident_investigator.db.tables.attempt import Attempt
from incident_investigator.db.tables.job import Job
from incident_investigator.db.tables.step import Step
from incident_investigator.schemas.execution import AttemptStatus, JobStatus, StepName, StepStatus
from incident_investigator.schemas.investigation import ModelMode

from .jobs import JobError
from .retry import RetryPolicy


@dataclass(frozen=True)
class Lease:
    """Идентификаторы запуска, которые воркер выносит за границы транзакции."""

    job_id: int
    step_id: int
    name: StepName
    number: int
    timed_out: bool = False
    event_id: str | None = None
    publication_key: str | None = None

    @classmethod
    def from_attempt(cls, step: Step, attempt: Attempt) -> Lease:
        """Получить одинаковые идентификаторы при выдаче шага и при восстановлении."""
        return cls(
            job_id=step.job_id,
            step_id=step.id,
            name=step.name,
            number=attempt.number,
            event_id=attempt.event_id,
            publication_key=attempt.publication_key,
        )

    def log(self) -> dict[str, object]:
        """Сформировать общую часть записи воркера, включая отказ до начала вызова."""
        data: dict[str, object] = {
            'job_id': self.job_id,
            'step_id': self.step_id,
            'step': self.name,
            'attempts': self.number,
        }
        if self.name == StepName.PUBLISH:
            data.update(event_id=self.event_id, key=self.publication_key)
        if self.timed_out:
            data.update(status=JobStatus.TIMED_OUT, step_status=StepStatus.TIMED_OUT)

        return data


@dataclass(frozen=True)
class StepContext:
    """Снимок шага под блокировкой. Действует только внутри текущей транзакции."""

    session: Session
    job: Job
    step: Step
    now: float


class ExecutionService:
    """Выдаёт шаги воркерам и принимает результаты только от действующей попытки."""

    def __init__(
        self,
        sessions: sessionmaker[Session],
        *,
        policy: RetryPolicy | None = None,
        clock: Callable[[], float] = time.time,
    ) -> None:
        """Использовать одни часы и правила повтора для всех внешних вызовов воркера."""
        self._sessions = sessions
        self._clock = clock
        self._policy = policy or RetryPolicy()

    @contextmanager
    def next_step(self, *names: StepName) -> Generator[StepContext | None]:
        """Выбрать шаг и удержать блокировку до подготовки входных данных и вызова start."""
        with transaction(self._sessions, write=True) as session:
            # Время считываем после получения блокировки, иначе оно может устареть в очереди на запись.
            now = self._clock()
            pair = StepManager(session).first_queued(now, *names)
            if pair is None:
                yield None
                return

            job, step = pair
            yield StepContext(session, job, step, now)

    def start(
        self,
        context: StepContext,
        *,
        mode: ModelMode | None = None,
        model: str | None = None,
        event_id: str | None = None,
        publication_key: str | None = None,
    ) -> Lease:
        """Зарегистрировать попытку в транзакции выбора шага до внешнего вызова."""
        job, step, now = context.job, context.step, context.now
        if now >= job.deadline:
            job.status = JobStatus.TIMED_OUT
            step.status = StepStatus.TIMED_OUT
            step.finished_at = now
            return Lease(
                job.id,
                step.id,
                step.name,
                step.attempts,
                timed_out=True,
                event_id=event_id,
                publication_key=publication_key,
            )

        attempts = AttemptManager(context.session)
        if step.attempts:
            # На первом оборванном вызове результата ещё нет, но выбор модели уже зафиксирован.
            previous = attempts.get(step.id, step.attempts)
            if previous is not None and (previous.mode, previous.model) != (mode, model):
                raise JobError(f'Job {job.id} requires the original model and mode')

        job.status = JobStatus.RUNNING
        step.status = StepStatus.RUNNING
        step.attempts += 1
        attempt = Attempt(
            step_id=step.id,
            number=step.attempts,
            status=AttemptStatus.RUNNING,
            started_at=now,
            lease_until=min(job.deadline, now + self._policy.lease_seconds),
            mode=mode,
            model=model,
            event_id=event_id,
            publication_key=publication_key,
        )
        attempts.add(attempt)
        return Lease.from_attempt(step, attempt)

    @staticmethod
    def interrupt(session: Session, job: Job, now: float, target: JobStatus) -> None:
        """Закрыть текущую работу в транзакции внешнего события, не запуская новый шаг."""
        if job.status.terminal or target not in (JobStatus.CANCELLED, JobStatus.TIMED_OUT):
            raise JobError(f'Cannot interrupt job {job.id} in {job.status} with {target}')

        # В ожидании нет активного шага. Сохраняем успешный черновик вместе с его историей.
        waiting = job.status == JobStatus.WAITING_EVENT
        job.status = target
        if waiting:
            return

        step = StepManager(session).latest(job.id)
        if step is None or step.status not in (StepStatus.QUEUED, StepStatus.RUNNING):
            raise JobError(f'Job {job.id} has no active step')

        cancelled = target == JobStatus.CANCELLED
        if step.status == StepStatus.RUNNING:
            attempt = AttemptManager(session).get(step.id, step.attempts)
            if attempt is None or attempt.status != AttemptStatus.RUNNING:
                raise JobError(f'Missing running attempt for step {step.id}')

            # Право сохранить ответ отзываем сейчас. Возврат из вызова воркер отметит в finish.
            attempt.status = AttemptStatus.CANCELLED if cancelled else AttemptStatus.TIMED_OUT

        # В паузе перед повтором последняя попытка уже закрыта. Её исход не меняется.
        step.status = StepStatus.CANCELLED if cancelled else StepStatus.TIMED_OUT
        step.finished_at = now

    def finish(
        self,
        lease: Lease,
        result: dict[str, object],
        *,
        retryable: bool = False,
    ) -> dict[str, object]:
        """Сверить номер попытки и сохранить результат под одной блокировкой."""
        with transaction(self._sessions, write=True) as session:
            job = JobManager(session).get(lease.job_id)
            step = StepManager(session).get(lease.step_id)
            attempt = AttemptManager(session).get(lease.step_id, lease.number)
            if job is None or step is None or attempt is None or step.job_id != job.id:
                raise JobError(f'Unknown attempt for step {lease.step_id}')

            # После повторной выдачи даже успешный ответ старого исполнителя теряет силу.
            if (
                step.attempts != lease.number
                or attempt.status != AttemptStatus.RUNNING
                or job.status != JobStatus.RUNNING
                or step.status != StepStatus.RUNNING
            ):
                return self._discard(lease, job, step, attempt, result)

            context = StepContext(session, job, step, self._clock())
            outcome = self._complete(context, attempt, result, retryable=retryable)
            return {**lease.log(), **outcome}

    def _discard(
        self,
        lease: Lease,
        job: Job,
        step: Step,
        attempt: Attempt,
        result: dict[str, object],
    ) -> dict[str, object]:
        """Учесть возврат прерванного вызова без перехода состояния и запуска преемника."""
        event = {**lease.log(), 'status': job.status, 'step_status': step.status, 'discarded': True}
        interrupted = attempt.status in (AttemptStatus.CANCELLED, AttemptStatus.TIMED_OUT)
        if step.attempts != lease.number or not interrupted or attempt.finished_at is not None:
            return event

        # Время закрытия шага отмечает решение об остановке, а здесь воркер уже получил управление.
        attempt.finished_at = self._clock()
        event.update(attempt_status=attempt.status, finished_at=attempt.finished_at)
        if 'error' in result:
            attempt.error = str(result['error'])

        # Получатель мог записать инцидент до отмены. Номер нужен для сверки, повтор запрещён.
        if step.name == StepName.PUBLISH and 'incident_id' in result:
            step.result = {'incident_id': result['incident_id']}
            event['incident_id'] = result['incident_id']

        return event

    def recover_next(self) -> dict[str, object] | None:
        """Закрыть одну просроченную попытку по тем же правилам, что и при позднем ответе."""
        with transaction(self._sessions, write=True) as session:
            now = self._clock()
            expired = AttemptManager(session).expired(now)
            if expired is None:
                return None

            job, step, attempt = expired
            context = StepContext(session, job, step, now)
            lease = Lease.from_attempt(step, attempt)
            outcome = self._complete(context, attempt, {}, retryable=True)
            return {**lease.log(), **outcome}

    def has_pending_attempts(self) -> bool:
        """Проверить, осталась ли работа, которая возобновится без ответа человека."""
        with transaction(self._sessions) as session:
            return AttemptManager(session).has_pending()

    def _complete(
        self,
        context: StepContext,
        attempt: Attempt,
        result: dict[str, object],
        *,
        retryable: bool,
    ) -> dict[str, object]:
        """Сначала проверить сроки, затем применить результат вызова или назначить повтор."""
        job, step, now = context.job, context.step, context.now
        attempt.finished_at = now

        if now >= job.deadline:
            job.status = JobStatus.TIMED_OUT
            step.status = StepStatus.TIMED_OUT
            attempt.status = AttemptStatus.TIMED_OUT
            attempt.error = 'Job deadline exceeded'
            # Номер уже опубликованного инцидента пригодится для сверки с получателем.
            result = {**(result if step.name == StepName.PUBLISH else {}), 'error': attempt.error}

        elif attempt.lease_until is not None and now >= attempt.lease_until:
            # Ответ теряет силу в момент истечения срока, даже если его ещё никто не подобрал.
            attempt.status = AttemptStatus.EXPIRED
            attempt.error = 'Attempt lease expired, outcome unknown'
            result = {'error': attempt.error}
            retryable = True

        elif 'error' in result:
            attempt.status = AttemptStatus.FAILED
            attempt.error = str(result['error'])

        else:
            attempt.status = AttemptStatus.SUCCEEDED
            self._advance(context, result)

        if attempt.status in (AttemptStatus.EXPIRED, AttemptStatus.FAILED):
            if retryable and attempt.number < job.max_attempts:
                return self._schedule_retry(context, attempt, result)

            job.status = JobStatus.FAILED
            step.status = StepStatus.FAILED
            if retryable:
                result = {**result, 'error': f'Attempt limit reached ({job.max_attempts}): {attempt.error}'}

        # У отложенного шага ещё нет итогового результата и времени завершения.
        step.result = result
        step.finished_at = now
        return {'status': job.status, 'step_status': step.status, 'attempt_status': attempt.status, 'result': result}

    def _schedule_retry(self, context: StepContext, attempt: Attempt, result: dict[str, object]) -> dict[str, object]:
        """Сохранить паузу в базе, чтобы её соблюдали все процессы после перезапуска."""
        attempt.retry_at = context.now + self._policy.delay(attempt.number)
        context.job.status = JobStatus.QUEUED
        context.step.status = StepStatus.QUEUED
        return {
            'status': context.job.status,
            'step_status': context.step.status,
            'attempt_status': attempt.status,
            'retry_at': attempt.retry_at,
            'result': result,
        }

    @staticmethod
    def _advance(context: StepContext, result: dict[str, object]) -> None:
        """В транзакции успешного шага выбрать продолжение или закончить работу."""
        job, step = context.job, context.step
        step.status = StepStatus.SUCCEEDED

        if step.name == StepName.PUBLISH:
            job.status = JobStatus.SUCCEEDED
        elif 'draft' in result:
            job.status = JobStatus.WAITING_EVENT
        else:
            # Решение и чтение чередуются до появления черновика.
            successor = StepName.READ if step.name == StepName.INVESTIGATE else StepName.INVESTIGATE
            StepManager(context.session).add(
                Step(job_id=job.id, name=successor, status=StepStatus.QUEUED, queued_at=context.now)
            )
            job.status = JobStatus.QUEUED
