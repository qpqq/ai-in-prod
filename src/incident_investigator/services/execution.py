"""Захват шага, сохранение результата и восстановление незавершённых вызовов."""

from dataclasses import dataclass

from sqlalchemy.orm import Session

from incident_investigator.db.managers.attempt import AttemptManager
from incident_investigator.db.managers.job import JobManager
from incident_investigator.db.managers.step import StepManager
from incident_investigator.db.sqlite import transaction
from incident_investigator.db.tables.attempt import Attempt
from incident_investigator.db.tables.job import Job
from incident_investigator.db.tables.step import Step
from incident_investigator.schemas.enums import AttemptStatus, JobStatus, ModelMode, StepName, StepStatus

from .jobs import JobError, JobService
from .retry import RetryPolicy


@dataclass(frozen=True)
class Lease:
    """Идентификаторы запуска, которые воркер выносит за границы транзакции."""

    job_id: int
    step_id: int
    name: StepName
    number: int
    expired: bool

    def log(self) -> dict[str, object]:
        """Сформировать общую часть записи воркера, включая отказ до начала вызова."""
        data: dict[str, object] = {
            'job_id': self.job_id,
            'step_id': self.step_id,
            'step': self.name,
            'attempts': self.number,
        }
        if self.expired:
            data.update(status=JobStatus.TIMED_OUT, step_status=StepStatus.TIMED_OUT)

        return data


def start(
    session: Session,
    job: Job,
    step: Step,
    now: float,
    policy: RetryPolicy,
    *,
    mode: ModelMode | None = None,
    model: str | None = None,
    event_id: str | None = None,
    publication_key: str | None = None,
) -> Lease:
    """В одной транзакции с выдачей записать попытку до внешнего вызова."""
    if now >= job.deadline:
        job.status = JobStatus.TIMED_OUT
        step.status = StepStatus.TIMED_OUT
        step.finished_at = now
        return Lease(job.id, step.id, step.name, step.attempts, expired=True)

    attempts = AttemptManager(session)
    if step.attempts:
        previous = attempts.get(step.id, step.attempts)
        if previous is not None and (previous.mode, previous.model) != (mode, model):
            raise JobError(f'Job {job.id} requires the original model and mode')

    job.status = JobStatus.RUNNING
    step.status = StepStatus.RUNNING
    step.attempts += 1
    attempts.add(
        Attempt(
            step_id=step.id,
            number=step.attempts,
            status=AttemptStatus.RUNNING,
            started_at=now,
            lease_until=min(job.deadline, now + policy.lease_seconds),
            mode=mode,
            model=model,
            event_id=event_id,
            publication_key=publication_key,
        )
    )
    return Lease(job.id, step.id, step.name, step.attempts, expired=False)


def _complete(
    session: Session,
    job: Job,
    step: Step,
    attempt: Attempt,
    now: float,
    policy: RetryPolicy,
    result: dict[str, object],
    *,
    retryable: bool,
) -> dict[str, object]:
    """Применить одинаковые правила для ответа воркера и истечения срока владения."""
    attempt.finished_at = now
    if now >= job.deadline:
        job.status = JobStatus.TIMED_OUT
        step.status = StepStatus.TIMED_OUT
        attempt.status = AttemptStatus.TIMED_OUT
        attempt.error = 'Job deadline exceeded'
        # Позднее подтверждение публикации сохраняем для сверки с получателем.
        result = {**(result if step.name == StepName.PUBLISH else {}), 'error': attempt.error}

    elif attempt.lease_until is not None and now >= attempt.lease_until:
        # Даже если другой воркер ещё не заметил потерю, ответ уже просрочен.
        attempt.status = AttemptStatus.EXPIRED
        attempt.error = 'Attempt lease expired, outcome unknown'
        retryable = True
        result = {'error': attempt.error}

    elif 'error' in result:
        attempt.status = AttemptStatus.FAILED
        attempt.error = str(result['error'])

    else:
        attempt.status = AttemptStatus.SUCCEEDED

    if attempt.status in (AttemptStatus.EXPIRED, AttemptStatus.FAILED):
        if retryable and attempt.number < job.max_attempts:
            # Пока пауза не закончится, этот шаг пропускают все процессы, даже после рестарта.
            attempt.retry_at = now + policy.delay(attempt.number)
            job.status = JobStatus.QUEUED
            step.status = StepStatus.QUEUED
            return {
                'status': job.status,
                'step_status': step.status,
                'attempt_status': attempt.status,
                'retry_at': attempt.retry_at,
                'result': result,
            }

        job.status = JobStatus.FAILED
        step.status = StepStatus.FAILED
        if retryable:
            result = {**result, 'error': f'Attempt limit reached ({job.max_attempts}): {attempt.error}'}

    elif attempt.status == AttemptStatus.SUCCEEDED:
        step.status = StepStatus.SUCCEEDED
        if step.name == StepName.PUBLISH:
            job.status = JobStatus.SUCCEEDED
        elif 'draft' in result:
            job.status = JobStatus.WAITING_EVENT
        else:
            successor = StepName.READ if step.name == StepName.INVESTIGATE else StepName.INVESTIGATE
            StepManager(session).add(Step(job_id=job.id, name=successor, status=StepStatus.QUEUED, queued_at=now))
            job.status = JobStatus.QUEUED

    step.result = result
    step.finished_at = now
    return {'status': job.status, 'step_status': step.status, 'attempt_status': attempt.status, 'result': result}


def finish(
    jobs: JobService,
    lease: Lease,
    result: dict[str, object],
    *,
    retryable: bool = False,
) -> dict[str, object]:
    """Сверить номер попытки и состояние под той же блокировкой, что защищает запись."""
    with transaction(jobs.sessions, write=True) as session:
        job = JobManager(session).get(lease.job_id)
        step = StepManager(session).get(lease.step_id)
        attempt = AttemptManager(session).get(lease.step_id, lease.number)
        if job is None or step is None or attempt is None or step.job_id != job.id:
            raise JobError(f'Unknown attempt for step {lease.step_id}')

        # Запоздалый вызов не меняет ни историю попыток, ни результат нового исполнителя.
        if (
            step.attempts != lease.number
            or attempt.status != AttemptStatus.RUNNING
            or job.status != JobStatus.RUNNING
            or step.status != StepStatus.RUNNING
        ):
            return {'status': job.status, 'step_status': step.status, 'discarded': True}

        return _complete(session, job, step, attempt, jobs.clock(), jobs.policy, result, retryable=retryable)


def recover_next(jobs: JobService) -> dict[str, object] | None:
    """Завершить одну просроченную попытку даже при отсутствии новых заявок."""
    with transaction(jobs.sessions, write=True) as session:
        now = jobs.clock()
        expired = AttemptManager(session).expired(now)
        if expired is None:
            return None

        job, step, attempt = expired
        event = Lease(job.id, step.id, step.name, attempt.number, expired=False).log()
        if step.name == StepName.PUBLISH:
            event.update(event_id=attempt.event_id, key=attempt.publication_key)

        outcome = _complete(session, job, step, attempt, now, jobs.policy, {}, retryable=True)
        return {**event, **outcome}
