"""Проверки на границах вызова модели, инструмента или HTTP-сервиса статуса."""

from dataclasses import dataclass

from incident_investigator.db.managers.job import JobManager
from incident_investigator.db.managers.step import StepManager
from incident_investigator.db.sqlite import transaction
from incident_investigator.db.tables.job import Job
from incident_investigator.db.tables.step import Step
from incident_investigator.schemas.enums import JobStatus, StepName, StepStatus

from .jobs import JobError, JobService


@dataclass(frozen=True)
class Attempt:
    """Идентификаторы для сверки результата после выхода из транзакции."""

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


def start(job: Job, step: Step, now: float) -> Attempt:
    """Закрепить выбранный шаг внутри транзакции, которая прочитала очередь."""
    expired = now >= job.deadline
    if expired:
        job.status = JobStatus.TIMED_OUT
        step.status = StepStatus.TIMED_OUT
        step.finished_at = now
    else:
        job.status = JobStatus.RUNNING
        step.status = StepStatus.RUNNING
        step.attempts += 1

    return Attempt(job.id, step.id, step.name, step.attempts, expired)


def finish(jobs: JobService, attempt: Attempt, result: dict[str, object]) -> dict[str, object]:
    """Сверить попытку и сохранить результат вместе с продолжением или ожиданием."""
    with transaction(jobs.sessions, write=True) as session:
        job = JobManager(session).get(attempt.job_id)
        steps = StepManager(session)
        step = steps.get(attempt.step_id)

        # Пока шёл внешний вызов, состояние могло измениться. Поздний ответ не заменяет новый.
        if (
            job is None
            or step is None
            or step.attempts != attempt.number
            or job.status != JobStatus.RUNNING
            or step.status != StepStatus.RUNNING
        ):
            raise JobError(f'Stale result for step {attempt.step_id}')

        now = jobs.clock()
        if now >= job.deadline:
            job.status = JobStatus.TIMED_OUT
            step.status = StepStatus.TIMED_OUT
            # Подтверждение сервиса статуса полезно и после дедлайна. Внешняя запись уже существует.
            receipt = result if step.name == StepName.PUBLISH else {}
            result = {**receipt, 'error': 'Deadline exceeded during execution'}

        elif 'error' in result:
            job.status = JobStatus.FAILED
            step.status = StepStatus.FAILED

        elif step.name == StepName.PUBLISH:
            job.status = JobStatus.SUCCEEDED
            step.status = StepStatus.SUCCEEDED

        elif 'draft' in result:
            job.status = JobStatus.WAITING_EVENT
            step.status = StepStatus.SUCCEEDED

        else:
            # Продолжение появляется в очереди атомарно с результатом текущего шага.
            successor = StepName.READ if step.name == StepName.INVESTIGATE else StepName.INVESTIGATE
            steps.add(Step(job_id=job.id, name=successor, status=StepStatus.QUEUED, queued_at=now))
            job.status = JobStatus.QUEUED
            step.status = StepStatus.SUCCEEDED

        step.result = result
        step.finished_at = now
        return {'status': job.status, 'step_status': step.status, 'result': result}
