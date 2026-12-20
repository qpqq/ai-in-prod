"""Приём алерта и выполнение локального шага на файловой базе."""

import json
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from threading import Barrier

import pytest
from sqlalchemy import func, select

from incident_investigator.bootstrap import open_jobs
from incident_investigator.db.managers.step import StepManager
from incident_investigator.db.tables.job import Job
from incident_investigator.db.tables.step import Step
from incident_investigator.schemas.execution import JobStatus, StepName, StepStatus
from incident_investigator.services.jobs import JobError, JobService

ALERT = json.loads(Path('scenarios/payment.json').read_text(encoding='utf-8'))


def test_key_scope_and_replay(tmp_path: Path) -> None:
    """Повтор сохраняет исходный дедлайн. В другой команде тот же ключ независим."""
    with open_jobs(tmp_path) as jobs:
        job_id = jobs.submit('backend', 'key', ALERT)
        initial = jobs.status(job_id)
        assert jobs.submit('backend', 'key', ALERT) == job_id
        assert jobs.status(job_id) == initial
        assert jobs.submit('frontend', 'key', ALERT) != job_id

        with pytest.raises(JobError, match='different parameters'):
            jobs.submit('backend', 'key', ALERT | {'service': 'other'})
        with pytest.raises(JobError, match='different parameters'):
            jobs.submit('backend', 'key', ALERT, timeout=1)
        with pytest.raises(JobError, match='different parameters'):
            jobs.submit('backend', 'key', ALERT, max_attempts=1)


def test_submission_rolls_back_without_first_step(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Если постановка шага упала после flush заявки, в базе не остаётся сирот."""

    def fail_add(_manager: StepManager, _step: Step) -> None:
        """Прервать транзакцию после получения номера заявки."""
        raise RuntimeError('Cannot enqueue step')

    monkeypatch.setattr(StepManager, 'add', fail_add)
    with open_jobs(tmp_path) as jobs:
        with pytest.raises(RuntimeError, match='Cannot enqueue'):
            jobs.submit('backend', 'key', ALERT)

        with jobs.sessions() as session:
            assert session.scalar(select(func.count()).select_from(Job)) == 0


def test_deadline_includes_queue_time(tmp_path: Path) -> None:
    """На границе дедлайна воркер пропускает подготовку и не создаёт следующий шаг."""
    with open_jobs(tmp_path) as app:
        jobs = JobService(app.sessions, clock=lambda: 100.0)
        job_id = jobs.submit('backend', 'key', ALERT, timeout=5)

        worker = JobService(app.sessions, clock=lambda: 105.0)
        result = worker.prepare_next()
        assert result is not None
        assert result['status'] is JobStatus.TIMED_OUT
        assert result['attempts'] == 0
        assert worker.prepare_next() is None
        assert jobs.status(job_id).status is JobStatus.TIMED_OUT
        with app.sessions() as session:
            assert session.scalar(select(func.count()).select_from(Step)) == 1


def test_invalid_alert_does_not_consume_key(tmp_path: Path) -> None:
    """Некорректное время и пустой идентификатор отклоняются до записи в очередь."""
    with open_jobs(tmp_path) as jobs:
        with pytest.raises(JobError, match='started_at'):
            jobs.submit('backend', 'key', ALERT | {'started_at': '2026-12-01T10:00:00'})
        with pytest.raises(JobError, match='alert_id'):
            jobs.submit('backend', 'key', ALERT | {'alert_id': ''})
        assert jobs.prepare_next() is None
        assert jobs.submit('backend', 'key', ALERT) == 1


def test_concurrent_first_submission_and_workers(tmp_path: Path) -> None:
    """Независимые пулы на пустой БД должны принять и выполнить один шаг ровно один раз."""
    barrier = Barrier(5, timeout=10)

    def compete() -> tuple[int, bool]:
        """Открыть свой пул и участвовать в двух гонках с общей точкой старта."""
        barrier.wait()
        with open_jobs(tmp_path) as jobs:
            job_id = jobs.submit('backend', 'key', ALERT)
            barrier.wait()
            return job_id, jobs.prepare_next() is not None

    with ThreadPoolExecutor(max_workers=5) as executor:
        futures = [executor.submit(compete) for _ in range(5)]
        results = [future.result() for future in futures]

    assert len({job_id for job_id, _ in results}) == 1
    assert sum(processed for _, processed in results) == 1


def test_step_and_job_states_are_independent(tmp_path: Path) -> None:
    """После чтения из БД у завершённого шага и ожидающей заявки разные типы статусов."""
    with open_jobs(tmp_path) as jobs:
        job_id = jobs.submit('backend', 'key', ALERT)
        jobs.prepare_next()

        with jobs.sessions() as session:
            prepare, investigate = StepManager(session).for_job(job_id)
            assert prepare.name is StepName.PREPARE
            assert prepare.status is StepStatus.SUCCEEDED
            assert investigate.name is StepName.INVESTIGATE
            assert investigate.status is StepStatus.QUEUED
        assert jobs.status(job_id).status is JobStatus.QUEUED
