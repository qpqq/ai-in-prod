"""Одна изолированная заявка, сохранение исходных наблюдений и проверка перезапуска."""

import json
import multiprocessing
import signal
import time
from dataclasses import asdict
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Any

import httpx

from incident_investigator.bootstrap import open_jobs
from incident_investigator.http.chat import MODEL_TIMEOUT_SECONDS
from incident_investigator.schemas.execution import JobStatus, StepName
from incident_investigator.services.jobs import DEFAULT_TIMEOUT_SECONDS

from ..stand import Delivery, receiver, require
from .worker import Scenario, run_worker


def launch(directory: Path, snapshots: Path, url: str, job_id: int, case: Scenario) -> int:
    """Запустить отдельный процесс с независимыми соединениями и дождаться его выхода."""
    process = multiprocessing.get_context('spawn').Process(
        target=run_worker, args=(directory, snapshots, url, job_id, case)
    )
    process.start()
    try:
        # Предохранитель самого стенда оставляет время на окончание последнего HTTP-вызова.
        process.join(DEFAULT_TIMEOUT_SECONDS + MODEL_TIMEOUT_SECONDS)
        if process.exitcode is None:
            raise TimeoutError('Worker stalled')
        return process.exitcode
    finally:
        if process.is_alive():
            process.kill()
            process.join()
        process.close()


def run_trial(snapshots: Path, alert: Path, case: Scenario) -> dict[str, Any]:
    """Сохранить полную историю заявки и проверить результат со стороны получателя."""
    data = json.loads(alert.read_text())
    deliveries: list[Delivery] = []
    with TemporaryDirectory() as temp, open_jobs(Path(temp)) as jobs, receiver(Path(temp), deliveries) as url:
        directory = Path(temp)
        start = time.monotonic_ns()
        job_id = jobs.submit('demo', 'alert', data)
        code = launch(directory, snapshots, url, job_id, case)
        before = None

        if code == -signal.SIGKILL and case in (Scenario.BETWEEN, Scenario.DURING):
            before = jobs.status(job_id)
            expected = JobStatus.QUEUED if case == Scenario.BETWEEN else JobStatus.RUNNING
            require(before.status == expected and before.steps[-1].name == StepName.INVESTIGATE, 'Wrong crash point')

            # Отключаем только вмешательство. Базу, часы и срок попытки оставляем прежними.
            code = launch(directory, snapshots, url, job_id, Scenario.BASELINE)

        require(code == 0, f'Unexpected worker exit {code}')
        state = jobs.status(job_id)
        if before is not None:
            saved = before.steps[:-1]
            require(saved == state.steps[: len(saved)], 'Committed steps changed')
            require(before.steps[-1].step_id == state.steps[len(saved)].step_id, 'Interrupted step replaced')

        with httpx.Client(base_url=url, trust_env=False) as client:
            records = client.get('/incidents').raise_for_status().json()['incidents']
        trace = [json.loads(line) for line in (directory / 'trace.jsonl').read_text().splitlines()]

    return {
        'case': case,
        'start_ns': start,
        'trace': trace,
        'before_restart': asdict(before) if before else None,
        'job': asdict(state),
        'deliveries': [asdict(item) for item in deliveries],
        'incidents': records,
    }
