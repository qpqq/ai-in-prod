"""Сравнить одинаковые расследования со сбоями и без них."""

import argparse
import csv
import json
import multiprocessing
import platform
import signal
import sqlite3
import time
from dataclasses import asdict, fields
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory

import httpx

from incident_investigator.bootstrap import open_jobs
from incident_investigator.schemas.execution import JobStatus, StepName
from incident_investigator.services.investigation.simulator import Simulator
from incident_investigator.telemetry.generator import DEFAULT_SEED, generate
from incident_investigator.worker import POLL_INTERVAL_SECONDS

from ..stand import Delivery, receiver, require
from .measurement import Mark, Measurement, measure
from .stand import MAX_ATTEMPTS, POLICY, TIMEOUT, Scenario, run_worker

ALERT = Path('scenarios/upload.json')


def launch(directory: Path, snapshots: Path, url: str, scenario: Scenario) -> int:
    """Запустить чистый процесс без унаследованных соединений с SQLite и HTTP."""
    process = multiprocessing.get_context('spawn').Process(
        target=run_worker, args=(directory, snapshots, url, scenario)
    )
    process.start()
    try:
        process.join(TIMEOUT + 5)
        if process.exitcode is None:
            process.kill()
            process.join()
            raise TimeoutError(f'Worker stalled in {scenario}')
        return process.exitcode
    finally:
        process.close()


def run_trial(
    directory: Path, snapshots: Path, scenario: Scenario, trial: int
) -> tuple[Measurement, dict[str, object]]:
    """Начать с пустых баз и сверить результаты через интерфейсы двух сервисов."""
    deliveries: list[Delivery] = []
    alert = json.loads(ALERT.read_text())
    with (
        open_jobs(directory) as jobs,
        receiver(directory / 'public', deliveries, drop_first=scenario == Scenario.LOST_ACK) as url,
    ):
        start = time.monotonic_ns()
        job_id = jobs.submit('media', 'upload', alert, timeout=TIMEOUT, max_attempts=MAX_ATTEMPTS)
        code = launch(directory, snapshots, url, scenario)
        before = None

        if scenario in (Scenario.BETWEEN, Scenario.DURING):
            require(code == -signal.SIGKILL, 'Expected a killed worker')
            before = jobs.status(job_id)
            expected = JobStatus.RUNNING if scenario == Scenario.DURING else JobStatus.QUEUED
            require(before.status == expected and before.steps[-1].name == StepName.INVESTIGATE, 'Wrong crash point')

            # Состояние очереди не исправляем. Отключаем только инъекцию сбоя в новом процессе.
            code = launch(directory, snapshots, url, Scenario.BASELINE)

        require(code == 0, f'Unexpected worker exit {code} in {scenario}')
        job = jobs.status(job_id)
        if before is not None:
            saved = before.steps[:-1]
            require(saved == job.steps[: len(saved)], 'A committed step changed')
            require(before.steps[-1].step_id == job.steps[len(saved)].step_id, 'Replaced interrupted step')

        with httpx.Client(base_url=url, trust_env=False) as client:
            records = client.get('/incidents').raise_for_status().json()['incidents']

    trace = [Mark(**json.loads(line)) for line in (directory / 'trace.jsonl').read_text().splitlines()]
    result = measure(scenario, trial, start, trace, job, deliveries, records)

    # Сохраняем времена и идентификаторы для пересчёта метрик без копирования всей телеметрии.
    raw = {
        'scenario': scenario,
        'trial': trial,
        'job_id': job_id,
        'start_ns': start,
        'created_at': job.created_at,
        'status_at_kill': before.status if before else None,
        'status': job.status,
        'trace': [asdict(m) for m in trace],
        'attempts': [
            {'step_id': step.step_id, 'step': step.name, **asdict(attempt)}
            for step in job.steps
            for attempt in step.history
        ],
        'error': (job.steps[-1].result or {}).get('error'),
        'events': [asdict(event) for event in job.events],
        'deliveries': [asdict(d) for d in deliveries],
        'incidents': records,
    }
    return result, raw


def main() -> None:
    """Сохранить параметры, исходные журналы и по одной строке на каждый проверенный опыт."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--runs', type=int, default=3)
    parser.add_argument('--output', type=Path, default=Path('var/recovery'))
    args = parser.parse_args()
    if args.runs < 1:
        parser.error('Expected at least one run')

    config = {
        'runs': args.runs,
        'alert': str(ALERT),
        'seed': DEFAULT_SEED,
        'mode': Simulator.mode,
        'model': Simulator.name,
        'timeout_s': TIMEOUT,
        'max_attempts': MAX_ATTEMPTS,
        'poll_s': POLL_INTERVAL_SECONDS,
        **asdict(POLICY),
        'os': platform.system(),
        'arch': platform.machine(),
        'python': platform.python_version(),
        'sqlite': sqlite3.sqlite_version,
        'sqlalchemy': version('sqlalchemy'),
        'httpx': version('httpx'),
    }
    output: Path = args.output
    output.mkdir(parents=True, exist_ok=True)
    with TemporaryDirectory() as temp:
        snapshots = Path(temp) / 'snapshots'
        generate(snapshots, DEFAULT_SEED)
        rows = []
        logs = []
        for trial in range(1, args.runs + 1):
            for scenario in Scenario:
                directory = Path(temp) / f'{trial}-{scenario}'
                result, raw = run_trial(directory, snapshots, scenario, trial)
                print(f'{trial} {scenario}: {result.status}, {result.elapsed_ms:.1f} ms', flush=True)
                rows.append(asdict(result))
                logs.append(json.dumps(raw, ensure_ascii=False))

    # Публикуем результаты только после прохождения всех проверок.
    (output / 'config.json').write_text(json.dumps(config, indent=2) + '\n')
    (output / 'runs.jsonl').write_text('\n'.join(logs) + '\n')
    with (output / 'measurements.csv').open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=[f.name for f in fields(Measurement)], lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)


if __name__ == '__main__':
    main()
