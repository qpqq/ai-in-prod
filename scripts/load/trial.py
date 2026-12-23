"""Подача по расписанию и выгрузка времён после завершения прогона."""

import json
import multiprocessing
import time
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, dataclass
from pathlib import Path
from typing import NamedTuple

from incident_investigator.bootstrap import open_jobs
from incident_investigator.db.managers.job import JobManager
from incident_investigator.db.sqlite import transaction
from incident_investigator.schemas.execution import JobStatus
from incident_investigator.schemas.scheduling import SchedulingPolicy
from incident_investigator.services.jobs import JobService, QueueFull

from ..stand import receiver, require
from .stand import Stand, approve
from .workload import LIMITS, TIMEOUT_S, WORKERS, Arrival, Scenario


class Span(NamedTuple):
    """Метки шага в микросекундах от начала прогона. У просроченного шага может не быть старта."""

    name: str
    queued: int
    start: int | None
    end: int


@dataclass(frozen=True)
class Submission:
    """Реальные времена подачи и ответа, включая отказ в приёме."""

    job_id: int | None
    sent_us: int
    reply_us: int

    def trace(self, jobs: JobService, origin: float) -> dict[str, object]:
        """Снять историю после остановки воркеров, не вмешиваясь в ход измерения."""
        if self.job_id is None:
            return dict(asdict(self), status='queue_full', steps=[])

        state = jobs.status(self.job_id)
        require(state.status in (JobStatus.SUCCEEDED, JobStatus.TIMED_OUT), f'Unexpected status {state.status}')
        steps = []
        for step in state.steps:
            # Сбои исследуются отдельно. Повтор сделал бы интервалы этого опыта неоднозначными.
            require(len(step.history) <= 1, 'Unexpected retry during load test')
            start = step.history[0].started_at if step.history else None
            if step.finished_at is None:
                raise RuntimeError('Unfinished step')
            steps.append(
                Span(
                    step.name,
                    relative(step.queued_at, origin),
                    relative(start, origin) if start is not None else None,
                    relative(step.finished_at, origin),
                )
            )

        return dict(asdict(self), status=state.status, steps=steps)


def relative(instant: float, origin: float) -> int:
    """Привести метки из разных процессов к общей целочисленной шкале."""
    return round((instant - origin) * 1_000_000)


def submit(jobs: JobService, arrivals: list[Arrival]) -> tuple[float, list[Submission]]:
    """Подавать по абсолютным смещениям, не сдвигая расписание при задержке SQLite."""
    alerts = {s: json.loads(Path(f'scenarios/{s}.json').read_text()) for s in Scenario}
    submissions = []
    origin = time.monotonic()

    for index, arrival in enumerate(arrivals):
        key = f'{arrival.scenario}-{index}'
        alert = dict(alerts[arrival.scenario], alert_id=key)
        delay = origin + arrival.at_us / 1_000_000 - time.monotonic()
        if delay > 0:
            time.sleep(delay)

        sent = time.monotonic()
        try:
            job = jobs.submit(arrival.tenant, key, alert, timeout=TIMEOUT_S)
        except QueueFull:
            job = None
        submissions.append(Submission(job, relative(sent, origin), relative(time.monotonic(), origin)))

    return origin, submissions


def drive(stand: Stand, jobs: JobService, arrivals: list[Arrival]) -> tuple[float, list[Submission]]:
    """Дождаться готовности всех процессов, затем подать поток и дождаться последней заявки."""
    context = multiprocessing.get_context('spawn')
    reviews = context.Queue()
    stop = context.Event()
    started = [context.Event() for _ in range(WORKERS)]
    processes = [context.Process(target=stand.serve, args=(ready, stop, reviews)) for ready in started]

    with ThreadPoolExecutor(max_workers=1) as pool:
        reviewer = pool.submit(approve, jobs, reviews, stop)
        try:
            for process in processes:
                process.start()
            for ready in started:
                require(ready.wait(30), 'Worker startup timed out')

            origin, submissions = submit(jobs, arrivals)
            deadline = time.monotonic() + TIMEOUT_S + 10
            while True:
                if reviewer.done():
                    reviewer.result()
                require(all(p.is_alive() for p in processes), 'Worker stopped early')
                require(time.monotonic() < deadline, 'Queue did not drain')

                with transaction(jobs.sessions) as session:
                    if JobManager(session).count_active() == 0:
                        break
                time.sleep(0.05)
        finally:
            # Выход из опыта с ошибкой тоже должен остановить воркеров до удаления базы.
            stop.set()
            for process in processes:
                if process.pid is not None:
                    process.join(5)
                    if process.is_alive():
                        process.kill()
                        process.join()
            try:
                reviewer.result()
            finally:
                reviews.close()

        require(all(p.exitcode == 0 for p in processes), 'Worker failed on shutdown')
        return origin, submissions


def run_trial(
    directory: Path,
    snapshots: Path,
    policy: SchedulingPolicy,
    arrivals: list[Arrival],
    output: Path,
) -> None:
    """Сохранить одну строку на подачу в порядке входного файла, включая queue_full."""
    deliveries = []
    with open_jobs(directory) as jobs, receiver(directory, deliveries) as url:
        jobs.clock = time.monotonic
        jobs.limits(LIMITS)
        origin, submissions = drive(Stand(directory, snapshots, url, policy), jobs, arrivals)

        traces = [item.trace(jobs, origin) for item in submissions]
        published = sum(row['status'] == JobStatus.SUCCEEDED for row in traces)
        require(published == len({d.incident_id for d in deliveries}), 'Publication count mismatch')

    output.write_text(''.join(json.dumps(row, separators=(',', ':')) + '\n' for row in traces))
    elapsed = max(s.reply_us for s in submissions)
    print(f'{output.name}: {published}/{len(arrivals)} published, input {elapsed / 1e6:.2f}s', flush=True)
