"""Сценарии жизненного цикла заявки и проверка наблюдаемого результата."""

import json
import time
from dataclasses import asdict
from enum import StrEnum
from pathlib import Path

import httpx

from incident_investigator.bootstrap import open_jobs
from incident_investigator.http.client import StatusPageClient
from incident_investigator.schemas.events import EventOutcome, EventType
from incident_investigator.schemas.execution import JobStatus, StepName
from incident_investigator.schemas.jobs import JobDetails
from incident_investigator.services.jobs import JobService

from ..stand import Delivery, receiver, require
from .concurrency import RACE_VARIANTS, DraftRace, cancel_running
from .stand import Stand, restart
from .trace import Trace, Transition

ALERT = Path('scenarios/upload.json')
TIMEOUT = 60
SHORT_TIMEOUT = 1


class Scenario(StrEnum):
    """Два вида опоздания проверяются в разных очередях."""

    ON_TIME = 'on_time'
    TIMEOUT = 'timeout'
    DUPLICATE = 'duplicate'
    AFTER_CANCEL = 'after_cancel'
    AFTER_TIMEOUT = 'after_timeout'
    RACE = 'race'
    RESTART = 'restart'
    CANCEL_QUEUED = 'cancel_queued'
    CANCEL_RUNNING = 'cancel_running'
    QUEUE_TIMEOUT = 'queue_timeout'
    DEADLINE_BOUNDARY = 'deadline_boundary'
    SINGLE_SLOT = 'single_slot'

    @property
    def expected(self) -> JobStatus:
        """Ожидаемый итог первой заявки, независимо от ответа последней команды."""
        if self in (self.ON_TIME, self.DUPLICATE, self.RESTART):
            return JobStatus.SUCCEEDED
        if self in (self.TIMEOUT, self.AFTER_TIMEOUT, self.QUEUE_TIMEOUT, self.DEADLINE_BOUNDARY):
            return JobStatus.TIMED_OUT
        return JobStatus.CANCELLED


class Trial:
    """Изолированная очередь и один исполнитель для одного опыта."""

    def __init__(self, scenario: Scenario, stand: Stand, jobs: JobService, client: httpx.Client) -> None:
        """Подключить наблюдение перед первой подачей заявки."""
        self.scenario = scenario
        self.stand = stand
        self.jobs = jobs
        self.trace = Trace(jobs)
        self.worker = stand.worker(jobs, client)
        self.alert = json.loads(ALERT.read_text())
        self.details: dict[str, object] = {}

    def run(self, trial: int) -> list[JobDetails]:
        """Управлять внешними событиями, оставляя выбор и выполнение шагов воркеру."""
        short = self.scenario in (Scenario.TIMEOUT, Scenario.AFTER_TIMEOUT)
        job = self.jobs.submit('media', 'upload', self.alert, timeout=SHORT_TIMEOUT if short else TIMEOUT)
        ids = [job]

        match self.scenario:
            case Scenario.CANCEL_QUEUED:
                self.trace.send(job, 'stop', EventType.CANCEL)
            case Scenario.CANCEL_RUNNING:
                self.details['stopped_ns'] = cancel_running(self.worker, self.trace, job)
            case Scenario.RACE:
                offsets = RACE_VARIANTS[(trial - 1) % len(RACE_VARIANTS)]
                self.details['offsets_s'] = asdict(offsets)
                completion = DraftRace(self.trace).run(self.worker, job, offsets)
                self.details['completion'] = asdict(completion)
            case Scenario.RESTART:
                self.details['workers'] = [asdict(state) for state in restart(self.stand, self.trace, job)]
            case Scenario.QUEUE_TIMEOUT:
                # Один пропущенный дедлайн без ожидания целой минуты реального времени.
                deadline = self.jobs.status(job).deadline
                self.jobs.clock = lambda: deadline + 1
                self.details['clock_override'] = self.jobs.clock()
                self.worker.run_once()
            case Scenario.SINGLE_SLOT:
                self._wait(job)
                other = self.jobs.submit('other', 'upload', self.alert, timeout=TIMEOUT)
                ids.append(other)
                second = self._wait(other)
                self._publish(second)
                require(self.jobs.status(job).status == JobStatus.WAITING_EVENT, 'First job left wait state')
                self.trace.send(job, 'stop', EventType.CANCEL)
            case _:
                self._review(self._wait(job))

        # Ничего не должно самопроизвольно продолжиться после конечного перехода.
        require(self.worker.run_once() is None, 'Unexpected extra work')
        require(not self.worker.execution.has_pending_attempts(), 'Pending retries after completion')
        return [self.jobs.status(number) for number in ids]

    def _wait(self, job: int) -> JobDetails:
        """Выполнить расследование до освобождения воркера и проверить наличие запроса."""
        self.worker.run(once=False, drain=True, emit=lambda _: None)
        state = self.jobs.status(job)
        require(state.status == JobStatus.WAITING_EVENT and bool(state.approval_id), 'Missing draft')
        return state

    def _review(self, draft: JobDetails) -> None:
        """Проверить действия оператора по уже выданному номеру согласования."""
        job = draft.job_id
        if self.scenario in (Scenario.ON_TIME, Scenario.DUPLICATE):
            self._publish(draft)
            return

        if self.scenario in (Scenario.TIMEOUT, Scenario.AFTER_TIMEOUT):
            # Время очереди и расследования уже израсходовано. Ждём только остаток.
            time.sleep(max(0, draft.deadline - time.time()))
            self.worker.run_once()
            require(self.jobs.status(job).status == JobStatus.TIMED_OUT, 'Worker missed deadline')
            if self.scenario == Scenario.TIMEOUT:
                return
        elif self.scenario == Scenario.DEADLINE_BOUNDARY:
            self.jobs.clock = lambda: draft.deadline
            self.details['clock_override'] = draft.deadline
        else:
            self.trace.send(job, 'stop', EventType.CANCEL)

        receipt = self.trace.send(job, 'late', EventType.APPROVE, draft.approval_id)
        expected = EventOutcome.WRONG_STATE if self.scenario == Scenario.AFTER_CANCEL else EventOutcome.EXPIRED
        require(receipt.outcome == expected, 'Unexpected late approval outcome')

    def _publish(self, draft: JobDetails) -> None:
        """Проверить дубли по обе стороны от момента публикации."""
        job = draft.job_id
        receipt = self.trace.send(job, 'review', EventType.APPROVE, draft.approval_id)
        require(receipt.outcome == EventOutcome.ACCEPTED and receipt.status == JobStatus.QUEUED, 'Approval failed')

        def replay() -> None:
            """Повторить запрос с неизменными параметрами."""
            duplicate = self.trace.send(job, 'review', EventType.APPROVE, draft.approval_id)
            require(duplicate == receipt, 'Duplicate changed the receipt')

        if self.scenario == Scenario.DUPLICATE:
            replay()
        self.worker.run_once()
        require(self.jobs.status(job).status == JobStatus.SUCCEEDED, 'Publication failed')
        if self.scenario == Scenario.DUPLICATE:
            replay()


def verify(job: JobDetails, transitions: list[Transition], positions: dict[str, int], expected: JobStatus) -> None:
    """Сверить каждый выход из ожидания с сохранённым решением и фактическими шагами."""
    changes = [t for t in transitions if t.job_id == job.job_id]
    previous = JobStatus.QUEUED
    resumed = 0
    for change in changes:
        require(change.previous == previous and not previous.terminal, 'Broken transition chain')
        if previous == JobStatus.WAITING_EVENT and change.current == JobStatus.QUEUED:
            resumed += 1
        previous = change.current

    require(previous == job.status == expected, f'Unexpected final status {job.status}, expected {expected}')
    # У принятого события запись статуса и квитанции входит в одну транзакцию.
    # Для wrong_state статус неизменен, поэтому его можно восстановить по позиции события.
    for event in job.events:
        if event.outcome == EventOutcome.WRONG_STATE:
            preceding = [t.current for t in changes if t.position < positions[event.event_id]]
            observed = preceding[-1] if preceding else JobStatus.QUEUED
            require(observed == event.status and observed != JobStatus.WAITING_EVENT, 'Incorrect rejection')

    publications = [step for step in job.steps if step.name == StepName.PUBLISH]
    require(resumed == len(publications) == int(job.final_report is not None), 'Incorrect publication count')
    require(sum(step.attempts for step in publications) == int(expected == JobStatus.SUCCEEDED), 'Unexpected POST')


def run_trial(directory: Path, snapshots: Path, scenario: Scenario, trial: int) -> dict[str, object]:
    """Сверить журнал очереди, каждую доставку события и независимую базу получателя."""
    deliveries: list[Delivery] = []
    with (
        open_jobs(directory) as jobs,
        receiver(directory / 'public', deliveries) as url,
        httpx.Client(base_url=url, trust_env=False) as client,
    ):
        experiment = Trial(scenario, Stand(directory, snapshots, url), jobs, client)
        states = experiment.run(trial)
        transitions, positions = experiment.trace.timeline()
        incidents = StatusPageClient(client).incidents()['incidents']

    requests = sorted(experiment.trace.requests, key=lambda request: request.start_ns)
    events = {event.event_id: event for state in states for event in state.events}
    require(events == {r.receipt.event_id: r.receipt for r in requests}, 'Request and receipt logs differ')
    require(events.keys() == positions.keys(), 'Missing event position')
    for index, state in enumerate(states):
        verify(state, transitions, positions, scenario.expected if index == 0 else JobStatus.SUCCEEDED)

    # Одно успешное расследование должно дать ровно один POST и одну запись у получателя.
    published = [s.incident_id for s in states if s.status == JobStatus.SUCCEEDED]
    require([d.incident_id for d in deliveries] == published, 'Unexpected HTTP delivery')
    if not isinstance(incidents, list) or [item['incident_id'] for item in incidents] != published:
        raise RuntimeError('Unexpected public incidents')

    return {
        'scenario': scenario,
        'trial': trial,
        'jobs': [
            {
                'job_id': s.job_id,
                'created_at': s.created_at,
                'deadline': s.deadline,
                'status': s.status,
                'approval_id': s.approval_id,
                'incident_id': s.incident_id,
                'steps': [{'step': step.name, 'status': step.status, 'attempts': step.attempts} for step in s.steps],
            }
            for s in states
        ],
        'requests': [asdict(r) for r in requests],
        'events': [{'position': positions[key], **asdict(events[key])} for key in positions],
        'transitions': [asdict(t) for t in transitions],
        'deliveries': [asdict(d) for d in deliveries],
        'incidents': incidents,
        **experiment.details,
    }
