"""Сверка журнала вызовов, сохранённых попыток и независимого результата доставки."""

from dataclasses import asdict, dataclass
from http import HTTPStatus
from itertools import pairwise

from incident_investigator.schemas.execution import AttemptStatus, JobStatus, StepName
from incident_investigator.schemas.investigation import Action
from incident_investigator.schemas.jobs import JobDetails

from .stand import MAX_ATTEMPTS, POLICY, Delivery, Marker, Scenario


@dataclass(frozen=True)
class Mark:
    """Момент фактического вызова или смены процесса по общим монотонным часам."""

    at_ns: int
    pid: int
    kind: str
    reads: int | None = None
    action: str | None = None


@dataclass(frozen=True)
class Measurement:
    """Одна строка CSV. Повторы считаем по обращениям, а не по числу сохранённых ответов."""

    scenario: Scenario
    trial: int
    status: JobStatus
    elapsed_ms: float
    restart_ms: float | None
    resume_ms: float | None
    model_calls: int
    model_repeats: int
    tool_calls: int
    tool_repeats: int
    posts: int
    incidents: int
    duplicates: int


def require(condition: bool, message: str) -> None:
    """Прервать опыт при нарушении гарантии даже при запуске Python с оптимизацией."""
    if not condition:
        raise RuntimeError(message)


def verify_attempts(job: JobDetails, scenario: Scenario) -> None:
    """Проверить паузы и убедиться, что повторялся только прерванный шаг."""
    expected = {
        Scenario.DURING: [AttemptStatus.EXPIRED, AttemptStatus.SUCCEEDED],
        Scenario.TRANSIENT: [AttemptStatus.FAILED] * MAX_ATTEMPTS,
        Scenario.PERMANENT: [AttemptStatus.FAILED],
    }
    # Для upload второе решение идёт сразу после prepare, первого решения и чтения логов.
    decision = job.steps[3]
    require(decision.name == StepName.INVESTIGATE, 'Unexpected recovery point')
    for step in job.steps:
        statuses = [AttemptStatus.SUCCEEDED]
        if step == decision:
            statuses = expected.get(scenario, statuses)
        elif step.name == StepName.PUBLISH and scenario == Scenario.LOST_ACK:
            statuses = [AttemptStatus.FAILED, AttemptStatus.SUCCEEDED]

        require([a.status for a in step.history] == statuses, f'Unexpected attempts for step {step.step_id}')
        for previous, current in pairwise(step.history):
            if previous.finished_at is None:
                raise RuntimeError('Unfinished previous attempt')
            due = previous.finished_at + POLICY.delay(previous.number)
            require(previous.retry_at == due and current.started_at >= due, 'Incorrect retry delay')
            if previous.status == AttemptStatus.EXPIRED:
                require(
                    previous.lease_until is not None and previous.finished_at >= previous.lease_until, 'Early expiry'
                )

    if job.status == JobStatus.FAILED:
        error = str((decision.result or {}).get('error'))
        reason = 'Attempt limit reached' if scenario == Scenario.TRANSIENT else 'Simulated permanent failure'
        require(reason in error, 'Missing terminal failure reason')


def measure(
    scenario: Scenario,
    trial: int,
    start_ns: int,
    trace: list[Mark],
    job: JobDetails,
    deliveries: list[Delivery],
    incidents: list[dict[str, object]],
) -> Measurement:
    """Сопоставить вызовы с ожидаемым маршрутом и измерить границы отказа."""
    failed = scenario in (Scenario.TRANSIENT, Scenario.PERMANENT)
    restarted = scenario in (Scenario.BETWEEN, Scenario.DURING)
    require(job.status == (JobStatus.FAILED if failed else JobStatus.SUCCEEDED), 'Wrong terminal status')
    verify_attempts(job, scenario)

    # Число уже полученных наблюдений однозначно задаёт решение симулятора на этом алерте.
    model = [m.reads for m in trace if m.kind == Marker.MODEL]
    tools = [m.action for m in trace if m.kind == Marker.TOOL]
    repeats = {Scenario.DURING: 1, Scenario.TRANSIENT: MAX_ATTEMPTS - 1}.get(scenario, 0)
    require(model == [0] + [1] * (1 + repeats) + ([] if failed else [2]), 'Unexpected model calls')
    require(tools == ([Action.LOGS] if failed else [Action.LOGS, Action.METRICS]), 'Unexpected tool calls')

    # 201 без подтверждения означает запись в БД получателя. Повтор возвращает 200.
    expected = [] if failed else [(HTTPStatus.CREATED, False)]
    if scenario == Scenario.LOST_ACK:
        expected = [(HTTPStatus.CREATED, True), (HTTPStatus.OK, False)]
    require([(d.status, d.dropped) for d in deliveries] == expected, 'Unexpected HTTP registrations')
    require(len(incidents) == int(not failed), 'Unexpected public incident count')
    if not failed:
        if job.notice is None or job.incident_id is None:
            raise RuntimeError('Missing approved notice or receipt')
        require(incidents[0]['incident_id'] == job.incident_id, 'Wrong incident ID')
        require(all(incidents[0][k] == v for k, v in asdict(job.notice).items()), 'Different public text')
        key = (job.final_report or {}).get('publication_key')
        require(all(d.key == key and d.incident_id == job.incident_id for d in deliveries), 'Delivery mismatch')

    ready = [m.at_ns for m in trace if m.kind == Marker.READY]
    require(len(ready) == 1 + int(restarted) and trace[-1].kind == Marker.TERMINAL, 'Incomplete worker trace')
    restart_ms = resume_ms = None
    if restarted:
        killed = next(m.at_ns for m in trace if m.kind == Marker.KILL)
        resumed = next(m.at_ns for m in trace if m.kind == Marker.MODEL and m.at_ns >= ready[1])
        restart_ms = (ready[1] - killed) / 1e6
        resume_ms = (resumed - ready[1]) / 1e6

    return Measurement(
        scenario=scenario,
        trial=trial,
        status=job.status,
        elapsed_ms=(trace[-1].at_ns - start_ns) / 1e6,
        restart_ms=restart_ms,
        resume_ms=resume_ms,
        model_calls=len(model),
        model_repeats=len(model) - len(set(model)),
        tool_calls=len(tools),
        tool_repeats=len(tools) - len(set(tools)),
        posts=len(deliveries),
        incidents=len(incidents),
        duplicates=max(0, len(incidents) - 1),
    )
