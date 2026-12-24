"""Проверки исхода и пересчёт длительностей без повторных обращений к модели."""

import csv
import json
from dataclasses import asdict
from itertools import pairwise
from pathlib import Path
from typing import Any

from incident_investigator.schemas.alert import Alert
from incident_investigator.schemas.execution import AttemptStatus, JobStatus, StepName
from incident_investigator.schemas.investigation import ModelMode

from ..stand import require
from .worker import Marker, Scenario


def verify(run: dict[str, Any]) -> None:
    """Сверить перезапуск, переходы и внешний эффект без предположений о маршруте модели."""
    case = Scenario(run['case'])
    trace, job = run['trace'], run['job']
    kinds = [m['kind'] for m in trace]
    steps = job['steps']
    require(kinds[0] == Marker.READY and kinds[-1] == Marker.TERMINAL, 'Incomplete trace')
    require(all(a['at_ns'] <= b['at_ns'] for a, b in pairwise(trace)), 'Invalid clock order')

    calls = [a for s in steps if s['name'] == StepName.INVESTIGATE for a in s['history']]
    require(len(calls) == kinds.count(Marker.CALL), 'Missing model call')
    require(all(a['mode'] == ModelMode.HTTP for a in calls), 'Unexpected model mode')
    require(kinds.count(Marker.SENT) >= kinds.count(Marker.REPLY), 'Unobserved HTTP transport')

    if case in (Scenario.BETWEEN, Scenario.DURING):
        require(run['before_restart'] is not None, 'Expected a worker restart')
        old = run['before_restart']['steps']
        require(old[:-1] == steps[: len(old) - 1], 'Committed progress changed')
        interrupted = steps[len(old) - 1]
        require(old[-1]['step_id'] == interrupted['step_id'], 'Interrupted step replaced')
        pos = kinds.index(Marker.KILL)
        require(kinds[pos + 1 : pos + 3] == [Marker.READY, Marker.CALL], 'No restart')
        require(trace[pos + 2]['reads'] == 1, 'First observation was lost')
        if case == Scenario.DURING:
            require(kinds[pos - 1] == Marker.SENT, 'No HTTP request before crash')
            first, retry = interrupted['history'][:2]
            require(first['status'] == AttemptStatus.EXPIRED, 'Interrupted call did not expire')
            on_time = first['lease_until'] <= first['finished_at'] < first['retry_at'] <= retry['started_at']
            require(on_time, 'Early retry')
        else:
            require(old[-1]['attempts'] == 0, 'Next step started before crash')

    # Маршрут может меняться, но для этих опытов нужен выход к согласованию либо отмене.
    require(len(job['events']) == 1, 'Expected one logical event')
    if case == Scenario.CANCEL:
        require(job['status'] == JobStatus.CANCELLED, 'Cancellation failed')
        require(
            kinds[-6:]
            == [Marker.SENT, Marker.CANCEL, Marker.CANCELLED, Marker.REPLY, Marker.DISCARDED, Marker.TERMINAL],
            'Missing late reply',
        )
        require(calls[-1]['status'] == AttemptStatus.CANCELLED, 'Wrong attempt state after cancellation')
        require(steps[-1]['result'] is None and not job['draft'], 'Cancelled result persisted')
        require(not run['deliveries'] and not run['incidents'], 'Unexpected publication')
        return

    require(job['status'] == JobStatus.SUCCEEDED, 'Investigation did not finish')
    require(kinds.count(Marker.DRAFT) == 1, 'Expected one draft')
    require(len(run['incidents']) == 1 and len(run['deliveries']) >= 1, 'Missing or duplicate publication')
    record = run['incidents'][0]
    require(record['incident_id'] == job['incident_id'], 'Receipt mismatch')
    require(all(record[key] == value for key, value in job['notice'].items()), 'Approved notice changed')
    key = job['final_report']['publication_key']
    require(all(d['key'] == key for d in run['deliveries']), 'Delivery key changed')


def measure(run: dict[str, Any]) -> dict[str, object]:
    """Отделить попытки от реально отправленных запросов и доступных счётчиков."""
    verify(run)
    trace, job = run['trace'], run['job']
    marks = {m['kind']: m['at_ns'] for m in trace}
    start = run['start_ns']
    restart_ms = resume_ms = cancel_ms = stop_ms = None
    if Marker.KILL in marks:
        # В словаре остаётся последняя готовность. Ищем первый вход в модель после неё.
        ready = marks[Marker.READY]
        call = next(m for m in trace if m['kind'] == Marker.CALL and m['at_ns'] >= ready)
        restart_ms = (ready - marks[Marker.KILL]) / 1e6
        resume_ms = (call['at_ns'] - ready) / 1e6
    if Marker.CANCEL in marks:
        cancel_ms = (marks[Marker.CANCELLED] - marks[Marker.CANCEL]) / 1e6
        stop_ms = (marks[Marker.DISCARDED] - marks[Marker.CANCEL]) / 1e6

    requests = [m['reads'] for m in trace if m['kind'] == Marker.SENT]
    usage = [m['usage'] or {} for m in trace if m['kind'] == Marker.REPLY]
    return {
        'dataset': job['alert']['dataset'],
        'case': run['case'],
        'status': job['status'],
        'elapsed_ms': (marks[Marker.TERMINAL] - start) / 1e6,
        'draft_ms': (marks[Marker.DRAFT] - start) / 1e6 if Marker.DRAFT in marks else None,
        'restart_ms': restart_ms,
        'resume_ms': resume_ms,
        'cancel_ms': cancel_ms,
        'stop_ms': stop_ms,
        'model_calls': sum(m['kind'] == Marker.CALL for m in trace),
        'sent': len(requests),
        # Каждое чтение добавляет одно наблюдение, даже при пустом ответе.
        'repeated_requests': len(requests) - len(set(requests)),
        'tool_calls': sum(s['attempts'] for s in job['steps'] if s['name'] == StepName.READ),
        'posts': len(run['deliveries']),
        'incidents': len(run['incidents']),
        'unknown_usage': len(requests) - sum('prompt_tokens' in u and 'completion_tokens' in u for u in usage),
        'known_input_tokens': sum(u.get('prompt_tokens', 0) for u in usage),
        'known_output_tokens': sum(u.get('completion_tokens', 0) for u in usage),
    }


def calculate(output: Path) -> None:
    """Проверить комплектность серии до записи итоговой таблицы."""
    config = json.loads((output / 'config.json').read_text())
    lines = (output / 'runs.jsonl').read_text().splitlines()
    require(len(lines) == len(config['schedule']), 'Incomplete series')
    rows = []
    for line, planned in zip(lines, config['schedule'], strict=True):
        run = json.loads(line)
        # В файле UTC может быть записан через Z, в состоянии заявки он нормализован до +00:00.
        alert = Alert.parse(planned['alert'])
        require(run['case'] == planned['case'] and run['job']['alert'] == asdict(alert), 'Wrong trial')
        decisions = (step for step in run['job']['steps'] if step['name'] == StepName.INVESTIGATE)
        for step in decisions:
            require(all(a['model'] == config['model'] for a in step['history']), 'Model changed during trial')

        rows.append({'trial': planned['trial'], **measure(run)})

    with (output / 'measurements.csv').open('w', newline='') as stream:
        writer = csv.DictWriter(stream, fieldnames=list(rows[0]), lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)
