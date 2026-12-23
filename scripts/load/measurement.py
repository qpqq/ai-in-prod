"""Метрики очереди из сырых журналов без повторного запуска стенда."""

import csv
import json
from collections import defaultdict
from collections.abc import Iterable
from dataclasses import asdict
from itertools import pairwise
from pathlib import Path
from statistics import median, quantiles

from incident_investigator.schemas.capacity import Limits
from incident_investigator.schemas.execution import JobStatus
from incident_investigator.schemas.scheduling import SchedulingPolicy

from ..stand import require
from .chart import plot_durations, plot_load
from .series import TimeAxis, cohorts, occupancy
from .timeline import Point, samples, timeline
from .trace import Trace, read_traces
from .workload import Phase, Stage, schedule

type Row = dict[str, object]


def percentile(values: list[int]) -> float | None:
    """Вернуть p95 в миллисекундах с линейной интерполяцией внутри выборки."""
    if not values:
        return None
    if len(values) == 1:
        return values[0] / 1000
    return round(quantiles(values, n=20, method='inclusive')[-1] / 1000, 3)


def distribution(traces: list[Trace]) -> Row:
    """Считать задержки по завершённым заявкам, а отказы и истечения по всему входу."""
    done = [t for t in traces if t.succeeded]
    waits = [t.first_wait for t in done]
    return {
        'offered': len(traces),
        'full': sum(not t.steps for t in traces),
        'expired': sum(t.status == JobStatus.TIMED_OUT for t in traces),
        'unstarted': sum(bool(t.steps) and t.steps[0].start is None for t in traces),
        'n': len(done),
        'first_p50_ms': median(waits) / 1000 if waits else None,
        'first_p95_ms': percentile(waits),
        'first_max_ms': max(waits) / 1000 if waits else None,
        # От планового момента видна и задержка источника, и конкуренция за запись при приёме.
        'planned_to_start_p95_ms': percentile([t.steps[0].queued + t.first_wait - t.arrival.at_us for t in done]),
        'queue_p95_ms': percentile([t.queued for t in done]),
        'queue_max_ms': max(t.queued for t in done) / 1000 if done else None,
        'total_p95_ms': percentile([t.duration for t in done]),
    }


def groups(traces: list[Trace]) -> Iterable[Row]:
    """Доли по занятому времени и задержки по командам с разбивкой по классам."""
    work = sum(t.work for t in traces)
    buckets = defaultdict(list)
    for t in traces:
        for scenario in ('all', t.arrival.scenario):
            buckets[t.arrival.tenant, scenario].append(t)

    for (tenant, scenario), group in sorted(buckets.items()):
        busy = sum(t.work for t in group)
        yield {
            'tenant': tenant,
            'scenario': scenario,
            **distribution(group),
            'busy_s': busy / 1e6,
            'work_pct': round(100 * busy / work, 3) if work else None,
        }


def window(traces: list[Trace], points: list[Point], start: int, end: int) -> Row:
    """Отнести завершение к фазе фактической публикации, даже если подача была в предыдущей."""
    duration = end - start
    offered = [t for t in traces if start <= t.arrival.at_us < end]
    completed = sum(t.succeeded and start < t.steps[-1].end <= end for t in traces)
    lag = [t.sent - t.arrival.at_us for t in offered]
    last_publication = max((t.steps[-1].end for t in offered if t.succeeded), default=end)

    # Вклад каждого состояния пропорционален времени до следующего изменения.
    segments = [
        (p, min(q.at_us, end) - max(p.at_us, start))
        for p, q in pairwise(points)
        if p.at_us < end and q.at_us > start and p.at_us < q.at_us
    ]
    # Даже если первый шаг стартовал почти сразу, заявка могла снова попасть в очередь.
    ages = [p.oldest_us + max(0, start - p.at_us) + dt for p, dt in segments if p.queued]
    require(sum(dt for _, dt in segments) == duration, 'Incomplete timeline')
    return {
        'start_s': start / 1e6,
        'duration_s': duration / 1e6,
        'offered': len(offered),
        'lag_p95_ms': percentile(lag),
        'lag_max_ms': max(lag) / 1000,
        'full': sum(not t.steps for t in offered),
        'expired': sum(t.status == JobStatus.TIMED_OUT for t in offered),
        'completed': completed,
        'jobs_s': round(completed * 1e6 / duration, 4),
        'tail_s': max(0, last_publication - end) / 1e6,
        'peak_open': max(p.unfinished for p, _ in segments),
        'peak_queued': max(p.queued for p, _ in segments),
        'peak_active': max(p.active for p, _ in segments),
        'peak_tenant': max(p.tenant_peak for p, _ in segments),
        'mean_active': round(sum(p.active * dt for p, dt in segments) / duration, 4),
        'mean_queued': round(sum(p.queued * dt for p, dt in segments) / duration, 4),
        'queued_at_end': segments[-1][0].queued,
        'oldest_ms': max(ages, default=0) / 1000,
    }


def phases(traces: list[Trace], points: list[Point]) -> Iterable[Row]:
    """Замкнуть последнюю фазу после окончания потока и обработки всех принятых заявок."""
    starts = {}
    for trace in traces:
        starts.setdefault(trace.arrival.phase, trace.arrival.at_us)
    end = points[-1].at_us
    yield {'phase': 'all', **window(traces, points, 0, end)}
    if len(starts) == 1:
        return
    for phase, (left, right) in zip(starts, pairwise([*starts.values(), end]), strict=True):
        yield {'phase': phase, **window(traces, points, left, right)}


def write_csv(path: Path, rows: list[Row]) -> None:
    """Сохранить порядок столбцов, общий для всех прогонов."""
    with path.open('w', newline='') as file:
        writer = csv.DictWriter(file, fieldnames=list(rows[0]), lineterminator='\n')
        writer.writeheader()
        writer.writerows(rows)


def calculate(output: Path) -> None:
    """Проверить обе стороны каждой пары и объединить наблюдения без усреднения квантилей."""
    config = json.loads((output / 'config.json').read_text())
    limits = Limits(**config['limits'])
    stages = tuple(Stage(Phase(s['phase']), s['blocks'], s['rate']) for s in config['stages'])
    require(bool(config['seeds']), 'Missing seeds')
    series = []
    windows = []
    breakdown = []
    pooled = defaultdict(list)
    matched = defaultdict(list)
    for seed in config['seeds']:
        arrivals = schedule(seed, stages)
        saved = (output / f'{seed}-input.jsonl').read_text().splitlines()
        require([json.loads(line) for line in saved] == [asdict(a) for a in arrivals], 'Mismatched input stream')

        pair = {}
        for policy in SchedulingPolicy:
            traces = read_traces(output / f'{seed}-{policy}.jsonl', arrivals)
            pair[policy] = traces
            pooled[policy].extend(traces)
            tag = {'seed': seed, 'policy': policy}

            # Учитываем и паузу после последней подачи до конца заданного расписания.
            end = max(t.steps[-1].end if t.steps else t.reply for t in traces)
            end = max(end, arrivals[-1].at_us + round(1_000_000 / stages[-1].rate))
            points = timeline(traces, limits, end)
            sampled = samples(points)
            series.extend({**tag, **asdict(p)} for p in sampled)
            windows.extend({**tag, **row} for row in phases(traces, points))
            breakdown.extend({**tag, **row} for row in groups(traces))

        # Сравнение на пересечении устраняет различие в составе принятых заявок.
        for index in range(len(arrivals)):
            if all(rows[index].succeeded for rows in pair.values()):
                for policy, rows in pair.items():
                    matched[policy].append(rows[index])

    for policy in SchedulingPolicy:
        for label, rows in (('all', pooled[policy]), ('matched', matched[policy])):
            breakdown.extend({'seed': label, 'policy': policy, **row} for row in groups(rows))

    write_csv(output / 'timeline.csv', series)
    write_csv(output / 'phases.csv', windows)
    write_csv(output / 'groups.csv', breakdown)
    if any(s.phase == Phase.BURST for s in stages):
        axis = TimeAxis.from_arrivals(arrivals, stages[-1].rate)
        delays = {p: cohorts(rows, axis) for p, rows in pooled.items()}
        load = {p: occupancy(rows, axis, len(config['seeds'])) for p, rows in pooled.items()}

        # В CSV сохраняем ровно те точки, из которых собраны графики.
        write_csv(output / 'cohorts.csv', [{'policy': p, **asdict(c)} for p, rows in delays.items() for c in rows])
        write_csv(output / 'occupancy.csv', [{'policy': p, **asdict(c)} for p, rows in load.items() for c in rows])
        plot_durations(output / 'durations.svg', delays, axis)
        plot_load(output / 'load.svg', load, axis, limits)
    print(f'Checked {len(config["seeds"])} pairs in {output}')
