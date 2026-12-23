"""Проверка расчётов на коротких историях с известными интервалами."""

from itertools import pairwise
from pathlib import Path
from xml.etree import ElementTree

import pytest
from scripts.load.chart import COLORS, plot_durations, plot_load
from scripts.load.measurement import distribution, groups, percentile, window
from scripts.load.series import Cohort, TimeAxis, cohorts, occupancy
from scripts.load.timeline import samples, timeline
from scripts.load.trace import Span, Trace
from scripts.load.workload import LOAD, Arrival, Phase, Scenario, schedule

from incident_investigator.schemas.capacity import Limits
from incident_investigator.schemas.execution import JobStatus
from incident_investigator.schemas.scheduling import SchedulingPolicy


def completed(tenant: str) -> Trace:
    """Первый старт через 100 мс, затем 200 мс согласования и ещё 300 мс в очереди."""
    return Trace(
        Arrival(0, Phase.STEADY, tenant, Scenario.SHORT),
        0,
        10,
        JobStatus.SUCCEEDED,
        [
            Span('prepare', 0, 100_000, 100_000),
            Span('investigate', 100_000, 100_000, 150_000),
            Span('read', 150_000, 150_000, 160_000),
            Span('investigate', 160_000, 160_000, 200_000),
            Span('read', 200_000, 200_000, 210_000),
            Span('investigate', 210_000, 210_000, 300_000),
            Span('publish', 500_000, 800_000, 900_000),
        ],
    )


def test_review_and_queue_age() -> None:
    """Возраст отсчитывается от приёма, а сумма ожиданий исключает паузу инженера."""
    job = completed('A')
    job.validate()
    assert job.first_wait == 100_000
    assert job.queued == 400_000
    assert job.work == 300_000

    points = timeline([job], Limits(), 1_000_000)
    rows = samples(points)
    assert rows[1].active == 1
    assert rows[2].oldest_us == 500_000
    assert rows[-1].unfinished == rows[-1].active == rows[-1].queued == 0

    review = next(p for p in points if p.at_us == 300_000)
    assert (review.unfinished, review.queued, review.active) == (1, 0, 0)
    metrics = window([job], points, 0, 1_000_000)
    assert metrics['mean_active'] == 0.3
    assert metrics['mean_queued'] == 0.4
    assert metrics['oldest_ms'] == 800


def test_rejections_do_not_lower_percentiles() -> None:
    """Отказ в приёме и дедлайн до первого старта не добавляют нулей в распределение."""
    job = completed('A')
    full = Trace(job.arrival, 0, 10, 'queue_full', [])
    expired = Trace(job.arrival, 0, 10, JobStatus.TIMED_OUT, [Span('prepare', 1, None, 1000)])
    full.validate()
    expired.validate()

    values = distribution([job, full, expired])
    assert values['n'] == values['unstarted'] == values['full'] == values['expired'] == 1
    assert values['first_p95_ms'] == 100
    assert percentile([]) is None
    assert percentile([0, 100_000]) == 95


def test_peaks_between_samples() -> None:
    """Короткое превышение квоты должно быть видно даже без точки графика внутри него."""
    jobs = [completed('A'), completed('A'), completed('B')]
    with pytest.raises(RuntimeError, match='Execution cap'):
        timeline(jobs, Limits(per_tenant=1), 1_000_000)
    with pytest.raises(RuntimeError, match='Execution cap'):
        timeline(jobs, Limits(max_running=2, per_tenant=2), 1_000_000)
    with pytest.raises(RuntimeError, match='Admission cap'):
        timeline(jobs, Limits(max_jobs=2), 1_000_000)

    rows = [r for r in groups(jobs) if r['scenario'] == 'all']
    assert [r['work_pct'] for r in rows] == [66.667, 33.333]


def test_slot_occupancy() -> None:
    """Разделить переходящий шаг по секундам и учесть повтор, в котором слот свободен."""
    axis = TimeAxis(burst=500_000, recovery=1_500_000, end=2_000_000)
    job = Trace(
        Arrival(0, Phase.STEADY, 'C', Scenario.SHORT),
        0,
        10,
        JobStatus.TIMED_OUT,
        [Span('prepare', 0, 750_000, 1_500_000), Span('investigate', 1_500_000, None, 2_500_000)],
    )
    rows = occupancy([completed('A'), job], axis, repeats=2)
    first, last = [r for r in rows if r.tenant == 'C']

    # В первой секунде присутствуют ещё 400 мс очереди и 300 мс исполнения команды A.
    assert sum(r.queued for r in rows if r.start_us == 0) == 0.575
    assert sum(r.active for r in rows if r.start_us == 0) == 0.275
    assert first.queued == 0.375
    assert first.active == 0.125
    assert last.queued == last.active == 0.25
    assert all(r.queued == r.active == 0 for r in rows if r.tenant == 'B')


def test_arrival_windows() -> None:
    """Ни одна группа не смешивает заявки до и после изменения интенсивности."""
    arrivals = schedule(201, LOAD)
    axis = TimeAxis.from_arrivals(arrivals, LOAD[-1].rate)
    edges = axis.boundaries()
    assert edges[5] == axis.burst
    assert edges[8] == axis.recovery
    assert edges[-1] == 48_000_000

    # Округление микросекунд на границах не должно сдвигать подачу в соседнее окно.
    sizes = [sum(a.at_us < edge for a in arrivals) for edge in edges]
    assert [b - a for a, b in pairwise(sizes)] == [16] * 5 + [80] * 3 + [16] * 10


def test_latency_charts(tmp_path: Path) -> None:
    """Отнести завершение к группе подачи, пропустить отказы и сохранить разрывы."""
    job = completed('B')
    full = Trace(job.arrival, 0, 10, 'queue_full', [])
    axis = TimeAxis(burst=500_000, recovery=2_000_000, end=3_000_000)
    delays = cohorts([job, full], axis)
    team = [r for r in delays if r.tenant == 'B']
    assert team[0].offered == 2 and team[0].n == 1
    assert team[0].total_s == 0.9
    assert all(r.total_s is None for r in team[1:])

    load = occupancy([job, full], axis, repeats=1)
    plot_durations(tmp_path / 'durations.svg', {p: delays for p in SchedulingPolicy}, axis)
    plot_load(tmp_path / 'load.svg', {p: load for p in SchedulingPolicy}, axis, Limits())

    # Один интервал команды B даёт по одному столбцу в каждом режиме.
    for path, count in [('durations.svg', 2), ('load.svg', 4)]:
        chart = ElementTree.parse(tmp_path / path)
        bars = [r for r in chart.findall('.//{*}rect') if r.get('fill') == COLORS['B']]
        assert len(bars) == count + 1  # Один цветовой образец в общей легенде.
        assert sum(t.text == 'Всплеск' for t in chart.findall('.//{*}text')) == count


def test_burst_average(tmp_path: Path) -> None:
    """Усреднить заявки за весь всплеск, когда в двух интервалах разное число публикаций."""
    axis = TimeAxis(burst=1_000_000, recovery=4_000_000, end=5_000_000)
    rows = [
        Cohort(0, 1_000_000, 'C', 9, 9, 0.1),
        Cohort(1_000_000, 2_000_000, 'C', 4, 3, 0.5),
        Cohort(2_000_000, 3_000_000, 'C', 4, 0, None),
        Cohort(3_000_000, 4_000_000, 'C', 4, 1, 2.5),
        Cohort(4_000_000, 5_000_000, 'C', 2, 2, 3.5),
    ]

    path = tmp_path / 'durations.svg'
    plot_durations(path, {p: rows for p in SchedulingPolicy}, axis)
    chart = ElementTree.parse(path)
    assert sum('1,00 с' in (t.text or '') for t in chart.findall('.//{*}text')) == 2

    # За интервал без публикаций столбца нет, всего по четыре на политику и образец в легенде.
    bars = [r for r in chart.findall('.//{*}rect') if r.get('fill') == COLORS['C']]
    assert len(bars) == 9
