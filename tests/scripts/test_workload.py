"""Проверки входного потока для обеих политик."""

from collections import Counter
from itertools import pairwise

from scripts.load.workload import CALIBRATION, LIMITS, LOAD, SEEDS, Phase, Scenario, schedule


def test_paired_input() -> None:
    """Seed меняет порядок без изменения времён подачи и смеси в каждой фазе."""
    first = schedule(SEEDS[0], LOAD)
    second = schedule(SEEDS[1], LOAD)
    assert first == schedule(SEEDS[0], LOAD)
    assert first != second
    assert [a.at_us for a in first] == [a.at_us for a in second]
    assert all(a.at_us < b.at_us for a, b in pairwise(first))

    # Порядок фаз и их границы одинаковы, даже если на всплеске будут отказы.
    assert first[80].phase == Phase.BURST
    assert first[80].at_us == 13_333_333
    assert first[320].phase == Phase.RECOVERY
    assert first[320].at_us == 21_333_333
    for stage in LOAD:
        counts = Counter((a.tenant, a.scenario) for a in first if a.phase == stage.phase)
        for scenario in Scenario:
            assert counts['A', scenario] == 14 * stage.blocks
            assert counts['B', scenario] == counts['C', scenario] == 3 * stage.blocks


def test_calibration_size() -> None:
    """Пакет калибровки не должен измерять скорость отказов при переполнении."""
    assert len(schedule(1, CALIBRATION)) <= LIMITS.max_jobs
