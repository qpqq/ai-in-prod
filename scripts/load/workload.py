"""Расписание входного потока не зависит от скорости обработки очереди."""

from dataclasses import dataclass
from enum import StrEnum
from random import Random

from incident_investigator.schemas.capacity import Limits

LIMITS = Limits(max_jobs=100, max_running=4, per_tenant=3)
WORKERS = 4
TIMEOUT_S = 90
REVIEW_MS = 30
POLL_MS = 15
CALIBRATION_SEED = 101
# При чередовании порядка каждая политика дважды стартует первой.
SEEDS = (201, 202, 203, 204)


class Scenario(StrEnum):
    """Имена входных файлов из scenarios/."""

    SHORT = 'upload'
    LONG = 'payment'


DECISION_MS = {Scenario.SHORT: 5, Scenario.LONG: 50}


class Phase(StrEnum):
    """Границы фаз задаёт источник заявок, даже если очередь ещё не опустела."""

    CALIBRATION = 'calibration'
    STEADY = 'steady'
    BURST = 'burst'
    RECOVERY = 'recovery'


@dataclass(frozen=True)
class Stage:
    """Число перемешанных блоков и интенсивность в заявках в секунду."""

    phase: Phase
    blocks: int
    rate: int


@dataclass(frozen=True)
class Arrival:
    """Плановая подача относительно начала прогона, время в микросекундах."""

    at_us: int
    phase: Phase
    tenant: str
    scenario: Scenario


# В каждом блоке одинаковая доля коротких и длинных задач у каждой команды.
MIX = {'A': 14, 'B': 3, 'C': 3}
BLOCK = [(tenant, scenario) for tenant, count in MIX.items() for scenario in Scenario for _ in range(count)]
# Весь калибровочный пакет помещается в очередь даже без единого завершения.
CALIBRATION = (Stage(Phase.CALIBRATION, 2, 80),)
# На стенде пакет из 80 заявок давал 11–12 завершений/с. Оставляем время на разбор очереди после пика.
LOAD = (Stage(Phase.STEADY, 2, 6), Stage(Phase.BURST, 6, 30), Stage(Phase.RECOVERY, 4, 6))


def schedule(seed: int, stages: tuple[Stage, ...]) -> list[Arrival]:
    """Перемешать задания внутри блоков, сохранив смесь и интервалы между подачами."""
    random = Random(seed)
    arrivals = []
    offset = 0

    for stage in stages:
        for block in range(stage.blocks):
            for index, (tenant, scenario) in enumerate(random.sample(BLOCK, len(BLOCK))):
                position = block * len(BLOCK) + index
                at = offset + round(position * 1_000_000 / stage.rate)
                arrivals.append(Arrival(at, stage.phase, tenant, scenario))

        offset += round(len(BLOCK) * stage.blocks * 1_000_000 / stage.rate)

    return arrivals
