"""Собрать исходные замеры для сравнения планировщиков."""

import argparse
import json
import platform
import sqlite3
from dataclasses import asdict
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory

from incident_investigator.schemas.scheduling import SchedulingPolicy
from incident_investigator.services.investigation.simulator import Simulator
from incident_investigator.telemetry.generator import DEFAULT_SEED, generate

from .measurement import calculate
from .trial import run_trial
from .workload import (
    CALIBRATION,
    CALIBRATION_SEED,
    DECISION_MS,
    LIMITS,
    LOAD,
    POLL_MS,
    REVIEW_MS,
    SEEDS,
    TIMEOUT_S,
    WORKERS,
    Stage,
    schedule,
)


def run_series(output: Path, seeds: tuple[int, ...], stages: tuple[Stage, ...]) -> None:
    """Создать один вход на пару прогонов, чередуя порядок политик между парами."""
    output.mkdir(parents=True, exist_ok=True)
    config = {
        'seeds': seeds,
        'stages': [asdict(stage) for stage in stages],
        'workers': WORKERS,
        'limits': asdict(LIMITS),
        'decision_ms': DECISION_MS,
        'review_ms': REVIEW_MS,
        'poll_ms': POLL_MS,
        'timeout_s': TIMEOUT_S,
        'telemetry_seed': DEFAULT_SEED,
        'model': Simulator.name,
        'mode': Simulator.mode,
        'os': platform.system(),
        'arch': platform.machine(),
        'python': platform.python_version(),
        'sqlite': sqlite3.sqlite_version,
        'sqlalchemy': version('sqlalchemy'),
        'httpx': version('httpx'),
    }
    (output / 'config.json').write_text(json.dumps(config, indent=2) + '\n')

    with TemporaryDirectory() as temp:
        snapshots = Path(temp) / 'snapshots'
        generate(snapshots, DEFAULT_SEED)

        for index, seed in enumerate(seeds):
            arrivals = schedule(seed, stages)
            stream = output / f'{seed}-input.jsonl'
            stream.write_text(''.join(json.dumps(asdict(item)) + '\n' for item in arrivals))

            policies = list(SchedulingPolicy)
            if index % 2:
                policies.reverse()
            for policy in policies:
                name = f'{seed}-{policy}'
                run_trial(Path(temp) / name, snapshots, policy, arrivals, output / f'{name}.jsonl')


def main() -> None:
    """Выбрать серию и каталог журналов."""
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=Path('var/load'))
    parser.add_argument('--calibrate', action='store_true')
    parser.add_argument('--recalculate', action='store_true', help='Check raw logs and rebuild CSV files')
    args = parser.parse_args()
    output = args.output / 'calibration' if args.calibrate else args.output
    if not args.recalculate:
        if args.calibrate:
            run_series(output, (CALIBRATION_SEED,), CALIBRATION)
        else:
            run_series(output, SEEDS, LOAD)
    calculate(output)


if __name__ == '__main__':
    main()
