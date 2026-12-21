"""Воспроизвести доставку событий на чистых очередях и сохранить исходные журналы."""

import argparse
import json
import platform
import sqlite3
from importlib.metadata import version
from pathlib import Path
from tempfile import TemporaryDirectory

from incident_investigator.services.investigation.simulator import Simulator
from incident_investigator.telemetry.generator import DEFAULT_SEED, generate

from .concurrency import REMAINING_CALL_SECONDS
from .measurement import calculate
from .scenarios import ALERT, SHORT_TIMEOUT, TIMEOUT, Scenario, run_trial


def main() -> None:
    """Запустить целые серии и записать результаты только после проверки всех опытов."""
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group()
    mode.add_argument('--runs', type=int, default=1)
    mode.add_argument('--recalculate', action='store_true', help='Read existing logs from the output directory')
    parser.add_argument('--output', type=Path, default=Path('var/lifecycle'))
    args = parser.parse_args()
    if args.recalculate:
        calculate(args.output)
        return
    if args.runs < 1:
        parser.error('Expected at least one run')

    config = {
        'runs': args.runs,
        'scenarios': list(Scenario),
        'alert': str(ALERT),
        'seed': DEFAULT_SEED,
        'mode': Simulator.mode,
        'model': Simulator.name,
        'timeout_s': TIMEOUT,
        'short_timeout_s': SHORT_TIMEOUT,
        'remaining_call_s': REMAINING_CALL_SECONDS,
        'os': platform.system(),
        'arch': platform.machine(),
        'python': platform.python_version(),
        'sqlite': sqlite3.sqlite_version,
        'sqlalchemy': version('sqlalchemy'),
        'httpx': version('httpx'),
    }

    # Общие входные файлы доступны всем процессам. Очереди и получатели изолированы.
    logs = []
    with TemporaryDirectory() as temp:
        snapshots = Path(temp) / 'snapshots'
        generate(snapshots, DEFAULT_SEED)
        for trial in range(1, args.runs + 1):
            for scenario in Scenario:
                directory = Path(temp) / f'{trial}-{scenario}'
                raw = run_trial(directory, snapshots, scenario, trial)
                print(f'{trial} {scenario}: OK', flush=True)
                logs.append(json.dumps(raw, ensure_ascii=False))

    output: Path = args.output
    output.mkdir(parents=True, exist_ok=True)
    (output / 'config.json').write_text(json.dumps(config, indent=2) + '\n')
    (output / 'runs.jsonl').write_text('\n'.join(logs) + '\n')
    calculate(output)


if __name__ == '__main__':
    main()
