"""Запустить одно расследование или серию через настроенный HTTP API модели."""

import argparse
import hashlib
import json
import os
from dataclasses import asdict
from pathlib import Path
from tempfile import TemporaryDirectory

from incident_investigator.http.chat import DEFAULT_OUTPUT_TOKENS, INSTRUCTIONS, MODEL_TIMEOUT_SECONDS
from incident_investigator.schemas.investigation import ModelMode
from incident_investigator.services.investigation.context import MAX_READS
from incident_investigator.services.jobs import DEFAULT_TIMEOUT_SECONDS
from incident_investigator.services.retry import DEFAULT_MAX_ATTEMPTS, RetryPolicy
from incident_investigator.telemetry.generator import DEFAULT_SEED, generate
from incident_investigator.worker import POLL_INTERVAL_SECONDS

from ..stand import environment, inputs
from .measurement import calculate, verify
from .trial import run_trial
from .worker import Scenario

UPLOAD = Path('scenarios/upload.json')
ALERTS = (Path('scenarios/payment.json'), UPLOAD, Path('scenarios/upload-alt.json'))
# У остальных опытов один и тот же алерт, поэтому меняется только точка вмешательства.
SUITE = [(path, Scenario.BASELINE) for path in ALERTS] + [
    (UPLOAD, case) for case in Scenario if case != Scenario.BASELINE
]


def run(output: Path, cases: list[tuple[Path, Scenario]], repeats: int) -> None:
    """Сохранить параметры и каждую попытку опыта до проверки ожидаемого исхода."""
    # В расписании чередуем прямой и обратный порядок. Не перезаписываем прежние прогоны.
    schedule = []
    for trial in range(1, repeats + 1):
        ordered = cases if trial % 2 else reversed(cases)
        schedule.extend((trial, alert, case) for alert, case in ordered)

    with TemporaryDirectory() as temp:
        snapshots = Path(temp) / 'snapshots'
        generate(snapshots)
        config = {
            'schedule': [
                {'trial': trial, 'alert': json.loads(alert.read_text()), 'case': case}
                for trial, alert, case in schedule
            ],
            'seed': DEFAULT_SEED,
            'inputs_sha256': inputs(snapshots, {alert for alert, _ in cases}),
            'instructions_sha256': hashlib.sha256(INSTRUCTIONS.encode()).hexdigest(),
            'mode': ModelMode.HTTP,
            'model': os.environ['INCIDENT_MODEL_NAME'],
            'reasoning_effort': os.getenv('INCIDENT_MODEL_REASONING_EFFORT') or None,
            'max_tokens': int(os.getenv('INCIDENT_MODEL_MAX_TOKENS', str(DEFAULT_OUTPUT_TOKENS))),
            'max_reads': MAX_READS,
            'model_timeout_s': MODEL_TIMEOUT_SECONDS,
            'timeout_s': DEFAULT_TIMEOUT_SECONDS,
            'max_attempts': DEFAULT_MAX_ATTEMPTS,
            'poll_s': POLL_INTERVAL_SECONDS,
            **asdict(RetryPolicy()),
            **environment(),
        }
        output.mkdir(parents=True, exist_ok=False)
        (output / 'config.json').write_text(json.dumps(config, indent=2, sort_keys=True) + '\n')

        for trial, alert, case in schedule:
            print(f'{trial} {alert.stem} {case}', flush=True)
            record = run_trial(snapshots, alert, case)
            with (output / 'runs.jsonl').open('a') as stream:
                print(json.dumps(record), file=stream)
            verify(record)

    calculate(output)


def main() -> None:
    """Без явного выбора опыта разрешить только просмотр справки."""
    parser = argparse.ArgumentParser(description=__doc__)
    mode = parser.add_mutually_exclusive_group(required=True)
    mode.add_argument('--case', choices=list(Scenario), type=Scenario)
    mode.add_argument('--suite', action='store_true', help='Run all six cases')
    mode.add_argument('--recalculate', action='store_true', help='Verify saved runs without calling the API')
    parser.add_argument('--alert', choices=[path.stem for path in ALERTS])
    parser.add_argument('--runs', type=int, default=1)
    parser.add_argument('--output', type=Path, required=True)
    args = parser.parse_args()
    if args.recalculate:
        calculate(args.output)
        return

    if args.alert and not args.case:
        parser.error('Use --alert with --case')
    if args.runs < 1:
        parser.error('Expected at least one run')
    if args.output.exists():
        parser.error('Select a new directory for the output')
    if not os.getenv('INCIDENT_MODEL_NAME') or not os.getenv('INCIDENT_MODEL_URL'):
        parser.error('Set INCIDENT_MODEL_URL and INCIDENT_MODEL_NAME for live requests')

    alert = Path(f'scenarios/{args.alert}.json') if args.alert else UPLOAD
    run(args.output, SUITE if args.suite else [(alert, args.case)], args.runs)


if __name__ == '__main__':
    main()
