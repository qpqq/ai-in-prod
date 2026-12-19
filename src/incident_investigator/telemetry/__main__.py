"""Создание двух независимых наборов телеметрии для демонстрации."""

from argparse import ArgumentParser
from pathlib import Path

from .generator import DEFAULT_OUTPUT, DEFAULT_SEED, generate


def main() -> None:
    """Разобрать параметры генерации и вывести расположение готовых данных."""
    parser = ArgumentParser(description=__doc__)
    parser.add_argument('--output', type=Path, default=DEFAULT_OUTPUT)
    parser.add_argument('--seed', type=int, default=DEFAULT_SEED)
    args = parser.parse_args()

    try:
        generate(args.output, args.seed)
    except OSError as exc:
        parser.error(str(exc))

    print(f'Snapshots written to {args.output} (seed={args.seed})')


if __name__ == '__main__':
    main()
