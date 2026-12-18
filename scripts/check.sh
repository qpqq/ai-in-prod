#!/bin/sh
set -eu

# Синхронизируем окружение один раз для всех проверок.
uv sync --locked
uv run --no-sync ruff format --check .
uv run --no-sync ruff check .
uv run --no-sync ty check
uv run --no-sync pytest -q

# Тесты работают во временных каталогах. Здесь проверяем том самого сервиса.
uv run --no-sync investigator check
