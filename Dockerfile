FROM python:3.15.3-slim
COPY --from=ghcr.io/astral-sh/uv:0.14.0 /uv /usr/local/bin/uv

WORKDIR /app
ENV UV_PYTHON_DOWNLOADS=never \
    PYTHONUNBUFFERED=1 \
    PATH="/app/.venv/bin:$PATH"

# Исходники меняются чаще зависимостей. Установку библиотек кэшируем отдельно.
COPY pyproject.toml uv.lock .python-version ./
RUN uv sync --locked --no-install-project

COPY src/ src/
RUN uv sync --locked

# Проверки и опыты со сбоями запускаются в том же окружении, что и CLI.
COPY scripts/check.sh scripts/check.sh
COPY scripts/recovery/ scripts/recovery/
COPY tests/ tests/
COPY scenarios/ scenarios/

# Готовим один и тот же снимок для всех процессов из этого образа.
RUN python -m incident_investigator.telemetry
CMD ["investigator", "check"]
