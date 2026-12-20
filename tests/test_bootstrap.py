"""Настройка HTTP-воркера без сети и доступа к ключам разработчика."""

from pathlib import Path

import pytest

from incident_investigator.bootstrap import open_jobs, open_worker
from incident_investigator.http.chat import ChatModel
from incident_investigator.schemas.investigation import ModelMode
from incident_investigator.services.jobs import JobError
from incident_investigator.services.retry import RetryPolicy


@pytest.fixture
def model_env(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> Path:
    """Изолировать процесс от локальных параметров подключения и подготовить тестовый ключ."""
    monkeypatch.delenv('INCIDENT_MODEL_KEY', raising=False)
    monkeypatch.delenv('INCIDENT_STATUS_URL', raising=False)
    monkeypatch.setenv('INCIDENT_SNAPSHOTS', str(tmp_path))
    monkeypatch.setenv('INCIDENT_MODEL_URL', 'https://example.invalid/v1/chat/completions')
    monkeypatch.setenv('INCIDENT_MODEL_NAME', 'fixture')
    monkeypatch.setenv('INCIDENT_MODEL_REASONING_EFFORT', 'none')
    monkeypatch.setenv('INCIDENT_MODEL_MAX_TOKENS', '1024')

    path = tmp_path / 'token'
    path.write_text('fixture-token\n')
    monkeypatch.setenv('INCIDENT_MODEL_KEY_FILE', str(path))
    return path


def test_http_settings(tmp_path: Path, model_env: Path) -> None:
    """Прочитать файл без завершающего перевода строки и передать параметры клиенту."""
    with open_jobs(tmp_path) as jobs, open_worker(jobs, ModelMode.HTTP, RetryPolicy()) as worker:
        assert isinstance(worker.investigation.model, ChatModel)
        assert worker.investigation.model.client.headers['Authorization'] == 'Bearer fixture-token'
        assert worker.investigation.model.reasoning_effort == 'none'
        assert worker.investigation.model.max_tokens == 1024


@pytest.mark.parametrize('bad_token', ['', 'first\nsecond', 'bad value'])
def test_invalid_key(tmp_path: Path, model_env: Path, bad_token: str) -> None:
    """Повреждённый ключ не должен попасть в сообщение об ошибке."""
    model_env.write_text(bad_token)

    with (
        open_jobs(tmp_path) as jobs,
        pytest.raises(JobError, match=r'^Invalid model key$'),
        open_worker(jobs, ModelMode.HTTP, RetryPolicy()),
    ):
        pytest.fail('Unexpected HTTP client')


@pytest.mark.parametrize(
    ('name', 'value', 'error'),
    [
        ('INCIDENT_MODEL_KEY', 'another-token', 'either'),
        ('INCIDENT_MODEL_MAX_TOKENS', '2049', 'between'),
        ('INCIDENT_MODEL_MAX_TOKENS', '0', 'between'),
        ('INCIDENT_MODEL_URL', 'http://example.invalid', 'HTTPS'),
    ],
)
def test_invalid_http_settings(
    tmp_path: Path,
    model_env: Path,
    monkeypatch: pytest.MonkeyPatch,
    name: str,
    value: str,
    error: str,
) -> None:
    """Проверить настройки до первого обращения к удалённому серверу."""
    monkeypatch.setenv(name, value)

    with (
        open_jobs(tmp_path) as jobs,
        pytest.raises(JobError, match=error),
        open_worker(jobs, ModelMode.HTTP, RetryPolicy()),
    ):
        pytest.fail('Unexpected HTTP client')


def test_simulation_ignores_credentials(tmp_path: Path, model_env: Path) -> None:
    """Симуляция работает даже при недоступном файле ключа."""
    model_env.unlink()

    with open_jobs(tmp_path) as jobs, open_worker(jobs, ModelMode.SIMULATED, RetryPolicy()) as worker:
        assert worker.investigation.model.mode == ModelMode.SIMULATED
        assert worker.execution is worker.investigation.execution
        assert worker.execution is worker.publication.execution
