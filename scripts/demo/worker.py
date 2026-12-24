"""Отдельный процесс для демонстрации. Обычный воркер и его правила не меняются."""

import os
import time
from pathlib import Path
from uuid import uuid4

from incident_investigator.bootstrap import open_jobs, open_worker
from incident_investigator.http.chat import ChatModel
from incident_investigator.schemas.execution import StepName
from incident_investigator.schemas.investigation import ModelMode
from incident_investigator.services.retry import RetryPolicy


def run() -> None:
    """Обработать очередь до согласования либо выполнить одну попытку публикации."""
    root = Path(os.environ['INCIDENT_DATA_DIR'])
    mode = ModelMode(os.environ['DEMO_MODE'])
    wait_after_read = os.environ.get('DEMO_ACTION') == 'pause'
    single = os.environ.get('DEMO_ACTION') == 'publish'

    # Каждый новый процесс читает профиль показа при запуске, даже если сервер уже работает.
    if mode == ModelMode.HTTP:
        os.environ.update(
            INCIDENT_MODEL_NAME='deepseek-v4-flash-0731:free',
            INCIDENT_MODEL_URL='https://plusvibeapi.ru/v1/chat/completions',
            INCIDENT_MODEL_REASONING_EFFORT='none',
        )

    def observe(event: dict[str, object]) -> None:
        """Дать ведущему время остановить процесс точно между двумя транзакциями."""
        if wait_after_read and event.get('step') == StepName.READ:
            (root / 'checkpoint').touch()
            # Родитель останавливает только этого потомка. При потере соединения демонстрация сама завершится.
            time.sleep(600)
            raise SystemExit(1)

    with open_jobs(root) as jobs, open_worker(jobs, mode, RetryPolicy()) as worker:
        model = worker.investigation.model
        if isinstance(model, ChatModel):
            # Уникальный префикс между показами, общий внутри одного расследования.
            model.instructions = f'Investigation reference {uuid4().hex}.\n{model.instructions}'
            model.client.headers['Cache-Control'] = 'no-cache, no-store'

        worker.run(once=single, drain=not single, emit=observe)


if __name__ == '__main__':
    run()
