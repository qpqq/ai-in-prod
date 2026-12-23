"""Учёт физических слотов воркеров на одном хосте."""

import fcntl
from collections import Counter
from contextlib import ExitStack
from pathlib import Path

from incident_investigator.schemas.capacity import Limits


class SlotPool:
    """Один файл на слот в общем каталоге очереди. Живой владелец удерживает flock."""

    def __init__(self, directory: Path, limits: Limits) -> None:
        """Под блокировкой SQLite найти свободный слот и подсчитать занятые по командам."""
        self.limits = limits
        self.busy: Counter[str] = Counter()
        self.free: Path | None = None

        # Файлы создаются по одному, без пропусков. Освобождение слота закрывает
        # дескриптор, сам файл остаётся для повторного использования.
        for index in range(limits.max_running):
            path = directory / '.slots' / f'{index}.lock'
            if not path.exists():
                self.free = self.free or path
                break

            with path.open('r+b') as file:
                try:
                    fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError:
                    # До конца BEGIN IMMEDIATE никто не может сменить владельца.
                    self.busy[file.read().decode()] += 1
                else:
                    # После гибели процесса ОС снимает блокировку. Старое имя в файле не учитываем.
                    self.free = self.free or path

    @property
    def saturated(self) -> list[str]:
        """Команды, которые уже заняли все положенные им слоты."""
        return [tenant for tenant, count in self.busy.items() if count >= self.limits.per_tenant]

    def assign(self, tenant_id: str, locks: ExitStack) -> None:
        """Записать владельца до коммита выдачи и удержать слот на всё время операции."""
        if self.free is None:
            raise RuntimeError('No execution slot available')

        self.free.parent.mkdir(exist_ok=True)
        file = locks.enter_context(self.free.open('a+b'))
        fcntl.flock(file, fcntl.LOCK_EX | fcntl.LOCK_NB)
        file.truncate(0)
        file.write(tenant_id.encode())
        file.flush()
