"""Подготовка кадров и безопасное включение записей в автономную страницу."""

import json
from pathlib import Path

import pytest
from scripts.demo import page


def test_replay_frames(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """На точной границе шаг покидает очередь, а отказ не занимает слот."""
    monkeypatch.setattr(page, 'RESULTS', tmp_path)
    root = tmp_path / 'load'
    root.mkdir()
    (root / '201-input.jsonl').write_text('{"tenant":"B"}\n{"tenant":"C"}\n')
    step = {'steps': [['read', 0, 100000, 200001]]}
    refused = {'steps': [], 'reply_us': 50000}
    (root / '201-fifo.jsonl').write_text(f'{json.dumps(step)}\n{json.dumps(refused)}\n')
    frames = page.frames('fifo')
    assert frames[0] == [0, 1, 0, 0, 0, 0, 0]
    assert frames[1] == frames[2] == [0, 0, 0, 0, 1, 0, 1]
    assert frames[3] == [0, 0, 0, 0, 0, 0, 1]


def test_demo_escapes_recorded_html(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    """Сохранённая строка модели не должна прерывать тег со встроенными данными."""
    monkeypatch.setattr(page, 'ASSETS', tmp_path)
    monkeypatch.setattr(page, 'recordings', lambda: {'sample': '</script><script>unexpected()'})
    for file in ('slides.js', 'payment.js', 'experiments.js', 'player.js', 'style.css'):
        (tmp_path / file).touch()
    (tmp_path / 'index.html').write_text('/* DATA */')
    result = page.render()
    assert '<script>' not in result
    assert not json.loads(result)['online']
