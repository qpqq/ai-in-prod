"""Контракт получателя публичного уведомления."""

from dataclasses import asdict

import pytest

from incident_investigator.schemas.enums import Component, IncidentStatus
from incident_investigator.schemas.notice import Notice


def test_receiver_never_rewrites_approved_notice() -> None:
    """Получатель отклоняет испорченное сообщение без подстановки шаблона."""
    notice = Notice(Component.FILE_UPLOADS, IncidentStatus.INVESTIGATING, 'Upload errors', 'Some file uploads fail.')
    assert Notice.parse(asdict(notice)) == notice

    with pytest.raises(ValueError):
        Notice.parse(asdict(notice) | {'message': 'Deployment a81f2c9 failed.'})
