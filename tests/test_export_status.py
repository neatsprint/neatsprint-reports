from __future__ import annotations

import json
from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import uuid4

import pytest
from neatsprint_lib.errors import ApiError

from neatsprint_reports.api import router


class _Session:
    def __init__(self, job: SimpleNamespace | None) -> None:
        self.job = job

    async def get(self, model: object, identifier: object) -> SimpleNamespace | None:
        return self.job


def _job() -> SimpleNamespace:
    return SimpleNamespace(
        id=uuid4(),
        tenant_id=uuid4(),
        user_id=uuid4(),
        report="time",
        format="csv",
        status="COMPLETED",
        error=None,
        created_at=datetime(2026, 12, 20, 9, 0, tzinfo=UTC),
        completed_at=datetime(2026, 12, 20, 9, 1, tzinfo=UTC),
    )


async def test_read_export_returns_the_job_for_its_owner() -> None:
    job = _job()
    principal = SimpleNamespace(tenant_id=job.tenant_id, user_id=job.user_id)
    request = SimpleNamespace(state=SimpleNamespace(request_id="req-1"))
    response = await router.read_export(
        job.id,  # type: ignore[arg-type]
        principal,  # type: ignore[arg-type]
        request,  # type: ignore[arg-type]
        _Session(job),  # type: ignore[arg-type]
    )
    data = json.loads(response.body)["data"]
    assert data["id"] == str(job.id)
    assert data["status"] == "COMPLETED"
    assert data["report"] == "time"


async def test_read_export_hides_another_users_or_tenants_job() -> None:
    job = _job()
    for tenant_id, user_id in ((uuid4(), job.user_id), (job.tenant_id, uuid4())):
        principal = SimpleNamespace(tenant_id=tenant_id, user_id=user_id)
        request = SimpleNamespace(state=SimpleNamespace(request_id="req-1"))
        with pytest.raises(ApiError) as error:
            await router.read_export(
                job.id,  # type: ignore[arg-type]
                principal,  # type: ignore[arg-type]
                request,  # type: ignore[arg-type]
                _Session(job),  # type: ignore[arg-type]
            )
        assert error.value.status == 404
        assert error.value.code == "not_found"
