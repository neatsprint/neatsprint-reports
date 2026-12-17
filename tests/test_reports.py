from __future__ import annotations

import asyncio
import json
from datetime import UTC, date, datetime
from uuid import uuid4

from neatsprint_reports.api.router import _range
from neatsprint_reports.db.models import (
    ReportItemFact,
    ReportProcessedEvent,
    ReportTimeFact,
)
from neatsprint_reports.services import cache
from neatsprint_reports.services.projector import handle_event


class _FakeSession:
    def __init__(self, processed: object | None = None) -> None:
        self.processed = processed
        self.merged: list[object] = []
        self.added: list[object] = []
        self.deleted: list[object] = []
        self.committed = False

    async def get(self, model: object, key: object) -> object | None:
        return self.processed

    async def merge(self, instance: object) -> object:
        self.merged.append(instance)
        return instance

    def add(self, instance: object) -> None:
        self.added.append(instance)

    async def commit(self) -> None:
        self.committed = True

    async def delete(self, instance: object) -> None:
        self.deleted.append(instance)


def _event(event_type: str = "time_entry.recorded", **overrides: object) -> dict[str, object]:
    tenant = uuid4()
    values: dict[str, object] = {
        "event_id": str(uuid4()),
        "event_type": event_type,
        "tenant_id": str(tenant),
        "actor_id": str(uuid4()),
        "occurred_at": datetime(2026, 11, 24, 9, 0, tzinfo=UTC).isoformat(),
        "data": json.dumps(
            {
                "entry_id": str(uuid4()),
                "user_id": str(uuid4()),
                "project_id": str(uuid4()),
                "item_id": str(uuid4()),
                "duration_seconds": 1800,
                "source": "MANUAL",
                "started_at": "2026-11-24T08:30:00+00:00",
            }
        ),
    }
    values.update(overrides)
    return values


async def test_time_event_projects_fact_and_marks_processed() -> None:
    session = _FakeSession()

    created = await handle_event(session, _event())

    assert created is True
    assert len(session.merged) == 1
    assert isinstance(session.merged[0], ReportTimeFact)
    assert session.merged[0].duration_seconds == 1800
    assert session.merged[0].effective_seconds == 1800
    assert any(isinstance(item, ReportProcessedEvent) for item in session.added)
    assert session.committed is True


async def test_time_event_projects_only_approved_idle_as_effective() -> None:
    session = _FakeSession()
    event = _event()
    payload = json.loads(str(event["data"]))
    payload["effective_seconds"] = 900
    event["data"] = json.dumps(payload)

    await handle_event(session, event)

    fact = session.merged[0]
    assert isinstance(fact, ReportTimeFact)
    assert fact.duration_seconds == 1800
    assert fact.effective_seconds == 900


async def test_time_event_projects_verification_and_legacy_defaults() -> None:
    session = _FakeSession()
    event = _event()
    payload = json.loads(str(event["data"]))
    payload["verification_state"] = "VERIFIED"
    payload["verification_reasons"] = []
    event["data"] = json.dumps(payload)

    await handle_event(session, event)

    fact = session.merged[0]
    assert isinstance(fact, ReportTimeFact)
    assert fact.verification_state == "VERIFIED"
    assert fact.verification_reasons == []

    legacy_session = _FakeSession()
    await handle_event(legacy_session, _event())
    legacy_fact = legacy_session.merged[0]
    assert isinstance(legacy_fact, ReportTimeFact)
    assert legacy_fact.verification_state == "UNVERIFIED"
    assert legacy_fact.verification_reasons == ["LEGACY"]


async def test_duplicate_event_is_ignored() -> None:
    session = _FakeSession(processed=object())

    assert await handle_event(session, _event()) is False
    assert session.merged == []


async def test_item_deleted_event_removes_projection() -> None:
    tenant = uuid4()
    session = _FakeSession(processed=None)
    session.processed = None
    fact = ReportItemFact(
        item_id=uuid4(),
        tenant_id=tenant,
        project_id=uuid4(),
        title="Deleted",
        status="TODO",
        created_at=datetime(2026, 11, 24, tzinfo=UTC),
    )

    class _ItemSession(_FakeSession):
        async def get(self, model: object, key: object) -> object | None:
            return fact if model is ReportItemFact else None

    item_session = _ItemSession()
    event = _event(
        "item.deleted",
        tenant_id=str(tenant),
        data=json.dumps({"item_id": str(fact.item_id)}),
    )

    assert await handle_event(item_session, event) is True
    assert item_session.deleted == [fact]


async def test_cache_is_tenant_scoped() -> None:
    await cache.clear()
    await cache.put("tenant-a:time:x=1", {"ok": True})
    await cache.put("tenant-b:time:x=1", {"ok": False})

    assert await cache.get("tenant-a:time:x=1") == {"ok": True}
    await cache.invalidate_tenant("tenant-a")
    assert await cache.get("tenant-a:time:x=1") is None
    assert await cache.get("tenant-b:time:x=1") == {"ok": False}
    await cache.clear()


async def test_cache_single_flight_computes_once() -> None:
    await cache.clear()
    calls = 0

    async def factory() -> dict[str, int]:
        nonlocal calls
        calls += 1
        await asyncio.sleep(0.05)
        return {"v": 1}

    results = await asyncio.gather(
        *[cache.get_or_compute("tenant-a:completion:x=1", factory) for _ in range(5)]
    )
    assert calls == 1
    assert all(value == {"v": 1} for value, _ in results)
    await cache.clear()


def test_range_defaults_and_validation() -> None:
    start, end = _range(None, None)
    assert (end - start).days == 30

    start, end = _range(date(2026, 11, 1), date(2026, 11, 2))
    assert start == datetime(2026, 11, 1, tzinfo=UTC)
    assert end == datetime(2026, 11, 3, tzinfo=UTC)
