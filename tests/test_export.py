"""Unit tests for the export formatting and layout helpers."""

from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from uuid import uuid4

from neatsprint_reports.services import export


def test_tokens_map_to_strftime() -> None:
    assert export.to_strftime("yyyy-MM-dd HH:mm") == "%Y-%m-%d %H:%M"
    assert export.to_strftime("dd MMM yyyy, HH:mm") == "%d %b %Y, %H:%M"
    assert export.to_strftime("yyyy-MM-dd") == "%Y-%m-%d"


def test_timestamps_use_the_tenant_timezone() -> None:
    value = datetime(2026, 12, 1, 9, 30, tzinfo=UTC)
    assert export.format_timestamp(value, "yyyy-MM-dd HH:mm", "UTC") == "2026-12-01 09:30"
    assert export.format_timestamp(value, "HH:mm", "Asia/Colombo") == "15:00"
    assert export.format_timestamp(value, "yyyy-MM-dd HH:mm", "Not/AZone") == "2026-12-01 09:30"


def test_booked_minutes_round_half_up() -> None:
    assert export.booked_minutes(0) == 0
    assert export.booked_minutes(29) == 0
    assert export.booked_minutes(30) == 1
    assert export.booked_minutes(5400) == 90


def test_time_rows_show_names_and_minutes() -> None:
    user_id, project_id, item_id = uuid4(), uuid4(), uuid4()
    fact = SimpleNamespace(
        user_id=user_id,
        project_id=project_id,
        item_id=item_id,
        started_at=datetime(2026, 12, 1, 9, 30, tzinfo=UTC),
        duration_seconds=5400,
        effective_seconds=3600,
        source="TIMER",
        verification_state="VERIFIED",
        verification_reasons=[],
    )
    display = export.Display(
        users={str(user_id): "Laksiri Fernando"},
        projects={str(project_id): "PlanX"},
        items={str(item_id): "PLANX-1 Finalize system scope"},
    )

    header, rows = export._time_rows([fact], display)

    assert header == [
        "Started",
        "User",
        "Project",
        "Task",
        "Effective min",
        "Source",
        "Verification",
    ]
    assert rows[0] == [
        "2026-12-01 09:30",
        "Laksiri Fernando",
        "PlanX",
        "PLANX-1 Finalize system scope",
        "60",
        "Timer",
        "Verified",
    ]
    assert str(user_id) not in rows[0]
    assert str(project_id) not in rows[0]
    assert str(item_id) not in rows[0]


def test_time_rows_fall_back_without_ids() -> None:
    fact = SimpleNamespace(
        user_id=uuid4(),
        project_id=None,
        item_id=None,
        started_at=datetime(2026, 12, 1, 9, 30, tzinfo=UTC),
        duration_seconds=60,
        effective_seconds=60,
        source="MANUAL",
        verification_state="UNVERIFIED",
        verification_reasons=["MANUAL"],
    )

    _, rows = export._time_rows([fact], export.Display())

    assert rows[0][1] == export.UNKNOWN_USER
    assert rows[0][2] == export.NO_PROJECT
    assert rows[0][3] == export.NO_TASK
    assert rows[0][5] == "Manual"
    assert rows[0][6] == "Unverified (MANUAL)"


def test_pdf_escapes_markup_and_produces_a_document() -> None:
    header = [
        "Started",
        "User",
        "Project",
        "Task",
        "Effective min",
        "Source",
        "Verification",
    ]
    rows = [
        [
            "2026-12-01 09:30",
            "A & B <Team>",
            "PlanX",
            "PLANX-1 A < B & C",
            "90",
            "Timer",
            "Verified",
        ]
    ]

    body = export._pdf("Time report", "Period 2026-12-01 to 2026-12-01", header, rows)

    assert body.startswith(b"%PDF")
    assert len(body) > 1000


def test_csv_uses_the_same_rows() -> None:
    body = export._csv(["Minutes"], [["90"]])
    assert b"Minutes" in body
    assert b"90" in body
