"""Background export generation for reports."""

from __future__ import annotations

import asyncio
import csv
import io
import logging
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import UUID
from xml.sax.saxutils import escape
from zoneinfo import ZoneInfo, ZoneInfoNotFoundError

import httpx
from reportlab.lib import colors  # type: ignore[import-untyped]
from reportlab.lib.pagesizes import A4  # type: ignore[import-untyped]
from reportlab.lib.styles import ParagraphStyle, getSampleStyleSheet  # type: ignore[import-untyped]
from reportlab.platypus import (  # type: ignore[import-untyped]
    Paragraph,
    SimpleDocTemplate,
    Spacer,
    Table,
    TableStyle,
)
from sqlalchemy import select
from sqlalchemy.ext.asyncio import AsyncSession, async_sessionmaker

from neatsprint_reports.db.models import ReportExport, ReportMonitorFact, ReportTimeFact
from neatsprint_reports.services import storage
from neatsprint_reports.settings import Settings

logger = logging.getLogger(__name__)

DEFAULT_DATE_FORMAT = "yyyy-MM-dd HH:mm"
DEFAULT_TIMEZONE = "UTC"
UNKNOWN_USER = "Unknown user"
UNKNOWN_PROJECT = "Unknown project"
NO_PROJECT = "No project"
NO_TASK = "No task"

# Tokens are the Java-style patterns offered in tenant settings.
_TOKEN_DIRECTIVES: tuple[tuple[str, str], ...] = (
    ("yyyy", "%Y"),
    ("yy", "%y"),
    ("MMMM", "%B"),
    ("MMM", "%b"),
    ("MM", "%m"),
    ("dd", "%d"),
    ("HH", "%H"),
    ("mm", "%M"),
    ("ss", "%S"),
)

PAGE_MARGIN = 24
COLUMN_WIDTHS = [78, 84, 70, 196, 49, 50]


def to_strftime(pattern: str) -> str:
    """Map the tenant's ``yyyy-MM-dd HH:mm`` tokens to ``strftime`` directives."""
    result: list[str] = []
    index = 0
    while index < len(pattern):
        for token, directive in _TOKEN_DIRECTIVES:
            if pattern.startswith(token, index):
                result.append(directive)
                index += len(token)
                break
        else:
            character = pattern[index]
            result.append("%%" if character == "%" else character)
            index += 1
    return "".join(result)


def format_timestamp(value: datetime, pattern: str, timezone: str) -> str:
    try:
        zone = ZoneInfo(timezone)
    except (ZoneInfoNotFoundError, ValueError):
        zone = ZoneInfo(DEFAULT_TIMEZONE)
    if value.tzinfo is None:
        value = value.replace(tzinfo=UTC)
    return value.astimezone(zone).strftime(to_strftime(pattern or DEFAULT_DATE_FORMAT))


def booked_minutes(seconds: int) -> int:
    """Whole minutes, rounded half up, so a 30-second entry counts as one minute."""
    return max(0, (int(seconds) + 30) // 60)


@dataclass
class Display:
    timezone: str = DEFAULT_TIMEZONE
    date_format: str = DEFAULT_DATE_FORMAT
    users: dict[str, str] = field(default_factory=dict)
    projects: dict[str, str] = field(default_factory=dict)
    items: dict[str, str] = field(default_factory=dict)

    def user(self, value: UUID) -> str:
        return self.users.get(str(value), UNKNOWN_USER)

    def project(self, value: UUID | None) -> str:
        if value is None:
            return NO_PROJECT
        return self.projects.get(str(value), UNKNOWN_PROJECT)

    def item(self, value: UUID | None) -> str:
        if value is None:
            return NO_TASK
        return self.items.get(str(value), NO_TASK)


async def _get_json(
    client: httpx.AsyncClient,
    url: str,
    *,
    headers: dict[str, str],
    params: dict[str, str] | None = None,
) -> Any:
    response = await client.get(url, headers=headers, params=params)
    if response.status_code != 200:
        return None
    return response.json().get("data")


async def _post_json(
    client: httpx.AsyncClient,
    url: str,
    *,
    headers: dict[str, str],
    payload: dict[str, Any],
) -> Any:
    response = await client.post(url, headers=headers, json=payload)
    if response.status_code != 200:
        return None
    return response.json().get("data")


async def _display_context(
    settings: Settings,
    tenant_id: UUID,
    *,
    user_ids: set[UUID],
    project_ids: set[UUID],
    item_ids: set[UUID],
) -> Display:
    """Resolve display names and the tenant's date format; never fail the export."""
    display = Display()
    token = settings.bootstrap_token or ""
    if not token:
        return display

    bootstrap = {"X-Bootstrap-Token": token}
    service = {"X-Service-Token": token}
    async with httpx.AsyncClient(timeout=5) as client:
        try:
            data = await _get_json(
                client,
                f"{settings.core_internal_url}/internal/tenants/{tenant_id}/display-settings",
                headers=bootstrap,
            )
            if isinstance(data, dict):
                display.timezone = str(data.get("timezone") or DEFAULT_TIMEZONE)
                display.date_format = str(data.get("date_format") or DEFAULT_DATE_FORMAT)
        except (httpx.HTTPError, ValueError, TypeError):
            pass

        if user_ids:
            try:
                rows = await _post_json(
                    client,
                    f"{settings.iam_internal_url}/internal/users/lookup",
                    headers=bootstrap,
                    payload={
                        "tenant_id": str(tenant_id),
                        "user_ids": sorted(str(user_id) for user_id in user_ids),
                    },
                )
                for row in rows or []:
                    display.users[str(row["id"])] = str(
                        row.get("full_name") or row.get("email") or UNKNOWN_USER
                    )
            except (httpx.HTTPError, KeyError, TypeError, ValueError):
                pass

        semaphore = asyncio.Semaphore(8)

        async def fetch_project(project_id: UUID) -> None:
            async with semaphore:
                try:
                    data = await _get_json(
                        client,
                        f"{settings.task_internal_url}/internal/projects/{project_id}",
                        headers=service,
                        params={"tenant_id": str(tenant_id)},
                    )
                    if isinstance(data, dict):
                        display.projects[str(project_id)] = str(
                            data.get("name") or data.get("key") or UNKNOWN_PROJECT
                        )
                except (httpx.HTTPError, ValueError, TypeError):
                    pass

        async def fetch_item(item_id: UUID) -> None:
            async with semaphore:
                try:
                    data = await _get_json(
                        client,
                        f"{settings.task_internal_url}/internal/items/{item_id}",
                        headers=service,
                        params={"tenant_id": str(tenant_id)},
                    )
                    if isinstance(data, dict):
                        key = str(data.get("key") or "")
                        title = str(data.get("title") or "")
                        display.items[str(item_id)] = " ".join(
                            part for part in (key, title) if part
                        ) or NO_TASK
                except (httpx.HTTPError, ValueError, TypeError):
                    pass

        await asyncio.gather(
            *(fetch_project(project_id) for project_id in project_ids),
            *(fetch_item(item_id) for item_id in item_ids),
        )
    return display


def _verification_label(fact: ReportTimeFact) -> str:
    state = str(getattr(fact, "verification_state", "UNVERIFIED") or "UNVERIFIED")
    reasons = list(getattr(fact, "verification_reasons", []) or [])
    if state == "VERIFIED":
        return "Verified"
    label = state.title()
    return f"{label} ({', '.join(reasons)})" if reasons else label


def _time_rows(
    facts: list[ReportTimeFact], display: Display
) -> tuple[list[str], list[list[str]]]:
    header = ["Started", "User", "Project", "Task", "Effective min", "Source", "Verification"]
    rows = [
        [
            format_timestamp(fact.started_at, display.date_format, display.timezone),
            display.user(fact.user_id),
            display.project(fact.project_id),
            display.item(fact.item_id),
            str(booked_minutes(fact.effective_seconds)),
            fact.source.title(),
            _verification_label(fact),
        ]
        for fact in facts
    ]
    return header, rows


def _monitor_rows(
    facts: list[ReportMonitorFact], display: Display
) -> tuple[list[str], list[list[str]]]:
    header = ["Captured", "User", "State", "Deleted"]
    rows = [
        [
            format_timestamp(fact.captured_at, display.date_format, display.timezone),
            display.user(fact.user_id),
            fact.state.title(),
            format_timestamp(fact.deleted_at, display.date_format, display.timezone)
            if fact.deleted_at
            else "-",
        ]
        for fact in facts
    ]
    return header, rows


def _period(job: ReportExport) -> str:
    start = job.from_date.date()
    end = (job.to_date - timedelta(days=1)).date()
    return f"Period {start.isoformat()} to {end.isoformat()}"


def _csv(header: list[str], rows: list[list[str]]) -> bytes:
    buffer = io.StringIO(newline="")
    writer = csv.writer(buffer)
    writer.writerow(header)
    writer.writerows(rows)
    return buffer.getvalue().encode("utf-8")


def _pdf(title: str, subtitle: str, header: list[str], rows: list[list[str]]) -> bytes:
    buffer = io.BytesIO()
    document = SimpleDocTemplate(
        buffer,
        pagesize=A4,
        title=title,
        leftMargin=PAGE_MARGIN,
        rightMargin=PAGE_MARGIN,
        topMargin=PAGE_MARGIN,
        bottomMargin=PAGE_MARGIN,
    )
    styles = getSampleStyleSheet()
    cell = ParagraphStyle(
        "cell",
        parent=styles["Normal"],
        fontName="Helvetica",
        fontSize=7.5,
        leading=9.5,
    )
    head = ParagraphStyle(
        "head", parent=cell, fontName="Helvetica-Bold", fontSize=8, leading=10
    )
    right = ParagraphStyle("right", parent=cell, alignment=2)
    story = [
        Paragraph(escape(title), styles["Title"]),
        Paragraph(escape(subtitle), styles["Normal"]),
        Spacer(1, 8),
    ]
    data: list[list[Paragraph]] = [
        [Paragraph(escape(value), head) for value in header]
    ]
    for row in rows:
        data.append(
            [
                Paragraph(escape(value), right if index == 4 else cell)
                for index, value in enumerate(row)
            ]
        )
    table = Table(data, colWidths=COLUMN_WIDTHS, repeatRows=1)
    table.setStyle(
        TableStyle(
            [
                ("BACKGROUND", (0, 0), (-1, 0), colors.HexColor("#e0e7ff")),
                ("GRID", (0, 0), (-1, -1), 0.25, colors.HexColor("#cbd5e1")),
                ("VALIGN", (0, 0), (-1, -1), "TOP"),
                ("LEFTPADDING", (0, 0), (-1, -1), 3),
                ("RIGHTPADDING", (0, 0), (-1, -1), 3),
                ("TOPPADDING", (0, 0), (-1, -1), 2),
                ("BOTTOMPADDING", (0, 0), (-1, -1), 2),
            ]
        )
    )
    story.append(table)

    def footer(canvas: Any, doc: Any) -> None:
        canvas.saveState()
        canvas.setFont("Helvetica", 7)
        canvas.setFillColor(colors.HexColor("#64748b"))
        canvas.drawString(PAGE_MARGIN, 14, "NeatSprint")
        canvas.drawRightString(A4[0] - PAGE_MARGIN, 14, f"Page {doc.page}")
        canvas.restoreState()

    document.build(story, onFirstPage=footer, onLaterPages=footer)
    return buffer.getvalue()


async def generate_export(
    job_id: UUID,
    session_factory: async_sessionmaker[AsyncSession],
    settings: Settings,
) -> None:
    async with session_factory() as session:
        job = await session.get(ReportExport, job_id)
        if job is None:
            return
        job.status = "RUNNING"
        await session.commit()
        try:
            if job.report == "time":
                time_facts = list(
                    (
                        await session.execute(
                            select(ReportTimeFact)
                            .where(
                                ReportTimeFact.tenant_id == job.tenant_id,
                                ReportTimeFact.started_at >= job.from_date,
                                ReportTimeFact.started_at < job.to_date,
                            )
                            .order_by(ReportTimeFact.started_at)
                        )
                    ).scalars()
                )
                display = await _display_context(
                    settings,
                    job.tenant_id,
                    user_ids={fact.user_id for fact in time_facts},
                    project_ids={
                        fact.project_id for fact in time_facts if fact.project_id is not None
                    },
                    item_ids={fact.item_id for fact in time_facts if fact.item_id is not None},
                )
                header, rows = _time_rows(time_facts, display)
                total = sum(booked_minutes(fact.effective_seconds) for fact in time_facts)
                title = "Time report"
                subtitle = (
                    f"{_period(job)} | {len(rows)} entries | {total} minutes effective"
                )
            else:
                monitor_facts = list(
                    (
                        await session.execute(
                            select(ReportMonitorFact)
                            .where(
                                ReportMonitorFact.tenant_id == job.tenant_id,
                                ReportMonitorFact.captured_at >= job.from_date,
                                ReportMonitorFact.captured_at < job.to_date,
                            )
                            .order_by(ReportMonitorFact.captured_at)
                        )
                    ).scalars()
                )
                display = await _display_context(
                    settings,
                    job.tenant_id,
                    user_ids={fact.user_id for fact in monitor_facts},
                    project_ids=set(),
                    item_ids=set(),
                )
                header, rows = _monitor_rows(monitor_facts, display)
                title = "Monitoring report"
                subtitle = f"{_period(job)} | {len(rows)} captures"

            if job.format == "pdf":
                body = _pdf(title, subtitle, header, rows)
                content_type = "application/pdf"
            else:
                body = _csv(header, rows)
                content_type = "text/csv"
            key = f"tenant/{job.tenant_id}/exports/{job.id}.{job.format}"
            storage.upload(settings, key, body, content_type)
            job.storage_key = key
            job.status = "COMPLETED"
            job.completed_at = datetime.now(tz=UTC)
            job.error = None
        except Exception as exc:  # noqa: BLE001 - surfaced to the job status
            logger.exception("report_export_failed", extra={"job_id": str(job.id)})
            job.status = "FAILED"
            job.error = str(exc)[:500]
        await session.commit()
