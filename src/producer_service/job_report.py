"""Ringkasan job di consumer lewat GET /v1/jobs.

Producer tidak menyimpan status hasil VBA. Status dibaca dari folder di PC
Inventor (inbox = queued, done, failed) melalui consumer setiap kali diminta.
"""

from dataclasses import dataclass
from datetime import datetime
from typing import Any

import httpx

from producer_service.config import Settings

STATUSES = ("queued", "done", "failed")
FETCH_LIMIT = 1000


class ConsumerError(Exception):
    """Consumer tidak terjangkau atau membalas selain 200."""


@dataclass(frozen=True)
class JobList:
    status: str
    count: int
    jobs: list[dict[str, Any]]

    @property
    def truncated(self) -> int:
        """Jumlah job yang ada di consumer tetapi tidak ikut dikirim."""
        return self.count - len(self.jobs)


def fetch_jobs(settings: Settings, status: str, limit: int = FETCH_LIMIT) -> JobList:
    """Satu panggilan GET /v1/jobs?status=...&limit=... tanpa retry."""
    url = f"{settings.consumer_base_url.rstrip('/')}/v1/jobs"
    headers = {"Authorization": f"Bearer {settings.consumer_token.get_secret_value()}"}
    timeout = httpx.Timeout(
        settings.http_read_timeout_s, connect=settings.http_connect_timeout_s
    )
    try:
        response = httpx.get(
            url,
            params={"status": status, "limit": limit},
            headers=headers,
            timeout=timeout,
        )
    except httpx.TransportError as exc:
        raise ConsumerError(f"{type(exc).__name__}: {exc}") from exc
    if response.status_code != 200:
        raise ConsumerError(f"HTTP {response.status_code}: {response.text[:200]}")
    data = response.json()
    return JobList(status=status, count=int(data["count"]), jobs=list(data["jobs"]))


def is_stale(job: dict[str, Any], stale_hours: float) -> bool:
    """Job sudah menunggu setidaknya `stale_hours` jam, menurut jam consumer."""
    return job["age_seconds"] >= stale_hours * 3600


def format_job(job: dict[str, Any]) -> str:
    """Satu baris: request_id, pole_id, waktu diterima dalam zona waktu lokal."""
    received = datetime.fromisoformat(job["received_at"]).astimezone()
    pole_id = job["pole_id"] or "-"
    return f"  {job['request_id']:<36} {pole_id:<10} {received:%Y-%m-%d %H:%M}"
