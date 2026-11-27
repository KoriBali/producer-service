from datetime import datetime

import httpx
import pytest
import respx
from conftest import BASE_URL, TOKEN
from typer.testing import CliRunner

from producer_service import outbox
from producer_service.cli import EXIT_ATTENTION, app
from producer_service.config import Settings

runner = CliRunner()
LIST_URL = f"{BASE_URL}/v1/jobs"


@pytest.fixture
def env(tmp_path, monkeypatch) -> Settings:
    """CLI membaca Settings dari env; cwd dipindah agar .env lokal tidak terbaca."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CONSUMER_BASE_URL", BASE_URL)
    monkeypatch.setenv("CONSUMER_TOKEN", TOKEN)
    monkeypatch.setenv("OUTBOX_DIR", str(tmp_path / "outbox"))
    return Settings()


RECEIVED_AT = "2026-11-27T02:15:00+00:00"
RECEIVED_LOCAL = f"{datetime.fromisoformat(RECEIVED_AT).astimezone():%Y-%m-%d %H:%M}"


def _job(request_id: str, age_seconds: int, pole_id: str | None = "P-1") -> dict:
    return {
        "request_id": request_id,
        "pole_id": pole_id,
        "file": f"{pole_id}_{request_id}.json" if pole_id else f"{request_id}.json",
        "received_at": RECEIVED_AT,
        "age_seconds": age_seconds,
    }


def _mock_lists(failed=(), queued=(), done_count=0):
    """Satu route per status; mengembalikan dict status -> route."""
    data = {"failed": list(failed), "queued": list(queued)}
    routes = {}
    for status, jobs in data.items():
        routes[status] = respx.get(LIST_URL, params={"status": status}).mock(
            return_value=httpx.Response(
                200, json={"status": status, "count": len(jobs), "jobs": jobs}
            )
        )
    routes["done"] = respx.get(LIST_URL, params={"status": "done"}).mock(
        return_value=httpx.Response(
            200, json={"status": "done", "count": done_count, "jobs": []}
        )
    )
    return routes


@respx.mock
def test_jobs_all_clear(env):
    routes = _mock_lists(queued=[_job("req-1", 60)], done_count=12)

    result = runner.invoke(app, ["jobs"])

    assert result.exit_code == 0, result.output
    assert "done" in result.stdout and "12" in result.stdout
    assert "FAILED" not in result.stdout
    request = routes["done"].calls.last.request
    assert request.url.params["limit"] == "0"
    assert request.headers["authorization"] == f"Bearer {TOKEN}"


@respx.mock
def test_jobs_failed_and_stale_need_attention(env):
    _mock_lists(
        failed=[_job("ysc-25-76509-test", 600, "P-003")],
        queued=[_job("req-old", 3 * 3600), _job("req-new", 60)],
    )

    result = runner.invoke(app, ["jobs"])

    assert result.exit_code == EXIT_ATTENTION, result.output
    assert "ysc-25-76509-test" in result.stdout
    assert "P-003" in result.stdout
    assert RECEIVED_LOCAL in result.stdout
    assert "(1 > 2 jam)" in result.stdout
    assert "req-old" in result.stdout
    assert "req-new" not in result.stdout


@respx.mock
def test_jobs_stale_hours_option(env):
    _mock_lists(queued=[_job("req-1", 30 * 60)])

    result = runner.invoke(app, ["jobs", "--stale-hours", "0.25"])

    assert result.exit_code == EXIT_ATTENTION
    assert "QUEUED > 0.25 jam" in result.stdout


@respx.mock
def test_jobs_undelivered_outbox_needs_attention(env):
    _mock_lists()
    outbox.save_failed(
        env, "req-x", b"{}", pole_id="P-1", attempts=3, last_error="ConnectError"
    )

    result = runner.invoke(app, ["jobs"])

    assert result.exit_code == EXIT_ATTENTION
    assert result.stdout.splitlines()[0].endswith("1")


@respx.mock
def test_jobs_consumer_down_still_shows_outbox(env):
    respx.get(LIST_URL).mock(side_effect=httpx.ConnectError("refused"))

    result = runner.invoke(app, ["jobs"])

    assert result.exit_code == 1
    assert result.stdout.startswith("outbox/failed")


@respx.mock
def test_jobs_status_filter_lists_one_status(env):
    respx.get(LIST_URL, params={"status": "done"}).mock(
        return_value=httpx.Response(
            200,
            json={"status": "done", "count": 3, "jobs": [_job("a", 1), _job("b", 1)]},
        )
    )

    result = runner.invoke(app, ["jobs", "--status", "done"])

    assert result.exit_code == 0
    assert [line.split()[0] for line in result.stdout.splitlines()] == ["a", "b"]
    assert "1 job lain" in result.stderr


def test_jobs_invalid_status(env):
    result = runner.invoke(app, ["jobs", "--status", "inbox"])

    assert result.exit_code == 2
