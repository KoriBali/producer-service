import httpx
import pytest
import respx
from conftest import BASE_URL, JOBS_URL, SAMPLE, TOKEN
from typer.testing import CliRunner

from producer_service import outbox
from producer_service.cli import app
from producer_service.config import Settings

runner = CliRunner()


@pytest.fixture
def env(tmp_path, monkeypatch) -> Settings:
    """CLI membaca Settings dari env; cwd dipindah agar .env lokal tidak terbaca."""
    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("CONSUMER_BASE_URL", BASE_URL)
    monkeypatch.setenv("CONSUMER_TOKEN", TOKEN)
    monkeypatch.setenv("OUTBOX_DIR", str(tmp_path / "outbox"))
    monkeypatch.setenv("RETRY_MAX_ATTEMPTS", "1")
    return Settings()


@respx.mock
def test_send(env):
    route = respx.post(JOBS_URL).mock(return_value=httpx.Response(201, json={}))

    result = runner.invoke(app, ["send", str(SAMPLE), "--pole-id", "P-001"])

    assert result.exit_code == 0, result.output
    request_id, status = result.stdout.split()
    assert status == "sent"
    sent = route.calls.last.request
    assert sent.content == SAMPLE.read_bytes()
    assert sent.headers["x-request-id"] == request_id
    assert sent.headers["x-pole-id"] == "P-001"


@respx.mock
def test_send_consumer_down_stores(env):
    respx.post(JOBS_URL).mock(side_effect=httpx.ConnectError("refused"))

    result = runner.invoke(app, ["send", str(SAMPLE)])

    assert result.exit_code == 0, result.output
    request_id, status = result.stdout.split()
    assert status == "stored_for_retry"
    assert outbox.list_failed(env) == [request_id]


def test_send_invalid_pole_id(env):
    result = runner.invoke(app, ["send", str(SAMPLE), "--pole-id", "bad/pole"])

    assert result.exit_code != 0


@respx.mock
def test_resend_all(env):
    outbox.save_failed(env, "req-a", b"{}", pole_id="P-A", attempts=3, last_error="x")
    route = respx.post(JOBS_URL).mock(return_value=httpx.Response(201, json={}))

    result = runner.invoke(app, ["resend", "--all"])

    assert result.exit_code == 0, result.output
    assert result.stdout.strip() == "req-a sent"
    assert route.calls.last.request.headers["x-request-id"] == "req-a"
    assert outbox.list_failed(env) == []


@respx.mock
def test_resend_one(env):
    outbox.save_failed(env, "req-b", b"{}", pole_id=None, attempts=3, last_error="x")
    respx.post(JOBS_URL).mock(return_value=httpx.Response(200, json={}))

    result = runner.invoke(app, ["resend", "REQ-B"])

    assert result.exit_code == 0, result.output
    assert result.stdout.strip() == "req-b duplicate"


def test_resend_unknown_id(env):
    result = runner.invoke(app, ["resend", "nope"])

    assert result.exit_code == 1


@pytest.mark.parametrize("args", [["resend"], ["resend", "req-a", "--all"]])
def test_resend_needs_exactly_one_target(env, args):
    result = runner.invoke(app, args)

    assert result.exit_code != 0


@respx.mock
def test_status(env):
    route = respx.get(f"{BASE_URL}/v1/jobs/req-1").mock(
        return_value=httpx.Response(200, json={"request_id": "req-1", "status": "done"})
    )

    result = runner.invoke(app, ["status", "req-1"])

    assert result.exit_code == 0, result.output
    assert result.stdout.strip() == "req-1 done"
    assert route.calls.last.request.headers["authorization"] == f"Bearer {TOKEN}"


@respx.mock
def test_status_consumer_down(env):
    respx.get(f"{BASE_URL}/v1/jobs/req-1").mock(side_effect=httpx.ConnectError("x"))

    result = runner.invoke(app, ["status", "req-1"])

    assert result.exit_code == 1


def test_status_rejects_path_characters(env):
    result = runner.invoke(app, ["status", "../health"])

    assert result.exit_code != 0
