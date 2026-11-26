import httpx
import pytest
import respx
from conftest import JOBS_URL, SAMPLE
from fastapi.testclient import TestClient

from producer_service import outbox
from producer_service.api.dispatch import get_settings
from producer_service.main import app


@pytest.fixture
def client(settings):
    # Retry sudah dites di test_dispatcher; di sini 1 percobaan agar tes tidak menunggu.
    fast = settings.model_copy(update={"retry_max_attempts": 1})
    app.dependency_overrides[get_settings] = lambda: fast
    with TestClient(app) as test_client:
        yield test_client
    app.dependency_overrides.clear()


@respx.mock
def test_dispatch_consumer_up(client):
    route = respx.post(JOBS_URL).mock(return_value=httpx.Response(201, json={}))
    body = SAMPLE.read_bytes()

    response = client.post(
        "/v1/dispatch",
        content=body,
        headers={"X-Pole-ID": "P-001", "X-Request-ID": "Req-1"},
    )

    assert response.status_code == 202
    assert response.json() == {"request_id": "req-1", "status": "sent"}
    sent = route.calls.last.request
    assert sent.content == body
    assert sent.headers["x-pole-id"] == "P-001"
    assert sent.headers["x-request-id"] == "req-1"


@respx.mock
def test_dispatch_generates_request_id(client):
    respx.post(JOBS_URL).mock(return_value=httpx.Response(200, json={}))

    response = client.post("/v1/dispatch", content=b"{}")

    assert response.status_code == 202
    data = response.json()
    assert data["status"] == "duplicate"
    assert data["request_id"]


@respx.mock
@pytest.mark.parametrize(
    "consumer",
    [httpx.ConnectError("refused"), httpx.Response(500), httpx.Response(401)],
)
def test_dispatch_consumer_failure_still_202(client, settings, consumer):
    respx.post(JOBS_URL).mock(side_effect=[consumer])

    response = client.post(
        "/v1/dispatch", content=b"{}", headers={"X-Request-ID": "r-1"}
    )

    assert response.status_code == 202
    assert response.json() == {"request_id": "r-1", "status": "stored_for_retry"}
    assert outbox.list_failed(settings) == ["r-1"]


@respx.mock
def test_dispatch_invalid_request_id_is_400(client):
    route = respx.post(JOBS_URL).mock(return_value=httpx.Response(201, json={}))

    response = client.post(
        "/v1/dispatch", content=b"{}", headers={"X-Request-ID": "a_b"}
    )

    assert response.status_code == 400
    assert "error" in response.json()
    assert route.call_count == 0
