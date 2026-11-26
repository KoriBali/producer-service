import json
import logging
import uuid

import httpx
import pytest
import respx
from conftest import JOBS_URL, SAMPLE, TOKEN

from producer_service import outbox
from producer_service.dispatcher import dispatch, normalize_ids

BODY = b'{"a": 1}'


def _failed(settings):
    return settings.outbox_dir / "failed"


@respx.mock
def test_consumer_down_retries_then_stores(settings, sleeps, fake_sleep):
    route = respx.post(JOBS_URL).mock(side_effect=httpx.ConnectError("refused"))

    result = dispatch(BODY, "P-1", "req-1", settings=settings, sleep=fake_sleep)

    assert result.status == "stored_for_retry"
    assert result.attempts == 3
    assert route.call_count == 3
    assert sleeps == [1, 2]
    assert (_failed(settings) / "req-1.json").read_bytes() == BODY
    meta = json.loads(
        (_failed(settings) / "req-1.meta.json").read_text(encoding="utf-8")
    )
    assert meta["request_id"] == "req-1"
    assert meta["pole_id"] == "P-1"
    assert meta["attempts"] == 3
    assert "ConnectError" in meta["last_error"]
    assert meta["failed_at"]


@respx.mock
def test_timeout_is_retried(settings, fake_sleep):
    route = respx.post(JOBS_URL).mock(
        side_effect=[httpx.ReadTimeout("slow"), httpx.Response(201, json={})]
    )

    result = dispatch(BODY, settings=settings, sleep=fake_sleep)

    assert result.status == "sent"
    assert route.call_count == 2


@respx.mock
def test_5xx_retried_then_sent(settings, sleeps, fake_sleep):
    route = respx.post(JOBS_URL).mock(
        side_effect=[httpx.Response(503), httpx.Response(201, json={})]
    )

    result = dispatch(BODY, settings=settings, sleep=fake_sleep)

    assert result.status == "sent"
    assert result.attempts == 2
    assert route.call_count == 2
    assert sleeps == [1]
    assert outbox.list_failed(settings) == []


@respx.mock
def test_4xx_not_retried_and_logged(settings, sleeps, fake_sleep, caplog):
    route = respx.post(JOBS_URL).mock(
        return_value=httpx.Response(400, json={"error": "body harus JSON"})
    )

    with caplog.at_level(logging.WARNING, logger="producer_service.dispatcher"):
        result = dispatch(
            BODY, request_id="req-4xx", settings=settings, sleep=fake_sleep
        )

    assert result.status == "stored_for_retry"
    assert route.call_count == 1
    assert sleeps == []
    assert (_failed(settings) / "req-4xx.json").read_bytes() == BODY
    assert any(
        "request_id=req-4xx" in r.getMessage() and "400" in r.getMessage()
        for r in caplog.records
    )


@respx.mock
def test_200_duplicate_is_success(settings, fake_sleep):
    respx.post(JOBS_URL).mock(
        return_value=httpx.Response(200, json={"status": "duplicate"})
    )

    result = dispatch(BODY, request_id="req-dup", settings=settings, sleep=fake_sleep)

    assert result.status == "duplicate"
    assert not (_failed(settings) / "req-dup.json").exists()


@respx.mock
def test_body_and_headers_sent_as_is(settings, fake_sleep):
    route = respx.post(JOBS_URL).mock(return_value=httpx.Response(201, json={}))
    body = SAMPLE.read_bytes()

    result = dispatch(body, "P-001", "Req-ABC", settings=settings, sleep=fake_sleep)

    request = route.calls.last.request
    assert request.content == body
    assert request.headers["authorization"] == f"Bearer {TOKEN}"
    assert request.headers["content-type"] == "application/json"
    assert request.headers["x-request-id"] == "req-abc"
    assert request.headers["x-pole-id"] == "P-001"
    assert result.request_id == "req-abc"


@respx.mock
def test_generated_request_id_and_no_pole_header(settings, fake_sleep):
    route = respx.post(JOBS_URL).mock(return_value=httpx.Response(201, json={}))

    result = dispatch(BODY, settings=settings, sleep=fake_sleep)

    request = route.calls.last.request
    assert "x-pole-id" not in request.headers
    assert request.headers["x-request-id"] == result.request_id
    assert result.request_id == result.request_id.lower()
    assert uuid.UUID(result.request_id).version == 4


@pytest.mark.parametrize(
    ("request_id", "pole_id"),
    [("a_b", None), ("x" * 65, None), ("ok", "bad/pole"), ("ok", "P 1")],
)
@respx.mock
def test_invalid_ids_rejected_without_http(settings, fake_sleep, request_id, pole_id):
    route = respx.post(JOBS_URL).mock(return_value=httpx.Response(201, json={}))

    with pytest.raises(ValueError):
        dispatch(BODY, pole_id, request_id, settings=settings, sleep=fake_sleep)

    assert route.call_count == 0


def test_normalize_ids():
    assert normalize_ids("ABC-1", None) == ("abc-1", None)
    assert normalize_ids("abc", "P_1") == ("abc", "P_1")
    assert normalize_ids("abc", "") == ("abc", None)
