import json

import httpx
import respx
from conftest import JOBS_URL, SAMPLE

from producer_service import outbox


def test_save_failed_writes_body_and_meta(settings):
    body = SAMPLE.read_bytes()

    outbox.save_failed(
        settings, "req-1", body, pole_id="P-1", attempts=3, last_error="boom"
    )

    folder = settings.outbox_dir / "failed"
    assert (folder / "req-1.json").read_bytes() == body
    meta = json.loads((folder / "req-1.meta.json").read_text(encoding="utf-8"))
    assert meta == {
        "request_id": "req-1",
        "pole_id": "P-1",
        "attempts": 3,
        "last_error": "boom",
        "failed_at": meta["failed_at"],
    }
    assert not list(folder.glob("*.part"))


def test_list_failed_ignores_meta(settings):
    for rid in ("b", "a"):
        outbox.save_failed(
            settings, rid, b"{}", pole_id=None, attempts=1, last_error="x"
        )

    assert outbox.list_failed(settings) == ["a", "b"]


@respx.mock
def test_resend_all_moves_to_sent_with_same_request_id(settings, fake_sleep):
    outbox.save_failed(
        settings, "req-a", b'{"a": 1}', pole_id="P-A", attempts=3, last_error="x"
    )
    outbox.save_failed(
        settings, "req-b", b'{"b": 2}', pole_id=None, attempts=3, last_error="x"
    )
    route = respx.post(JOBS_URL).mock(
        side_effect=[httpx.Response(201, json={}), httpx.Response(200, json={})]
    )

    results = outbox.resend_all(settings, sleep=fake_sleep)

    assert [(r.request_id, r.status) for r in results] == [
        ("req-a", "sent"),
        ("req-b", "duplicate"),
    ]
    first, second = (call.request for call in route.calls)
    assert first.headers["x-request-id"] == "req-a"
    assert first.headers["x-pole-id"] == "P-A"
    assert first.content == b'{"a": 1}'
    assert second.headers["x-request-id"] == "req-b"
    assert "x-pole-id" not in second.headers
    assert outbox.list_failed(settings) == []
    sent = settings.outbox_dir / "sent"
    assert sorted(p.name for p in sent.iterdir()) == [
        "req-a.json",
        "req-a.meta.json",
        "req-b.json",
        "req-b.meta.json",
    ]


@respx.mock
def test_resend_still_down_keeps_in_failed(settings, fake_sleep):
    outbox.save_failed(
        settings, "req-x", b"{}", pole_id=None, attempts=1, last_error="old"
    )
    respx.post(JOBS_URL).mock(side_effect=httpx.ConnectError("refused"))

    result = outbox.resend(settings, "req-x", sleep=fake_sleep)

    assert result.status == "stored_for_retry"
    assert outbox.list_failed(settings) == ["req-x"]
    meta = json.loads(
        (settings.outbox_dir / "failed" / "req-x.meta.json").read_text(encoding="utf-8")
    )
    assert meta["attempts"] == 3
    assert "ConnectError" in meta["last_error"]
