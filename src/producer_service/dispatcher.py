"""Kirim payload ke consumer-service dengan retry; kiriman gagal disimpan di outbox."""

import logging
import re
import time
import uuid
from collections.abc import Callable
from dataclasses import dataclass
from typing import Literal

import httpx
from tenacity import (
    RetryCallState,
    Retrying,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from producer_service import outbox
from producer_service.config import Settings

logger = logging.getLogger("producer_service.dispatcher")

# Aturan yang sama dengan consumer-service: request_id tanpa "_" (pemisah nama file).
_REQUEST_ID_RE = re.compile(r"[A-Za-z0-9-]{1,64}")
_POLE_ID_RE = re.compile(r"[A-Za-z0-9_-]{1,64}")
_ERROR_SNIPPET = 200

Status = Literal["sent", "duplicate", "stored_for_retry"]


@dataclass(frozen=True)
class DispatchResult:
    request_id: str
    status: Status
    attempts: int
    last_error: str | None = None


class _ServerError(Exception):
    """Respons 5xx dari consumer; satu-satunya status HTTP yang di-retry."""

    def __init__(self, response: httpx.Response) -> None:
        super().__init__(
            f"HTTP {response.status_code}: {response.text[:_ERROR_SNIPPET]}"
        )


def normalize_ids(
    request_id: str | None, pole_id: str | None
) -> tuple[str, str | None]:
    """Validasi header ID, buat request_id bila kosong; request_id selalu huruf kecil."""
    if not request_id:
        request_id = str(uuid.uuid4())
    elif not _REQUEST_ID_RE.fullmatch(request_id):
        raise ValueError(f"request_id tidak valid: hanya {_REQUEST_ID_RE.pattern}")
    if pole_id and not _POLE_ID_RE.fullmatch(pole_id):
        raise ValueError(f"pole_id tidak valid: hanya {_POLE_ID_RE.pattern}")
    return request_id.lower(), pole_id or None


def _describe(exc: BaseException | None) -> str:
    if exc is None:
        return "unknown error"
    if isinstance(exc, _ServerError):
        return str(exc)
    return f"{type(exc).__name__}: {exc}"


def send(
    body: bytes,
    pole_id: str | None,
    request_id: str,
    settings: Settings,
    *,
    sleep: Callable[[float], None] = time.sleep,
) -> DispatchResult:
    """POST body apa adanya ke {CONSUMER_BASE_URL}/v1/jobs. Tidak menyentuh outbox.

    Retry hanya untuk error koneksi, timeout, dan 5xx. 4xx tidak di-retry.
    """
    url = f"{settings.consumer_base_url.rstrip('/')}/v1/jobs"
    headers = {
        "Authorization": f"Bearer {settings.consumer_token.get_secret_value()}",
        "Content-Type": "application/json",
        "X-Request-ID": request_id,
    }
    if pole_id:
        headers["X-Pole-ID"] = pole_id
    timeout = httpx.Timeout(
        settings.http_read_timeout_s, connect=settings.http_connect_timeout_s
    )
    attempts = 0

    def log_retry(state: RetryCallState) -> None:
        exc = state.outcome.exception() if state.outcome else None
        wait = state.next_action.sleep if state.next_action else 0
        logger.warning(
            "request_id=%s percobaan %d gagal (%s), ulang dalam %ss",
            request_id,
            state.attempt_number,
            _describe(exc),
            wait,
        )

    retrying = Retrying(
        stop=stop_after_attempt(settings.retry_max_attempts),
        wait=wait_exponential(multiplier=1),
        retry=retry_if_exception_type((httpx.TransportError, _ServerError)),
        before_sleep=log_retry,
        sleep=sleep,
        reraise=True,
    )

    with httpx.Client(timeout=timeout) as client:

        def post_once() -> httpx.Response:
            nonlocal attempts
            attempts += 1
            response = client.post(url, content=body, headers=headers)
            if response.status_code >= 500:
                raise _ServerError(response)
            return response

        try:
            response = retrying(post_once)
        except (httpx.TransportError, _ServerError) as exc:
            error = _describe(exc)
            logger.error(
                "request_id=%s gagal setelah %d percobaan: %s",
                request_id,
                attempts,
                error,
            )
            return DispatchResult(request_id, "stored_for_retry", attempts, error)

    if response.status_code == 201:
        logger.info("request_id=%s terkirim (201) attempts=%d", request_id, attempts)
        return DispatchResult(request_id, "sent", attempts)
    if response.status_code == 200:
        logger.info("request_id=%s duplicate (200), dianggap berhasil", request_id)
        return DispatchResult(request_id, "duplicate", attempts)

    error = f"HTTP {response.status_code}: {response.text[:_ERROR_SNIPPET]}"
    logger.warning(
        "request_id=%s ditolak consumer, tidak di-retry: %s", request_id, error
    )
    return DispatchResult(request_id, "stored_for_retry", attempts, error)


def dispatch(
    body: bytes,
    pole_id: str | None = None,
    request_id: str | None = None,
    *,
    settings: Settings,
    sleep: Callable[[float], None] = time.sleep,
) -> DispatchResult:
    """Kirim satu payload; bila gagal, simpan ke OUTBOX_DIR/failed untuk resend."""
    request_id, pole_id = normalize_ids(request_id, pole_id)
    result = send(body, pole_id, request_id, settings, sleep=sleep)
    if result.status == "stored_for_retry":
        outbox.save_failed(
            settings,
            request_id,
            body,
            pole_id=pole_id,
            attempts=result.attempts,
            last_error=result.last_error,
        )
        logger.info("request_id=%s disimpan di outbox/failed", request_id)
    return result
