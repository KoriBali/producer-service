"""Outbox berbasis file (tanpa database): kiriman gagal di OUTBOX_DIR/failed,
yang berhasil dikirim ulang dipindah ke OUTBOX_DIR/sent."""

from __future__ import annotations

import json
import logging
import os
import time
from collections.abc import Callable
from datetime import UTC, datetime
from pathlib import Path
from typing import TYPE_CHECKING

from producer_service.config import Settings

if TYPE_CHECKING:
    from producer_service.dispatcher import DispatchResult

logger = logging.getLogger("producer_service.outbox")

FAILED = "failed"
SENT = "sent"
META_SUFFIX = ".meta.json"
PART_SUFFIX = ".part"


def failed_dir(settings: Settings) -> Path:
    path = settings.outbox_dir / FAILED
    path.mkdir(parents=True, exist_ok=True)
    return path


def sent_dir(settings: Settings) -> Path:
    path = settings.outbox_dir / SENT
    path.mkdir(parents=True, exist_ok=True)
    return path


def _write_atomic(path: Path, data: bytes) -> None:
    """Tulis ke {nama}.part, fsync, lalu os.replace agar file tidak pernah setengah jadi."""
    part = path.with_name(path.name + PART_SUFFIX)
    with open(part, "wb") as f:
        f.write(data)
        f.flush()
        os.fsync(f.fileno())
    os.replace(part, path)


def save_failed(
    settings: Settings,
    request_id: str,
    body: bytes,
    *,
    pole_id: str | None,
    attempts: int,
    last_error: str | None,
) -> None:
    """Simpan body apa adanya + meta. Body ditulis lebih dulu agar tidak pernah hilang."""
    folder = failed_dir(settings)
    _write_atomic(folder / f"{request_id}.json", body)
    meta = {
        "request_id": request_id,
        "pole_id": pole_id,
        "attempts": attempts,
        "last_error": last_error,
        "failed_at": datetime.now(UTC).isoformat(),
    }
    _write_atomic(
        folder / f"{request_id}{META_SUFFIX}",
        json.dumps(meta, ensure_ascii=False, indent=2).encode("utf-8"),
    )


def list_failed(settings: Settings) -> list[str]:
    """request_id yang menunggu dikirim ulang, terurut."""
    return sorted(
        path.name.removesuffix(".json")
        for path in failed_dir(settings).glob("*.json")
        if not path.name.endswith(META_SUFFIX)
    )


def load_failed(settings: Settings, request_id: str) -> tuple[bytes, str | None]:
    """Body asli dan pole_id dari meta (None bila meta tidak ada)."""
    folder = failed_dir(settings)
    body = (folder / f"{request_id}.json").read_bytes()
    meta_path = folder / f"{request_id}{META_SUFFIX}"
    pole_id = None
    if meta_path.is_file():
        with open(meta_path, encoding="utf-8") as f:
            pole_id = json.load(f).get("pole_id")
    return body, pole_id


def mark_sent(settings: Settings, request_id: str) -> None:
    """Pindahkan body dan meta dari failed/ ke sent/."""
    src, dst = failed_dir(settings), sent_dir(settings)
    for name in (f"{request_id}.json", f"{request_id}{META_SUFFIX}"):
        if (src / name).is_file():
            os.replace(src / name, dst / name)


def resend(
    settings: Settings,
    request_id: str,
    *,
    sleep: Callable[[float], None] = time.sleep,
) -> DispatchResult:
    """Kirim ulang satu kiriman dengan request_id yang sama."""
    from producer_service import dispatcher  # hindari import melingkar

    body, pole_id = load_failed(settings, request_id)
    result = dispatcher.send(body, pole_id, request_id, settings, sleep=sleep)
    if result.status == "stored_for_retry":
        save_failed(
            settings,
            request_id,
            body,
            pole_id=pole_id,
            attempts=result.attempts,
            last_error=result.last_error,
        )
        logger.warning("request_id=%s resend gagal, tetap di outbox/failed", request_id)
    else:
        mark_sent(settings, request_id)
        logger.info(
            "request_id=%s resend %s, dipindah ke outbox/sent",
            request_id,
            result.status,
        )
    return result


def resend_all(
    settings: Settings,
    *,
    sleep: Callable[[float], None] = time.sleep,
) -> list[DispatchResult]:
    """Kirim ulang semua isi outbox/failed."""
    return [resend(settings, rid, sleep=sleep) for rid in list_failed(settings)]
