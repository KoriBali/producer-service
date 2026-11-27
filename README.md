# producer-service

Meneruskan payload parameter pole (JSON apa adanya) ke consumer-service via HTTP.

## Batasan
- Tanpa database. Kiriman gagal disimpan di OUTBOX_DIR/failed sebagai file.
- Tanpa kontrak payload. Body tidak divalidasi atau diubah.
- Metadata lewat header: Authorization (Bearer), X-Request-ID (wajib), X-Pole-ID (opsional).

## Perilaku utama
- Retry 3x (1s, 2s, 4s) hanya untuk error koneksi, timeout, 5xx.
  RETRY_MAX_ATTEMPTS = total kirim: nilai 3 berarti 1 kirim awal + 2 ulang (jeda 1s, 2s);
  jeda 4s dipakai bila nilainya 4.
- 200 "duplicate" dari consumer = berhasil.
- Gagal total -> outbox/failed/{request_id}.json + .meta.json; `resend` mengirim ulang dengan request_id sama.

## Perintah
- uv run uvicorn producer_service.main:app --port 8000
- uv run producer send samples/pole_sample.json --pole-id P-001
- uv run producer resend --all
- uv run producer status <request_id>
- uv run producer jobs                     # ringkasan + daftar failed & queued > 2 jam
- uv run producer jobs --status failed     # daftar satu status
- uv run producer jobs --stale-hours 4     # ubah batas "tertahan"
  Exit: 0 aman, 1 consumer tidak terjangkau, 3 ada yang perlu dicek.

## Referensi
PRD — Integrasi Parameter Pole: Producer-Service & Consumer-Service
