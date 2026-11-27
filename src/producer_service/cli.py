"""CLI producer: send, resend, status, jobs. Hasil dicetak ke stdout; log ke stderr."""

from pathlib import Path
from typing import Annotated

import httpx
import typer

from producer_service import job_report, outbox
from producer_service.config import Settings, configure_logging
from producer_service.dispatcher import DispatchResult, dispatch, normalize_ids

app = typer.Typer(no_args_is_help=True, add_completion=False)

# Exit code 2 sudah dipakai Click untuk salah pemakaian (opsi tidak valid).
EXIT_ATTENTION = 3


@app.callback()
def main() -> None:
    """Teruskan payload parameter pole ke consumer-service."""
    configure_logging()


def _print(result: DispatchResult) -> None:
    typer.echo(f"{result.request_id} {result.status}")


@app.command()
def send(
    file: Annotated[
        Path, typer.Argument(exists=True, dir_okay=False, help="File JSON payload.")
    ],
    pole_id: Annotated[
        str | None, typer.Option("--pole-id", help="Dikirim sebagai X-Pole-ID.")
    ] = None,
) -> None:
    """Kirim satu file JSON apa adanya."""
    try:
        result = dispatch(file.read_bytes(), pole_id, settings=Settings())
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc
    _print(result)


@app.command()
def resend(
    request_id: Annotated[
        str | None, typer.Argument(help="request_id di outbox/failed.")
    ] = None,
    all_: Annotated[
        bool, typer.Option("--all", help="Kirim ulang semua isi outbox/failed.")
    ] = False,
) -> None:
    """Kirim ulang dari outbox/failed dengan request_id yang sama."""
    if all_ == (request_id is not None):
        raise typer.BadParameter("pakai REQUEST_ID atau --all (salah satu)")
    settings = Settings()
    if all_:
        results = outbox.resend_all(settings)
        if not results:
            typer.echo("outbox/failed kosong", err=True)
        for result in results:
            _print(result)
        return
    try:
        request_id, _ = normalize_ids(request_id, None)
        result = outbox.resend(settings, request_id)
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc
    except FileNotFoundError:
        typer.echo(f"{request_id} tidak ada di outbox/failed", err=True)
        raise typer.Exit(1) from None
    _print(result)


@app.command()
def status(request_id: Annotated[str, typer.Argument()]) -> None:
    """Tanya status job ke consumer (GET /v1/jobs/{request_id})."""
    try:
        request_id, _ = normalize_ids(request_id, None)
    except ValueError as exc:
        raise typer.BadParameter(str(exc)) from exc
    settings = Settings()
    url = f"{settings.consumer_base_url.rstrip('/')}/v1/jobs/{request_id}"
    headers = {"Authorization": f"Bearer {settings.consumer_token.get_secret_value()}"}
    timeout = httpx.Timeout(
        settings.http_read_timeout_s, connect=settings.http_connect_timeout_s
    )
    try:
        response = httpx.get(url, headers=headers, timeout=timeout)
    except httpx.TransportError as exc:
        typer.echo(f"{request_id} error {type(exc).__name__}: {exc}", err=True)
        raise typer.Exit(1) from None
    if response.status_code != 200:
        typer.echo(
            f"{request_id} error HTTP {response.status_code}: {response.text[:200]}",
            err=True,
        )
        raise typer.Exit(1)
    data = response.json()
    typer.echo(f"{data.get('request_id', request_id)} {data.get('status')}")


@app.command()
def jobs(
    status: Annotated[
        str | None,
        typer.Option("--status", help="queued, done, atau failed: daftar satu status."),
    ] = None,
    stale_hours: Annotated[
        float,
        typer.Option(
            "--stale-hours", min=0, help="Batas jam job queued dianggap tertahan."
        ),
    ] = 2.0,
) -> None:
    """Ringkasan job di consumer dan isi outbox/failed.

    Exit 0 bila aman, 1 bila consumer tidak terjangkau, 3 bila ada yang perlu dicek:
    kiriman belum terkirim, job failed, atau job queued melewati --stale-hours.
    """
    settings = Settings()
    if status is not None:
        if status not in job_report.STATUSES:
            raise typer.BadParameter(f"pilih {', '.join(job_report.STATUSES)}")
        try:
            result = job_report.fetch_jobs(settings, status)
        except job_report.ConsumerError as exc:
            typer.echo(f"consumer tidak terjangkau: {exc}", err=True)
            raise typer.Exit(1) from None
        for job in result.jobs:
            typer.echo(job_report.format_job(job))
        if result.truncated:
            typer.echo(f"... {result.truncated} job lain tidak ditampilkan", err=True)
        return

    undelivered = len(outbox.list_failed(settings))
    typer.echo(f"{'outbox/failed (belum terkirim)':<32}{undelivered}")
    try:
        failed = job_report.fetch_jobs(settings, "failed")
        queued = job_report.fetch_jobs(settings, "queued")
        done = job_report.fetch_jobs(settings, "done", limit=0)
    except job_report.ConsumerError as exc:
        typer.echo(f"consumer tidak terjangkau: {exc}", err=True)
        raise typer.Exit(1) from None

    stale = [job for job in queued.jobs if job_report.is_stale(job, stale_hours)]
    typer.echo(f"{'queued':<32}{queued.count}   ({len(stale)} > {stale_hours:g} jam)")
    typer.echo(f"{'done':<32}{done.count}")
    typer.echo(f"{'failed':<32}{failed.count}")
    if failed.jobs:
        typer.echo("\nFAILED")
        for job in failed.jobs:
            typer.echo(job_report.format_job(job))
    if stale:
        typer.echo(f"\nQUEUED > {stale_hours:g} jam")
        for job in stale:
            typer.echo(job_report.format_job(job))
    if undelivered or failed.count or stale:
        raise typer.Exit(EXIT_ATTENTION)
