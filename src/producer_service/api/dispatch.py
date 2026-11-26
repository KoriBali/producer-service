import logging
from functools import lru_cache
from typing import Annotated

from fastapi import APIRouter, Depends, Request
from fastapi.concurrency import run_in_threadpool
from fastapi.responses import JSONResponse

from producer_service.config import Settings
from producer_service.dispatcher import dispatch, normalize_ids

logger = logging.getLogger("producer_service.api")

router = APIRouter()


@lru_cache
def get_settings() -> Settings:
    return Settings()


@router.post("/v1/dispatch", status_code=202)
async def dispatch_payload(
    request: Request,
    settings: Annotated[Settings, Depends(get_settings)],
) -> JSONResponse:
    """Teruskan body mentah ke consumer. Kondisi consumer apa pun tetap dibalas 202."""
    try:
        request_id, pole_id = normalize_ids(
            request.headers.get("x-request-id"), request.headers.get("x-pole-id")
        )
    except ValueError as exc:
        logger.warning("request_id=- 400 %s", exc)
        return JSONResponse(status_code=400, content={"error": str(exc)})

    body = await request.body()
    result = await run_in_threadpool(
        dispatch, body, pole_id, request_id, settings=settings
    )
    return JSONResponse(
        status_code=202,
        content={"request_id": result.request_id, "status": result.status},
    )
