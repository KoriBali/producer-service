from fastapi import FastAPI

from producer_service.api.dispatch import router as dispatch_router
from producer_service.config import configure_logging

configure_logging()

app = FastAPI(title="producer-service")
app.include_router(dispatch_router)
