import logging
from pathlib import Path

from pydantic import SecretStr
from pydantic_settings import BaseSettings, SettingsConfigDict


class Settings(BaseSettings):
    model_config = SettingsConfigDict(
        env_file=".env",
        env_file_encoding="utf-8",
        extra="ignore",
    )

    consumer_base_url: str
    consumer_token: SecretStr
    outbox_dir: Path = Path("./outbox")
    http_connect_timeout_s: float = 5.0
    http_read_timeout_s: float = 10.0
    retry_max_attempts: int = 3


def configure_logging() -> None:
    """Log ke stderr; setiap pesan modul ini sudah diawali request_id=..."""
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s %(name)s %(message)s",
    )
    # Log INFO httpx ("HTTP Request: ...") tidak memuat request_id (BE-9);
    # hasil tiap kiriman sudah dicatat dispatcher beserta request_id.
    logging.getLogger("httpx").setLevel(logging.WARNING)
