from pathlib import Path

import pytest

from producer_service.config import Settings

BASE_URL = "http://consumer.test"
JOBS_URL = f"{BASE_URL}/v1/jobs"
TOKEN = "test-token"
SAMPLE = Path(__file__).resolve().parent.parent / "samples" / "pole_sample.json"


@pytest.fixture
def settings(tmp_path: Path) -> Settings:
    return Settings(
        consumer_base_url=BASE_URL,
        consumer_token=TOKEN,
        outbox_dir=tmp_path / "outbox",
        _env_file=None,
    )


@pytest.fixture
def sleeps() -> list[float]:
    """Pengganti time.sleep: mencatat jeda retry tanpa benar-benar menunggu."""
    return []


@pytest.fixture
def fake_sleep(sleeps: list[float]):
    return sleeps.append
