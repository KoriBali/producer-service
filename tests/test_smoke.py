import producer_service


def test_import() -> None:
    assert producer_service is not None


def test_httpx_info_log_silenced() -> None:
    import logging

    from producer_service.config import configure_logging

    configure_logging()
    assert not logging.getLogger("httpx").isEnabledFor(logging.INFO)
