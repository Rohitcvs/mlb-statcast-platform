"""A polite HTTP client: identifies itself, spaces out requests, and retries transient failures with backoff."""

import logging
import time

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from pipeline.common import config

log = logging.getLogger(__name__)


def polite_session(retries: int = 5, backoff_factor: float = 2.0) -> requests.Session:
    """Session that retries 429/5xx and connection errors, waiting 2s, 4s, 8s, ... (honouring Retry-After)."""
    retry = Retry(
        total=retries,
        backoff_factor=backoff_factor,
        status_forcelist=(429, 500, 502, 503, 504),
        allowed_methods=("GET",),
        respect_retry_after_header=True,
    )
    session = requests.Session()
    session.headers["User-Agent"] = config.USER_AGENT
    session.mount("https://", HTTPAdapter(max_retries=retry))
    session.mount("http://", HTTPAdapter(max_retries=retry))
    return session


class Pacer:
    """Guarantees at least `interval` seconds between the start of consecutive requests."""

    def __init__(self, interval: float, clock=time.monotonic, sleep=time.sleep):
        self.interval = interval
        self._clock = clock
        self._sleep = sleep
        self._last: float | None = None

    def wait(self) -> None:
        if self._last is not None:
            remaining = self.interval - (self._clock() - self._last)
            if remaining > 0:
                self._sleep(remaining)
        self._last = self._clock()


def get(session: requests.Session, url: str, pacer: Pacer | None = None, timeout: float = 120) -> requests.Response:
    if pacer is not None:
        pacer.wait()
    response = session.get(url, timeout=timeout)
    response.raise_for_status()
    return response
