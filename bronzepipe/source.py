"""Source API client with cursor pagination and retries."""
from __future__ import annotations

import random
import time
from collections import Counter
from typing import Callable, Iterator

import requests

RETRY_STATUS = {429, 502, 503, 504}


class SourceError(Exception):
    pass


class SourceClient:
    def __init__(self, base_url: str, *, max_attempts: int = 6, backoff_base: float = 0.5,
                 backoff_cap: float = 20.0, timeout: float = 15.0,
                 sleep: Callable[[float], None] = time.sleep) -> None:
        self.base_url = base_url.rstrip("/")
        self.max_attempts, self.backoff_base, self.backoff_cap = max_attempts, backoff_base, backoff_cap
        self.timeout, self._sleep = timeout, sleep
        self._jitter = random.Random()
        self._http = requests.Session()
        self.stats: Counter[str] = Counter()

    def pages(self, table: str, updated_since: str | None = None, cursor: str | None = None,
              limit: int = 50) -> Iterator[tuple[list[dict], str | None]]:
        while True:
            params: dict = {"limit": limit}
            if updated_since:
                params["updated_since"] = updated_since
            if cursor:
                params["cursor"] = cursor
            body = self._get(f"/v1/{table}", params)
            cursor = body.get("next_cursor")
            yield body["data"], cursor
            if not cursor:
                return

    def _get(self, path: str, params: dict) -> dict:
        reason: object = "no attempt made"
        for attempt in range(1, self.max_attempts + 1):
            retry_after = None
            try:
                response = self._http.get(self.base_url + path, params=params, timeout=self.timeout)
            except (requests.ConnectionError, requests.Timeout) as exc:
                reason = exc
            else:
                if response.status_code not in RETRY_STATUS:
                    if response.status_code >= 400:
                        raise SourceError(f"GET {path} returned {response.status_code}")
                    return response.json()
                reason = f"HTTP {response.status_code}"
                retry_after = response.headers.get("Retry-After")
            if attempt < self.max_attempts:
                self.stats["retries"] += 1
                delay = min(self.backoff_cap, self.backoff_base * 2 ** (attempt - 1)) * self._jitter.uniform(0.5, 1.0)
                if retry_after and retry_after.replace(".", "", 1).isdigit():
                    delay = max(delay, float(retry_after))
                self._sleep(delay)
        raise SourceError(f"GET {path} failed after {self.max_attempts} attempts: {reason}")
