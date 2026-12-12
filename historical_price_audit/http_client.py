"""Read-only HTTP client with timeouts, retries, rate limits, and structured logs."""

from __future__ import annotations

import json
import logging
import time
from datetime import datetime, timezone
from typing import Any
from urllib.parse import urlparse

import requests


class JsonFormatter(logging.Formatter):
    def format(self, record: logging.LogRecord) -> str:
        payload = {
            "ts": datetime.now(timezone.utc).isoformat(),
            "level": record.levelname,
            "logger": record.name,
            "message": record.getMessage(),
        }
        extra = getattr(record, "fields", None)
        if isinstance(extra, dict):
            payload.update(extra)
        if record.exc_info:
            payload["exc"] = self.formatException(record.exc_info)
        return json.dumps(payload, default=str)


def configure_logging(log_path: str | None = None, level: int = logging.INFO) -> logging.Logger:
    logger = logging.getLogger("historical_price_audit")
    logger.setLevel(level)
    logger.handlers.clear()
    logger.propagate = False
    formatter = JsonFormatter()
    stream = logging.StreamHandler()
    stream.setFormatter(formatter)
    logger.addHandler(stream)
    if log_path:
        file_handler = logging.FileHandler(log_path, encoding="utf-8")
        file_handler.setFormatter(formatter)
        logger.addHandler(file_handler)
    return logger


def log_event(logger: logging.Logger, message: str, **fields: Any) -> None:
    logger.info(message, extra={"fields": fields})


class RateLimiter:
    def __init__(self, min_interval_s: float) -> None:
        self.min_interval_s = min_interval_s
        self._next_allowed = 0.0

    def wait(self) -> None:
        now = time.monotonic()
        delay = self._next_allowed - now
        if delay > 0:
            time.sleep(delay)
        self._next_allowed = time.monotonic() + self.min_interval_s


class ApiError(Exception):
    def __init__(self, message: str, *, status: int | None = None, url: str = "", body: str = "") -> None:
        super().__init__(message)
        self.status = status
        self.url = url
        self.body = body


class ReadOnlyHttpClient:
    """GET-only HTTP client. Rejects any non-read method."""

    RETRY_STATUSES = {408, 425, 429, 500, 502, 503, 504}

    def __init__(
        self,
        *,
        name: str,
        timeout: tuple[float, float] = (10.0, 45.0),
        max_retries: int = 5,
        min_interval_s: float = 0.15,
        logger: logging.Logger | None = None,
        user_agent: str = "tradelab-ai-historical-price-audit/1.0",
    ) -> None:
        self.name = name
        self.timeout = timeout
        self.max_retries = max_retries
        self.limiter = RateLimiter(min_interval_s)
        self.logger = logger or logging.getLogger("historical_price_audit")
        self.session = requests.Session()
        self.session.headers.update({"User-Agent": user_agent, "Accept": "application/json"})
        self.request_count = 0
        self.error_count = 0
        self.errors: list[dict[str, Any]] = []

    def get(self, url: str, params: dict[str, Any] | None = None, *, allow_statuses: set[int] | None = None) -> Any:
        return self.request("GET", url, params=params, allow_statuses=allow_statuses)

    def request(
        self,
        method: str,
        url: str,
        params: dict[str, Any] | None = None,
        *,
        allow_statuses: set[int] | None = None,
    ) -> Any:
        if method.upper() != "GET":
            raise ApiError(f"Refusing non-read method {method}", url=url)

        allowed = allow_statuses or set()
        last_error: Exception | None = None
        for attempt in range(1, self.max_retries + 1):
            self.limiter.wait()
            self.request_count += 1
            started = time.monotonic()
            try:
                response = self.session.get(url, params=params, timeout=self.timeout)
            except (requests.Timeout, requests.ConnectionError) as exc:
                last_error = exc
                self._record_error(url, params, None, str(exc), attempt)
                self._sleep_backoff(attempt, None)
                continue

            elapsed_ms = int((time.monotonic() - started) * 1000)
            host = urlparse(url).netloc
            if response.status_code in self.RETRY_STATUSES and attempt < self.max_retries:
                self._record_error(url, params, response.status_code, response.text[:400], attempt)
                retry_after = response.headers.get("Retry-After")
                self._sleep_backoff(attempt, retry_after)
                continue

            if response.status_code >= 400 and response.status_code not in allowed:
                self.error_count += 1
                body = response.text[:600]
                self.errors.append(
                    {
                        "platform": self.name,
                        "url": url,
                        "params": _safe_params(params),
                        "status": response.status_code,
                        "body": body,
                        "attempt": attempt,
                    }
                )
                log_event(
                    self.logger,
                    "http_error",
                    platform=self.name,
                    host=host,
                    path=urlparse(url).path,
                    status=response.status_code,
                    attempt=attempt,
                    elapsed_ms=elapsed_ms,
                )
                raise ApiError(
                    f"{self.name} GET {urlparse(url).path} failed with {response.status_code}",
                    status=response.status_code,
                    url=response.url,
                    body=body,
                )

            log_event(
                self.logger,
                "http_get",
                platform=self.name,
                host=host,
                path=urlparse(url).path,
                status=response.status_code,
                attempt=attempt,
                elapsed_ms=elapsed_ms,
            )
            if response.status_code in allowed and response.status_code >= 400:
                return {"_status": response.status_code, "_body": _decode_body(response), "_url": response.url}
            if not response.content:
                return None
            try:
                return response.json()
            except ValueError as exc:
                raise ApiError(f"Invalid JSON from {url}", status=response.status_code, url=response.url, body=response.text[:300]) from exc

        self.error_count += 1
        raise ApiError(f"{self.name} GET failed after retries: {last_error}", url=url, body=str(last_error))

    def _record_error(self, url: str, params: dict[str, Any] | None, status: int | None, body: str, attempt: int) -> None:
        self.errors.append(
            {
                "platform": self.name,
                "url": url,
                "params": _safe_params(params),
                "status": status,
                "body": body[:400],
                "attempt": attempt,
                "retrying": True,
            }
        )
        log_event(
            self.logger,
            "http_retry",
            platform=self.name,
            path=urlparse(url).path,
            status=status,
            attempt=attempt,
        )

    def _sleep_backoff(self, attempt: int, retry_after: str | None) -> None:
        if retry_after:
            try:
                time.sleep(min(float(retry_after), 30.0))
                return
            except ValueError:
                pass
        time.sleep(min(0.6 * (2 ** (attempt - 1)), 12.0))


def _safe_params(params: dict[str, Any] | None) -> dict[str, Any]:
    if not params:
        return {}
    blocked = {"key", "secret", "signature", "token", "authorization"}
    return {k: v for k, v in params.items() if k.lower() not in blocked}


def _decode_body(response: requests.Response) -> Any:
    try:
        return response.json()
    except ValueError:
        return response.text[:600]


def paginate_keyset(
    client: ReadOnlyHttpClient,
    url: str,
    params: dict[str, Any],
    *,
    items_key: str,
    cursor_key: str = "next_cursor",
    cursor_param: str = "after_cursor",
    limit: int = 50,
    max_pages: int = 5000,
) -> list[Any]:
    collected: list[Any] = []
    cursor = None
    seen_cursors: set[str] = set()
    for _ in range(max_pages):
        page_params = dict(params)
        page_params["limit"] = limit
        if cursor:
            page_params[cursor_param] = cursor
        payload = client.get(url, page_params)
        if not isinstance(payload, dict):
            break
        items = payload.get(items_key) or []
        collected.extend(items)
        cursor = payload.get(cursor_key)
        if not cursor or not items:
            break
        if cursor in seen_cursors:
            break
        seen_cursors.add(cursor)
    return collected


def paginate_cursor(
    client: ReadOnlyHttpClient,
    url: str,
    params: dict[str, Any],
    *,
    items_key: str,
    cursor_key: str = "cursor",
    limit: int = 1000,
    max_pages: int = 5000,
) -> list[Any]:
    collected: list[Any] = []
    cursor = None
    seen_cursors: set[str] = set()
    for _ in range(max_pages):
        page_params = dict(params)
        page_params["limit"] = limit
        if cursor:
            page_params["cursor"] = cursor
        payload = client.get(url, page_params)
        if not isinstance(payload, dict):
            break
        items = payload.get(items_key) or []
        collected.extend(items)
        next_cursor = payload.get(cursor_key) or ""
        if not next_cursor or not items:
            break
        if next_cursor in seen_cursors or next_cursor == cursor:
            break
        seen_cursors.add(next_cursor)
        cursor = next_cursor
    return collected
