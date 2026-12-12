"""Reusable read-only Kalshi client for NBA markets and candlesticks."""

from __future__ import annotations

from typing import Any

from http_client import ApiError, ReadOnlyHttpClient, paginate_cursor


BASE = "https://external-api.kalshi.com/trade-api/v2"
MAX_CANDLE_PERIODS = 5000


class KalshiClient:
    def __init__(self, http: ReadOnlyHttpClient) -> None:
        self.http = http

    def historical_cutoff(self) -> dict[str, Any]:
        payload = self.http.get(f"{BASE}/historical/cutoff")
        return payload if isinstance(payload, dict) else {}

    def series(self, ticker: str) -> dict[str, Any] | None:
        payload = self.http.get(f"{BASE}/series/{ticker}", allow_statuses={404})
        if isinstance(payload, dict) and payload.get("_status") == 404:
            return None
        if isinstance(payload, dict):
            return payload.get("series") or payload
        return None

    def historical_markets(self, series_ticker: str) -> list[dict[str, Any]]:
        return paginate_cursor(
            self.http,
            f"{BASE}/historical/markets",
            {"series_ticker": series_ticker},
            items_key="markets",
            limit=1000,
        )

    def live_markets(self, series_ticker: str) -> list[dict[str, Any]]:
        return paginate_cursor(
            self.http,
            f"{BASE}/markets",
            {"series_ticker": series_ticker},
            items_key="markets",
            limit=1000,
        )

    def events(self, series_ticker: str) -> list[dict[str, Any]]:
        return paginate_cursor(
            self.http,
            f"{BASE}/events",
            {"series_ticker": series_ticker},
            items_key="events",
            limit=200,
        )

    def candlesticks(
        self,
        ticker: str,
        *,
        start_ts: int,
        end_ts: int,
        period_interval: int,
        series_ticker: str = "KXNBAGAME",
        historical: bool = True,
    ) -> dict[str, Any]:
        if period_interval not in {1, 60, 1440}:
            raise ValueError("period_interval must be 1, 60, or 1440")
        candles: list[dict[str, Any]] = []
        errors: list[dict[str, Any]] = []
        windows = list(_candle_windows(start_ts, end_ts, period_interval))
        for window_start, window_end in windows:
            path = (
                f"{BASE}/historical/markets/{ticker}/candlesticks"
                if historical
                else f"{BASE}/series/{series_ticker}/markets/{ticker}/candlesticks"
            )
            params = {"start_ts": window_start, "end_ts": window_end, "period_interval": period_interval}
            try:
                payload = self.http.get(path, params, allow_statuses={400, 404})
            except ApiError as exc:
                errors.append({"status": exc.status, "body": exc.body, "start_ts": window_start, "end_ts": window_end})
                continue
            if isinstance(payload, dict) and payload.get("_status"):
                errors.append(
                    {
                        "status": payload["_status"],
                        "body": payload.get("_body"),
                        "start_ts": window_start,
                        "end_ts": window_end,
                    }
                )
                continue
            if isinstance(payload, dict):
                candles.extend(payload.get("candlesticks") or [])
        return {"candlesticks": _dedupe_candles(candles), "errors": errors, "windows": len(windows)}

    def candlesticks_raw(
        self,
        ticker: str,
        *,
        start_ts: int,
        end_ts: int,
        period_interval: int,
        historical: bool = True,
        series_ticker: str = "KXNBAGAME",
    ) -> dict[str, Any]:
        path = (
            f"{BASE}/historical/markets/{ticker}/candlesticks"
            if historical
            else f"{BASE}/series/{series_ticker}/markets/{ticker}/candlesticks"
        )
        payload = self.http.get(
            path,
            {"start_ts": start_ts, "end_ts": end_ts, "period_interval": period_interval},
            allow_statuses={400, 404},
        )
        return payload if isinstance(payload, dict) else {"_body": payload}


def _candle_windows(start_ts: int, end_ts: int, period_interval: int) -> list[tuple[int, int]]:
    if end_ts <= start_ts:
        return [(start_ts, end_ts)]
    # Stay under the 5,000-period request limit.
    span = max(period_interval * 60 * (MAX_CANDLE_PERIODS - 10), period_interval * 60)
    windows: list[tuple[int, int]] = []
    cursor = start_ts
    while cursor < end_ts:
        window_end = min(end_ts, cursor + span)
        windows.append((cursor, window_end))
        if window_end >= end_ts:
            break
        cursor = window_end
    return windows or [(start_ts, end_ts)]


def _dedupe_candles(candles: list[dict[str, Any]]) -> list[dict[str, Any]]:
    by_ts: dict[int, dict[str, Any]] = {}
    for candle in candles:
        ts = candle.get("end_period_ts")
        if ts is None:
            continue
        by_ts[int(ts)] = candle
    return [by_ts[key] for key in sorted(by_ts)]
