"""Reusable read-only Polymarket client for market discovery and price history."""

from __future__ import annotations

from typing import Any

from http_client import ApiError, ReadOnlyHttpClient, paginate_keyset


GAMMA = "https://gamma-api.polymarket.com"
CLOB = "https://clob.polymarket.com"
DATA = "https://data-api.polymarket.com"


class PolymarketClient:
    def __init__(self, http: ReadOnlyHttpClient) -> None:
        self.http = http

    def sports(self) -> list[dict[str, Any]]:
        payload = self.http.get(f"{GAMMA}/sports")
        return payload if isinstance(payload, list) else []

    def series_by_slug(self, slug: str) -> list[dict[str, Any]]:
        payload = self.http.get(f"{GAMMA}/series", {"slug": slug, "limit": 20})
        return payload if isinstance(payload, list) else []

    def list_events_keyset(self, params: dict[str, Any], *, limit: int = 50, max_pages: int = 5000) -> list[dict[str, Any]]:
        return paginate_keyset(
            self.http,
            f"{GAMMA}/events/keyset",
            params,
            items_key="events",
            limit=limit,
            max_pages=max_pages,
        )

    def event_by_slug(self, slug: str) -> dict[str, Any] | None:
        payload = self.http.get(f"{GAMMA}/events", {"slug": slug, "limit": 5})
        if isinstance(payload, list) and payload:
            return payload[0]
        return None

    def clob_prices_history(self, params: dict[str, Any]) -> dict[str, Any]:
        payload = self.http.get(f"{CLOB}/prices-history", params, allow_statuses={400, 404, 410, 422})
        return payload if isinstance(payload, dict) else {"_body": payload}

    def prices_history(
        self,
        token_id: str,
        *,
        start: int | None = None,
        end: int | None = None,
        interval: str | None = None,
        bucket_seconds: int | None = None,
        limit: int = 10000,
    ) -> dict[str, Any]:
        params: dict[str, Any] = {"token_id": token_id, "limit": limit}
        if interval:
            params["interval"] = interval
        else:
            if start is not None:
                params["start"] = start
            if end is not None:
                params["end"] = end
        if bucket_seconds is not None:
            params["bucket_seconds"] = bucket_seconds
        rows: list[dict[str, Any]] = []
        cursor = None
        pages = 0
        status = 200
        error = None
        while pages < 50:
            page_params = dict(params)
            if cursor:
                page_params["cursor"] = cursor
                page_params.pop("limit", None)
            try:
                payload = self.http.get(f"{DATA}/v2/prices-history", page_params, allow_statuses={400, 404, 422})
            except ApiError as exc:
                return {"status": exc.status, "error": exc.body, "data": rows, "pages": pages}
            pages += 1
            if isinstance(payload, dict) and payload.get("_status"):
                status = int(payload["_status"])
                error = payload.get("_body")
                break
            if not isinstance(payload, dict):
                error = "unexpected payload"
                break
            rows.extend(payload.get("data") or [])
            pagination = payload.get("pagination") or {}
            cursor = pagination.get("next_cursor")
            if not cursor or not pagination.get("has_more"):
                break
        return {"status": status, "error": error, "data": rows, "pages": pages}
