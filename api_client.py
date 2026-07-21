"""Route manager HTTP API client."""

from __future__ import annotations

from collections.abc import Iterator
from typing import Any

import requests


class RouteAPIError(RuntimeError):
    """Raised when the route manager API returns an invalid response."""


class RouteAPIClient:
    def __init__(self, config: dict[str, Any]) -> None:
        self.base_url = str(config["base_url"]).rstrip("/")
        self.api_config = config["api"]
        self.timeout = float(config.get("request_timeout_seconds", 30))
        self.session = requests.Session()

    def iter_routes(self) -> Iterator[dict[str, Any]]:
        """Yield every route matching query_list filters, page by page."""
        endpoint = self.api_config["query_list"]
        method = str(endpoint.get("method", "POST")).upper()
        if method != "POST":
            raise RouteAPIError("query_list only supports POST")

        url = self.base_url + str(endpoint["url"])
        params = dict(endpoint.get("params", {}))
        page = max(1, int(params.get("page", 1)))
        page_size = max(1, int(params.get("page_size", 100)))

        while True:
            params.update(page=page, page_size=page_size)
            response = self.session.post(url, json=params, timeout=self.timeout)
            response.raise_for_status()
            payload = self._json_object(response)

            if payload.get("code") != 200:
                raise RouteAPIError(
                    f"query_list failed: code={payload.get('code')!r}, "
                    f"message={payload.get('message')!r}"
                )

            data = payload.get("data")
            if not isinstance(data, dict):
                raise RouteAPIError("query_list response data must be an object")
            routes = data.get("list")
            if not isinstance(routes, list):
                raise RouteAPIError("query_list response data.list must be an array")

            for route in routes:
                if not isinstance(route, dict):
                    raise RouteAPIError("query_list route item must be an object")
                if "id" not in route or "name" not in route:
                    raise RouteAPIError("query_list route item requires id and name")
                yield route

            pages = data.get("pages")
            if isinstance(pages, int):
                if page >= pages:
                    break
            elif len(routes) < page_size:
                break

            if not routes:
                break
            page += 1

    @staticmethod
    def _json_object(response: requests.Response) -> dict[str, Any]:
        try:
            payload = response.json()
        except requests.JSONDecodeError as exc:
            raise RouteAPIError("route API returned non-JSON content") from exc
        if not isinstance(payload, dict):
            raise RouteAPIError("route API response must be an object")
        return payload
