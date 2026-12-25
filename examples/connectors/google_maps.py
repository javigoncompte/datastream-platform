"""Optional third-party connector example: Google Maps Geocoding & Places API.

Moved out of core/adapter packages so SDK installs stay lean and free of
domain-specific SaaS dependencies. Inject any SecretProvider (e.g.
EnvironmentSecretProvider or DatabricksSecretProvider) to supply the API key.
"""

from __future__ import annotations

import json
from typing import Any

import requests
from requests.adapters import HTTPAdapter
from urllib3.util.retry import Retry

from dataplatform.core.secret_provider import (
    EnvironmentSecretProvider,
    SecretProvider,
)


class GoogleMapsConnector:
    """HTTP client with bounded retries and explicit timeouts for Google Maps APIs."""

    def __init__(
        self,
        api_key: str | None = None,
        *,
        secret_provider: SecretProvider | None = None,
        secret_key: str = "google-maps",
        timeout_seconds: float = 15.0,
    ) -> None:
        provider = secret_provider or EnvironmentSecretProvider()
        resolved_key = api_key or provider.get_secret(secret_key)
        if not resolved_key:
            raise ValueError("Google Maps API key is required.")

        self._api_key = resolved_key
        self._timeout_seconds = timeout_seconds
        self._session = requests.Session()
        retries = Retry(
            total=5,
            backoff_factor=1.0,
            status_forcelist=[429, 500, 502, 503, 504],
            allowed_methods=["GET", "POST"],
        )
        adapter = HTTPAdapter(max_retries=retries, pool_connections=50, pool_maxsize=50)
        self._session.mount("https://", adapter)
        self._maps_api_url = "https://maps.googleapis.com/maps/api"
        self._places_api_url = "https://places.googleapis.com/v1"

    def _get(
        self, base_url: str, endpoint: str, params: dict[str, Any]
    ) -> dict[str, Any]:
        request_params = {**params, "key": self._api_key}
        response = self._session.get(
            f"{base_url}/{endpoint}",
            params=request_params,
            timeout=self._timeout_seconds,
        )
        response.raise_for_status()
        payload: dict[str, Any] = response.json()
        if payload.get("status") != "OK":
            raise RuntimeError(
                f"Google Maps API error: {payload.get('status')} - "
                f"{payload.get('error_message')}"
            )
        return payload

    def _post(
        self,
        base_url: str,
        endpoint: str,
        payload: dict[str, Any],
        headers: dict[str, str] | None = None,
    ) -> dict[str, Any]:
        request_headers = {**(headers or {}), "X-Goog-Api-Key": self._api_key}
        response = self._session.post(
            f"{base_url}/{endpoint}",
            data=json.dumps(payload),
            headers=request_headers,
            timeout=self._timeout_seconds,
        )
        response.raise_for_status()
        result: dict[str, Any] = response.json()
        return result

    def get_lat_lon(self, address: str) -> tuple[float | None, float | None]:
        """Resolve an address to (latitude, longitude), or (None, None) if missing."""
        data = self._get(self._maps_api_url, "geocode/json", {"address": address})
        results = data.get("results", [])
        if not results:
            return None, None
        location = results[0]["geometry"]["location"]
        return float(location["lat"]), float(location["lng"])

    def get_nearby_places(
        self,
        lat: float,
        lon: float,
        types: list[str],
        fields: list[str],
        radius: float = 11265.0,
    ) -> list[dict[str, Any]]:
        """Query Google Places v1 searchNearby within a circular radius in meters."""
        payload = {
            "includedPrimaryTypes": types,
            "locationRestriction": {
                "circle": {
                    "center": {"latitude": lat, "longitude": lon},
                    "radius": radius,
                }
            },
        }
        headers = {
            "Content-Type": "application/json",
            "X-Goog-FieldMask": ",".join(fields),
        }
        data = self._post(self._places_api_url, "places:searchNearby", payload, headers)
        return list(data.get("places", []))
