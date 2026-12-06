"""Unit tests for YouTube ingestion Lambda in src/lambda/fetch_trending.py."""

from __future__ import annotations

import io
import json
import sys
import urllib.error
from datetime import datetime, timezone
from pathlib import Path
from typing import Any
from unittest.mock import MagicMock

import pytest
from botocore.exceptions import ClientError

PROJECT_ROOT = Path(__file__).resolve().parents[1]
LAMBDA_DIR = PROJECT_ROOT / "src" / "lambda"
if str(LAMBDA_DIR) not in sys.path:
    sys.path.insert(0, str(LAMBDA_DIR))

import fetch_trending as ft  # noqa: E402


def test_build_s3_key_format() -> None:
    dt = datetime(2026, 12, 5, 18, 30, 0, tzinfo=timezone.utc)
    key = ft.build_s3_key("US", dt)
    assert key == "raw/year=2026/month=12/day=05/region=US/trending_2026-12-05-18.json"


def test_quota_tracker_enforces_daily_limit() -> None:
    tracker = ft.QuotaTracker(daily_limit=2)
    tracker.ensure_available("2026-12-05", cost=1)
    tracker.record_usage("2026-12-05", cost=2)
    with pytest.raises(ft.QuotaExceededError):
        tracker.ensure_available("2026-12-05", cost=1)


def test_response_cache_hit_skips_http(monkeypatch: pytest.MonkeyPatch) -> None:
    cache = ft.ResponseCache(ttl_seconds=1800)
    now = datetime(2026, 12, 5, 12, 0, 0, tzinfo=timezone.utc)
    sample_payload = {"kind": "youtube#videoListResponse", "items": [{"id": "cached1"}]}
    cache.set("US", sample_payload, now_epoch=now.timestamp())

    def fail_if_called(*args: Any, **kwargs: Any) -> None:
        raise AssertionError("urlopen should not be called on cache hit")

    monkeypatch.setattr(ft.urllib.request, "urlopen", fail_if_called)

    payload, from_cache = ft.fetch_trending_for_region(
        "fake-key",
        "US",
        cache=cache,
        utc_now=now,
    )
    assert from_cache is True
    assert payload["items"][0]["id"] == "cached1"


def test_fetch_retries_on_429_and_succeeds(monkeypatch: pytest.MonkeyPatch) -> None:
    attempts = {"count": 0}
    sleep_calls: list[float] = []

    class FakeResp:
        def __init__(self, body: bytes) -> None:
            self._body = body

        def read(self) -> bytes:
            return self._body

        def __enter__(self) -> FakeResp:
            return self

        def __exit__(self, *args: Any) -> None:
            return None

    def fake_urlopen(req: Any, timeout: float = 15.0) -> FakeResp:
        attempts["count"] += 1
        if attempts["count"] == 1:
            err_body = json.dumps(
                {"error": {"message": "Rate limit", "errors": [{"reason": "rateLimitExceeded"}]}}
            ).encode("utf-8")
            raise urllib.error.HTTPError(
                url="https://example.com",
                code=429,
                msg="Too Many Requests",
                hdrs=None,  # type: ignore[arg-type]
                fp=io.BytesIO(err_body),
            )
        return FakeResp(json.dumps({"kind": "youtube#videoListResponse", "items": [{"id": "ok1"}]}).encode("utf-8"))

    monkeypatch.setattr(ft.urllib.request, "urlopen", fake_urlopen)
    monkeypatch.setattr(ft.time, "sleep", lambda s: sleep_calls.append(s))

    payload, from_cache = ft.fetch_trending_for_region(
        "fake-key",
        "GB",
        max_retries=2,
        base_backoff=0.1,
    )
    assert from_cache is False
    assert payload["items"][0]["id"] == "ok1"
    assert attempts["count"] == 2
    assert len(sleep_calls) == 1


def test_run_ingestion_handles_partial_region_failure(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    mock_s3 = MagicMock()
    mock_s3.get_object.side_effect = ClientError(
        {"Error": {"Code": "NoSuchKey", "Message": "Not Found"}},
        "GetObject",
    )

    def fake_fetch(api_key: str, region: str, **kwargs: Any) -> tuple[dict[str, Any], bool]:
        if region == "DE":
            raise ft.YouTubeAPIError(500, "Upstream error for DE")
        return {"kind": "youtube#videoListResponse", "items": [{"id": f"vid_{region}"}]}, False

    monkeypatch.setattr(ft, "fetch_trending_for_region", fake_fetch)

    summary = ft.run_ingestion(
        regions=("US", "DE", "JP"),
        api_key="test-key",
        raw_bucket="test-raw-bucket",
        local_output_dir=tmp_path,
        s3_client=mock_s3,
        fetched_at=datetime(2026, 12, 5, 12, 0, 0, tzinfo=timezone.utc),
    )

    assert summary["statusCode"] == 207
    assert summary["regions_succeeded"] == 2
    assert summary["regions_failed"] == 1
    assert summary["failed"][0]["region"] == "DE"
    assert (tmp_path / "raw/year=2026/month=12/day=05/region=US/trending_2026-12-05-12.json").exists()
    assert (tmp_path / "raw/year=2026/month=12/day=05/region=JP/trending_2026-12-05-12.json").exists()
