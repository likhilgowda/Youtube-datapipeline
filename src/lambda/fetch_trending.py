"""AWS Lambda ingestion handler for YouTube Data API v3 trending videos.

Fetches the top trending videos (chart=mostPopular, maxResults=50) across
10 target regions, enforces daily API quota limits (10,000 units/day),
applies exponential backoff and response caching, logs any failed regions,
and writes raw JSON payloads to Amazon S3 partitioned by date and region.
"""

from __future__ import annotations

import argparse
import json
import logging
import os
import random
import sys
import time
import urllib.error
import urllib.parse
import urllib.request
from dataclasses import dataclass, field
from datetime import datetime, timezone
from pathlib import Path
from typing import Any

import boto3
from botocore.config import Config
from botocore.exceptions import ClientError

# ---------------------------------------------------------------------------
# Configuration & Constants
# ---------------------------------------------------------------------------

REGIONS: tuple[str, ...] = ("US", "IN", "GB", "DE", "FR", "JP", "KR", "BR", "CA", "AU")
YOUTUBE_VIDEOS_URL = "https://www.googleapis.com/youtube/v3/videos"
YOUTUBE_PARTS = "snippet,statistics,contentDetails,topicDetails"
DEFAULT_MAX_RESULTS = 50
DEFAULT_DAILY_QUOTA_LIMIT = 10_000
VIDEOS_LIST_QUOTA_COST = 1
DEFAULT_CACHE_TTL_SECONDS = 1800
DEFAULT_MAX_RETRIES = 4
DEFAULT_BASE_BACKOFF_SECONDS = 1.0
MAX_BACKOFF_SECONDS = 32.0
RETRYABLE_HTTP_CODES = frozenset({429, 500, 502, 503, 504})
QUOTA_EXCEEDED_REASONS = frozenset({"quotaExceeded", "dailyLimitExceeded", "dailyLimitExceededUnreg"})

logger = logging.getLogger("youtube_trending.ingest")


def configure_logging(level_name: str | None = None) -> None:
    """Configure structured logging for Lambda and local CLI execution."""
    resolved = (level_name or os.environ.get("LOG_LEVEL", "INFO")).upper()
    level = getattr(logging, resolved, logging.INFO)
    if not logging.getLogger().handlers:
        logging.basicConfig(
            level=level,
            format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
        )
    logger.setLevel(level)


# ---------------------------------------------------------------------------
# Exceptions
# ---------------------------------------------------------------------------


class IngestionError(Exception):
    """Base exception for YouTube ingestion failures."""


class QuotaExceededError(IngestionError):
    """Raised when the YouTube Data API daily quota limit is reached or exceeded."""


class YouTubeAPIError(IngestionError):
    """Raised when the YouTube Data API returns a non-retryable error."""

    def __init__(self, status_code: int, message: str, reason: str | None = None) -> None:
        super().__init__(message)
        self.status_code = status_code
        self.reason = reason


# ---------------------------------------------------------------------------
# Quota Tracking & Caching
# ---------------------------------------------------------------------------


@dataclass
class QuotaTracker:
    """Tracks daily YouTube Data API v3 quota usage (default 10,000 units/day).

    Persists daily usage state in S3 when a bucket and client are configured so
    scheduled invocations within the same UTC day share the same quota ledger.
    """

    daily_limit: int = DEFAULT_DAILY_QUOTA_LIMIT
    s3_client: Any | None = None
    bucket: str | None = None
    _usage_by_date: dict[str, int] = field(default_factory=dict)

    @staticmethod
    def _quota_key(utc_date: str) -> str:
        return f"_metadata/quota/{utc_date}.json"

    def get_used(self, utc_date: str) -> int:
        """Return total quota units consumed for the given UTC date (YYYY-MM-DD)."""
        if utc_date in self._usage_by_date:
            return self._usage_by_date[utc_date]

        if self.s3_client is not None and self.bucket:
            key = self._quota_key(utc_date)
            try:
                response = self.s3_client.get_object(Bucket=self.bucket, Key=key)
                payload = json.loads(response["Body"].read().decode("utf-8"))
                used = int(payload.get("units_used", 0))
                self._usage_by_date[utc_date] = used
                return used
            except ClientError as exc:
                error_code = exc.response.get("Error", {}).get("Code", "")
                if error_code not in ("NoSuchKey", "404"):
                    logger.warning("Could not read quota state s3://%s/%s: %s", self.bucket, key, exc)

        self._usage_by_date[utc_date] = 0
        return 0

    def ensure_available(self, utc_date: str, cost: int = VIDEOS_LIST_QUOTA_COST) -> None:
        """Verify that consuming `cost` units does not exceed the daily quota limit."""
        used = self.get_used(utc_date)
        if used + cost > self.daily_limit:
            raise QuotaExceededError(
                f"Daily YouTube API quota exhausted for {utc_date}: "
                f"{used}/{self.daily_limit} units used, requested {cost}."
            )

    def record_usage(self, utc_date: str, cost: int = VIDEOS_LIST_QUOTA_COST) -> int:
        """Record consumed quota units in memory and persist best-effort to S3."""
        updated = self.get_used(utc_date) + cost
        self._usage_by_date[utc_date] = updated

        if self.s3_client is not None and self.bucket:
            key = self._quota_key(utc_date)
            body = json.dumps(
                {
                    "utc_date": utc_date,
                    "units_used": updated,
                    "daily_limit": self.daily_limit,
                    "updated_at": datetime.now(timezone.utc).isoformat(),
                },
                indent=2,
            ).encode("utf-8")
            try:
                self.s3_client.put_object(
                    Bucket=self.bucket,
                    Key=key,
                    Body=body,
                    ContentType="application/json",
                )
            except ClientError as exc:
                logger.warning("Failed to persist quota state s3://%s/%s: %s", self.bucket, key, exc)

        return updated


@dataclass
class ResponseCache:
    """TTL cache for YouTube API responses (in-memory + optional S3 backing)."""

    ttl_seconds: int = DEFAULT_CACHE_TTL_SECONDS
    s3_client: Any | None = None
    bucket: str | None = None
    _memory: dict[str, tuple[float, dict[str, Any]]] = field(default_factory=dict)

    @staticmethod
    def _cache_key(region: str) -> str:
        return f"_metadata/cache/region={region}/latest.json"

    def get(self, region: str, now_epoch: float | None = None) -> dict[str, Any] | None:
        """Return a cached response for `region` if within TTL, else None."""
        if self.ttl_seconds <= 0:
            return None

        now = now_epoch if now_epoch is not None else time.time()
        entry = self._memory.get(region)
        if entry is not None:
            cached_at, payload = entry
            if now - cached_at < self.ttl_seconds:
                return payload
            self._memory.pop(region, None)

        if self.s3_client is not None and self.bucket:
            key = self._cache_key(region)
            try:
                response = self.s3_client.get_object(Bucket=self.bucket, Key=key)
                envelope = json.loads(response["Body"].read().decode("utf-8"))
                cached_at = float(envelope.get("cached_at_epoch", 0))
                if now - cached_at < self.ttl_seconds and isinstance(envelope.get("payload"), dict):
                    payload = envelope["payload"]
                    self._memory[region] = (cached_at, payload)
                    return payload
            except ClientError as exc:
                error_code = exc.response.get("Error", {}).get("Code", "")
                if error_code not in ("NoSuchKey", "404"):
                    logger.debug("Cache miss/error for s3://%s/%s: %s", self.bucket, key, exc)

        return None

    def set(self, region: str, payload: dict[str, Any], now_epoch: float | None = None) -> None:
        """Store a response for `region` in memory and optionally in S3."""
        if self.ttl_seconds <= 0:
            return

        now = now_epoch if now_epoch is not None else time.time()
        self._memory[region] = (now, payload)

        if self.s3_client is not None and self.bucket:
            key = self._cache_key(region)
            body = json.dumps(
                {"cached_at_epoch": now, "region": region, "payload": payload}
            ).encode("utf-8")
            try:
                self.s3_client.put_object(
                    Bucket=self.bucket,
                    Key=key,
                    Body=body,
                    ContentType="application/json",
                )
            except ClientError as exc:
                logger.warning("Failed to write S3 cache s3://%s/%s: %s", self.bucket, key, exc)


# ---------------------------------------------------------------------------
# YouTube API Client Helpers
# ---------------------------------------------------------------------------


def build_s3_key(region: str, fetched_at: datetime) -> str:
    """Build the partitioned S3 object key required by the pipeline.

    Format:
        raw/year=YYYY/month=MM/day=DD/region=XX/trending_YYYY-MM-DD-HH.json
    """
    utc_dt = fetched_at.astimezone(timezone.utc)
    return (
        f"raw/year={utc_dt:%Y}/month={utc_dt:%m}/day={utc_dt:%d}/"
        f"region={region}/trending_{utc_dt:%Y-%m-%d-%H}.json"
    )


def _extract_api_error_details(raw_body: bytes) -> tuple[str, str | None]:
    """Parse error message and reason from a YouTube Data API error JSON body."""
    try:
        parsed = json.loads(raw_body.decode("utf-8"))
        err = parsed.get("error", {})
        message = err.get("message", raw_body.decode("utf-8", errors="replace"))
        errors_list = err.get("errors") or []
        reason = errors_list[0].get("reason") if errors_list and isinstance(errors_list[0], dict) else None
        return str(message), reason
    except (ValueError, UnicodeDecodeError):
        return raw_body.decode("utf-8", errors="replace"), None


def _compute_backoff_delay(attempt: int, base_backoff: float) -> float:
    """Calculate exponential backoff with jitter for retry attempt `attempt` (0-indexed)."""
    raw_delay = min(MAX_BACKOFF_SECONDS, base_backoff * (2**attempt))
    jitter = random.uniform(0.5, 1.0)
    return raw_delay * jitter


def fetch_trending_for_region(
    api_key: str,
    region: str,
    *,
    max_results: int = DEFAULT_MAX_RESULTS,
    max_retries: int = DEFAULT_MAX_RETRIES,
    base_backoff: float = DEFAULT_BASE_BACKOFF_SECONDS,
    timeout_seconds: float = 15.0,
    quota_tracker: QuotaTracker | None = None,
    cache: ResponseCache | None = None,
    utc_now: datetime | None = None,
) -> tuple[dict[str, Any], bool]:
    """Fetch trending videos for a single region with caching, quota check, and backoff.

    Returns:
        Tuple of (youtube_api_response_dict, from_cache_flag).
    """
    now = (utc_now or datetime.now(timezone.utc)).astimezone(timezone.utc)
    utc_date = f"{now:%Y-%m-%d}"

    if cache is not None:
        cached_payload = cache.get(region, now_epoch=now.timestamp())
        if cached_payload is not None:
            logger.info("Cache hit for region=%s; skipping YouTube API call.", region)
            return cached_payload, True

    params = urllib.parse.urlencode(
        {
            "part": YOUTUBE_PARTS,
            "chart": "mostPopular",
            "regionCode": region,
            "maxResults": str(max_results),
            "key": api_key,
        }
    )
    url = f"{YOUTUBE_VIDEOS_URL}?{params}"
    request = urllib.request.Request(
        url,
        headers={"Accept": "application/json", "User-Agent": "youtube-trending-pipeline/1.0"},
        method="GET",
    )

    last_exc: Exception | None = None
    for attempt in range(max_retries + 1):
        if quota_tracker is not None:
            quota_tracker.ensure_available(utc_date, cost=VIDEOS_LIST_QUOTA_COST)

        try:
            with urllib.request.urlopen(request, timeout=timeout_seconds) as resp:
                if quota_tracker is not None:
                    used = quota_tracker.record_usage(utc_date, cost=VIDEOS_LIST_QUOTA_COST)
                    logger.debug("Quota units used today (%s): %d", utc_date, used)
                payload = json.loads(resp.read().decode("utf-8"))
                if cache is not None:
                    cache.set(region, payload, now_epoch=now.timestamp())
                return payload, False

        except urllib.error.HTTPError as exc:
            error_body = exc.read() if exc.fp is not None else b""
            message, reason = _extract_api_error_details(error_body)

            if quota_tracker is not None:
                quota_tracker.record_usage(utc_date, cost=VIDEOS_LIST_QUOTA_COST)

            if reason in QUOTA_EXCEEDED_REASONS:
                raise QuotaExceededError(
                    f"YouTube API quota exceeded while fetching region={region}: {message}"
                ) from exc

            is_rate_limit = exc.code == 403 and reason in {"rateLimitExceeded", "userRateLimitExceeded"}
            if (exc.code in RETRYABLE_HTTP_CODES or is_rate_limit) and attempt < max_retries:
                delay = _compute_backoff_delay(attempt, base_backoff)
                logger.warning(
                    "Retryable HTTP %d (reason=%s) for region=%s on attempt %d/%d; sleeping %.2fs",
                    exc.code,
                    reason,
                    region,
                    attempt + 1,
                    max_retries + 1,
                    delay,
                )
                time.sleep(delay)
                last_exc = exc
                continue

            raise YouTubeAPIError(
                status_code=exc.code,
                message=f"YouTube API HTTP {exc.code} for region={region}: {message}",
                reason=reason,
            ) from exc

        except (urllib.error.URLError, TimeoutError, json.JSONDecodeError) as exc:
            last_exc = exc
            if attempt < max_retries:
                delay = _compute_backoff_delay(attempt, base_backoff)
                logger.warning(
                    "Transient network/parse error for region=%s on attempt %d/%d (%s); sleeping %.2fs",
                    region,
                    attempt + 1,
                    max_retries + 1,
                    exc,
                    delay,
                )
                time.sleep(delay)
                continue
            raise IngestionError(
                f"Failed to fetch region={region} after {max_retries + 1} attempts: {exc}"
            ) from exc

    raise IngestionError(f"Exhausted retries for region={region}: {last_exc}")


# ---------------------------------------------------------------------------
# Persistence Helpers
# ---------------------------------------------------------------------------


def build_raw_document(
    api_payload: dict[str, Any],
    region: str,
    fetched_at: datetime,
    *,
    from_cache: bool = False,
) -> dict[str, Any]:
    """Wrap the raw YouTube API v3 response with pipeline metadata."""
    utc_dt = fetched_at.astimezone(timezone.utc)
    return {
        "kind": api_payload.get("kind", "youtube#videoListResponse"),
        "etag": api_payload.get("etag"),
        "pageInfo": api_payload.get("pageInfo", {}),
        "items": api_payload.get("items", []),
        "pipeline_metadata": {
            "region": region,
            "fetched_at": utc_dt.strftime("%Y-%m-%dT%H:%M:%SZ"),
            "fetched_date": utc_dt.strftime("%Y-%m-%d"),
            "api_parts": YOUTUBE_PARTS,
            "item_count": len(api_payload.get("items", [])),
            "from_cache": from_cache,
        },
    }


def write_raw_payload(
    document: dict[str, Any],
    s3_key: str,
    *,
    s3_client: Any | None = None,
    raw_bucket: str | None = None,
    local_output_dir: Path | None = None,
) -> str:
    """Persist raw JSON payload to S3 and/or a local directory."""
    serialized = json.dumps(document, ensure_ascii=False).encode("utf-8")
    destinations: list[str] = []

    if s3_client is not None and raw_bucket:
        s3_client.put_object(
            Bucket=raw_bucket,
            Key=s3_key,
            Body=serialized,
            ContentType="application/json",
        )
        destinations.append(f"s3://{raw_bucket}/{s3_key}")

    if local_output_dir is not None:
        target_path = local_output_dir / s3_key
        target_path.parent.mkdir(parents=True, exist_ok=True)
        target_path.write_bytes(serialized)
        destinations.append(str(target_path))

    if not destinations:
        raise IngestionError("No output destination configured (set RAW_BUCKET or local_output_dir).")

    return destinations[0]


# ---------------------------------------------------------------------------
# Orchestration & Lambda Handler
# ---------------------------------------------------------------------------


def _create_s3_client(aws_region: str) -> Any:
    """Create a configured boto3 S3 client with adaptive retries."""
    retry_config = Config(
        retries={"total_max_attempts": 3, "mode": "adaptive"},
        connect_timeout=5,
        read_timeout=15,
    )
    return boto3.client("s3", region_name=aws_region, config=retry_config)


def run_ingestion(
    *,
    regions: tuple[str, ...] = REGIONS,
    api_key: str | None = None,
    raw_bucket: str | None = None,
    aws_region: str | None = None,
    max_results: int | None = None,
    daily_quota_limit: int | None = None,
    cache_ttl_seconds: int | None = None,
    max_retries: int | None = None,
    base_backoff: float | None = None,
    local_output_dir: Path | None = None,
    dry_run: bool = False,
    s3_client: Any | None = None,
    fetched_at: datetime | None = None,
) -> dict[str, Any]:
    """Execute ingestion across all configured regions and return a structured summary."""
    configure_logging()

    resolved_api_key = api_key or os.environ.get("YOUTUBE_API_KEY", "").strip()
    if not resolved_api_key:
        raise ValueError("YOUTUBE_API_KEY environment variable must be set.")

    resolved_aws_region = aws_region or os.environ.get("AWS_REGION", "us-east-1")
    resolved_bucket = raw_bucket if raw_bucket is not None else os.environ.get("RAW_BUCKET", "").strip()
    resolved_max_results = max_results or int(os.environ.get("YOUTUBE_MAX_RESULTS", DEFAULT_MAX_RESULTS))
    resolved_quota_limit = daily_quota_limit or int(
        os.environ.get("DAILY_QUOTA_LIMIT", DEFAULT_DAILY_QUOTA_LIMIT)
    )
    resolved_cache_ttl = (
        cache_ttl_seconds
        if cache_ttl_seconds is not None
        else int(os.environ.get("CACHE_TTL_SECONDS", DEFAULT_CACHE_TTL_SECONDS))
    )
    resolved_retries = (
        max_retries if max_retries is not None else int(os.environ.get("MAX_RETRIES", DEFAULT_MAX_RETRIES))
    )
    resolved_backoff = (
        base_backoff
        if base_backoff is not None
        else float(os.environ.get("BASE_BACKOFF_SECONDS", DEFAULT_BASE_BACKOFF_SECONDS))
    )

    if not dry_run and not local_output_dir and not resolved_bucket:
        raise ValueError("RAW_BUCKET environment variable must be set when not running in dry-run/local mode.")

    client = s3_client
    if client is None and resolved_bucket and not dry_run:
        client = _create_s3_client(resolved_aws_region)

    now = (fetched_at or datetime.now(timezone.utc)).astimezone(timezone.utc)
    utc_date = f"{now:%Y-%m-%d}"

    quota_tracker = QuotaTracker(
        daily_limit=resolved_quota_limit,
        s3_client=client,
        bucket=resolved_bucket or None,
    )
    cache = ResponseCache(
        ttl_seconds=resolved_cache_ttl,
        s3_client=client,
        bucket=resolved_bucket or None,
    )

    succeeded: list[dict[str, Any]] = []
    failed: list[dict[str, str]] = []
    quota_exhausted = False

    logger.info(
        "Starting YouTube trending ingestion for %d regions at %s",
        len(regions),
        now.strftime("%Y-%m-%dT%H:%M:%SZ"),
    )

    for region in regions:
        if quota_exhausted:
            failed.append({"region": region, "error": "Skipped due to daily quota exhaustion."})
            continue

        try:
            payload, from_cache = fetch_trending_for_region(
                resolved_api_key,
                region,
                max_results=resolved_max_results,
                max_retries=resolved_retries,
                base_backoff=resolved_backoff,
                quota_tracker=quota_tracker,
                cache=cache,
                utc_now=now,
            )
            document = build_raw_document(payload, region, now, from_cache=from_cache)
            s3_key = build_s3_key(region, now)

            if dry_run:
                destination = f"dry-run://{s3_key}"
            else:
                destination = write_raw_payload(
                    document,
                    s3_key,
                    s3_client=client,
                    raw_bucket=resolved_bucket or None,
                    local_output_dir=local_output_dir,
                )

            item_count = len(document.get("items", []))
            logger.info(
                "Ingested region=%s items=%d cached=%s destination=%s",
                region,
                item_count,
                from_cache,
                destination,
            )
            succeeded.append(
                {
                    "region": region,
                    "items": item_count,
                    "from_cache": from_cache,
                    "destination": destination,
                }
            )

        except QuotaExceededError as exc:
            logger.critical("Quota exhausted on region=%s: %s", region, exc)
            failed.append({"region": region, "error": str(exc)})
            quota_exhausted = True
        except Exception as exc:  # noqa: BLE001 - continue remaining regions and report failure
            logger.error("Failed to ingest region=%s: %s", region, exc, exc_info=True)
            failed.append({"region": region, "error": str(exc)})

    if len(succeeded) == len(regions):
        status_code = 200
    elif succeeded:
        status_code = 207
    else:
        status_code = 500

    summary = {
        "statusCode": status_code,
        "fetched_at": now.strftime("%Y-%m-%dT%H:%M:%SZ"),
        "regions_requested": len(regions),
        "regions_succeeded": len(succeeded),
        "regions_failed": len(failed),
        "quota_units_used_today": quota_tracker.get_used(utc_date),
        "daily_quota_limit": resolved_quota_limit,
        "succeeded": succeeded,
        "failed": failed,
    }
    logger.info(
        "Ingestion complete: %d/%d regions succeeded, %d failed, quota_used=%d/%d",
        len(succeeded),
        len(regions),
        len(failed),
        summary["quota_units_used_today"],
        resolved_quota_limit,
    )
    return summary


def lambda_handler(event: dict[str, Any] | None, context: Any | None) -> dict[str, Any]:
    """AWS Lambda entrypoint triggered by EventBridge every 6 hours."""
    event = event or {}
    requested_regions = tuple(event["regions"]) if event.get("regions") else REGIONS
    dry_run = bool(event.get("dry_run", False))
    result = run_ingestion(regions=requested_regions, dry_run=dry_run)
    if result["statusCode"] == 500:
        raise IngestionError(f"All regions failed during ingestion: {result['failed']}")
    return result


def main() -> int:
    """CLI entrypoint for local testing and manual runs."""
    try:
        from dotenv import load_dotenv

        load_dotenv()
    except ImportError:
        pass

    parser = argparse.ArgumentParser(description="Fetch trending YouTube videos across 10 regions.")
    parser.add_argument(
        "--regions",
        nargs="+",
        default=list(REGIONS),
        help="Region codes to fetch (default: all 10 configured regions).",
    )
    parser.add_argument(
        "--local-dir",
        type=Path,
        default=None,
        help="Write raw JSON files locally without uploading to S3 (unless --upload-s3 is set).",
    )
    parser.add_argument(
        "--upload-s3",
        action="store_true",
        help="When used with --local-dir, also upload raw JSON files to RAW_BUCKET in S3.",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Call YouTube API without writing to S3 or disk.",
    )
    args = parser.parse_args()

    resolved_bucket = "" if (args.local_dir is not None and not args.upload_s3) else None

    try:
        summary = run_ingestion(
            regions=tuple(r.upper() for r in args.regions),
            raw_bucket=resolved_bucket,
            local_output_dir=args.local_dir,
            dry_run=args.dry_run,
        )
        print(json.dumps(summary, indent=2))
        return 0 if summary["statusCode"] in (200, 207) else 1
    except (ClientError, IngestionError, ValueError) as exc:
        logger.error("Ingestion failed: %s", exc)
        return 1


if __name__ == "__main__":
    sys.exit(main())
