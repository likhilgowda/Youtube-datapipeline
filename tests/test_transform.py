"""Unit tests for AWS Glue transformation logic in src/glue/transform_trending.py."""

from __future__ import annotations

import sys
from pathlib import Path
from typing import Any

import pandas as pd
import pytest

PROJECT_ROOT = Path(__file__).resolve().parents[1]
GLUE_DIR = PROJECT_ROOT / "src" / "glue"
if str(GLUE_DIR) not in sys.path:
    sys.path.insert(0, str(GLUE_DIR))

import transform_trending as tt  # noqa: E402


def _make_youtube_item(
    video_id: str | None = "dQw4w9WgXcQ",
    title: str = "Sample Trending Video",
    channel_id: str = "UC_x5XG1OV2P6uZZ5FSM9Ttw",
    channel_title: str = "Google for Developers",
    published_at: str = "2026-12-05T06:00:00Z",
    category_id: str = "28",
    tags: list[str] | None = None,
    view_count: str | None = "1200000",
    like_count: str | None = "48000",
    comment_count: str | None = "2000",
    duration: str | None = "PT4M13S",
    topic_categories: list[str] | None = None,
) -> dict[str, Any]:
    """Build a realistic YouTube Data API v3 `videos.list` item dictionary."""
    snippet: dict[str, Any] = {
        "publishedAt": published_at,
        "channelId": channel_id,
        "title": title,
        "categoryId": category_id,
        "channelTitle": channel_title,
    }
    if tags is not None:
        snippet["tags"] = tags

    statistics: dict[str, Any] = {}
    if view_count is not None:
        statistics["viewCount"] = view_count
    if like_count is not None:
        statistics["likeCount"] = like_count
    if comment_count is not None:
        statistics["commentCount"] = comment_count

    item: dict[str, Any] = {
        "kind": "youtube#video",
        "etag": "etag-sample",
        "id": video_id,
        "snippet": snippet,
        "statistics": statistics,
        "contentDetails": {"duration": duration} if duration is not None else {},
    }
    if topic_categories is not None:
        item["topicDetails"] = {"topicCategories": topic_categories}
    return item


# ---------------------------------------------------------------------------
# ISO-8601 Duration Parsing
# ---------------------------------------------------------------------------


@pytest.mark.parametrize(
    ("raw_duration", "expected_seconds"),
    [
        ("PT4M13S", 253),
        ("PT1H2M3S", 3723),
        ("PT45S", 45),
        ("PT59S", 59),
        ("PT1M", 60),
        ("P1DT2H", 93600),
        ("PT0S", 0),
        (None, None),
        ("", None),
        ("PT", None),
        ("INVALID", None),
    ],
)
def test_parse_iso8601_duration(raw_duration: str | None, expected_seconds: int | None) -> None:
    assert tt.parse_iso8601_duration(raw_duration) == expected_seconds


# ---------------------------------------------------------------------------
# Flattening & Derived Metrics
# ---------------------------------------------------------------------------


def test_flatten_video_record_extracts_all_fields() -> None:
    item = _make_youtube_item(
        video_id="abc123XYZ",
        title="Next-Gen Data Pipelines on AWS",
        tags=["aws", "glue", "athena"],
        view_count="500000",
        like_count="20000",
        comment_count="5000",
        duration="PT8M20S",
        published_at="2026-12-05T02:00:00Z",
        topic_categories=["https://en.wikipedia.org/wiki/Technology"],
    )

    record = tt.flatten_video_record(item, region="us", fetched_at="2026-12-05T12:00:00Z")

    assert record["video_id"] == "abc123XYZ"
    assert record["title"] == "Next-Gen Data Pipelines on AWS"
    assert record["channel_id"] == "UC_x5XG1OV2P6uZZ5FSM9Ttw"
    assert record["channel_title"] == "Google for Developers"
    assert record["published_at"] == "2026-12-05T02:00:00Z"
    assert record["category_id"] == "28"
    assert record["tags"] == ["aws", "glue", "athena"]
    assert record["topic_categories"] == ["https://en.wikipedia.org/wiki/Technology"]
    assert record["view_count"] == 500000
    assert record["like_count"] == 20000
    assert record["comment_count"] == 5000
    assert record["duration"] == 500
    assert record["duration_iso"] == "PT8M20S"
    assert record["region"] == "US"
    assert record["fetched_at"] == "2026-12-05T12:00:00Z"
    assert record["fetched_date"] == "2026-12-05"
    # (20000 + 5000) / 500000 = 0.05
    assert record["engagement_rate"] == pytest.approx(0.05)
    # 500000 / 10 hours = 50000.0
    assert record["views_per_hour"] == pytest.approx(50000.0)
    # 50000 * (1 + 0.05 * 10) = 75000.0
    assert record["trending_score"] == pytest.approx(75000.0)
    assert record["is_short"] is False


def test_flatten_handles_missing_optional_statistics_and_shorts() -> None:
    item = _make_youtube_item(
        video_id="short01",
        like_count=None,
        comment_count=None,
        view_count="10000",
        duration="PT35S",
        tags=None,
    )

    record = tt.flatten_video_record(item, region="JP", fetched_at="2026-12-05T06:30:00Z")

    assert record["like_count"] == 0
    assert record["comment_count"] == 0
    assert record["tags"] == []
    assert record["duration"] == 35
    assert record["is_short"] is True
    assert record["engagement_rate"] == 0.0


def test_engagement_rate_zero_views_and_boundary() -> None:
    assert tt.compute_engagement_rate(100, 20, 0) == 0.0
    assert tt.compute_engagement_rate(100, 20, None) == 0.0
    assert tt.compute_engagement_rate(150, 50, 10000) == pytest.approx(0.02)


def test_views_per_hour_clamps_minimum_elapsed_hour() -> None:
    # Video published 15 minutes before fetch should clamp elapsed hours to 1.0
    vph = tt.compute_views_per_hour(
        view_count=24000,
        published_at="2026-12-05T11:45:00Z",
        fetched_at="2026-12-05T12:00:00Z",
    )
    assert vph == pytest.approx(24000.0)


# ---------------------------------------------------------------------------
# Deduplication
# ---------------------------------------------------------------------------


def test_deduplicate_keeps_latest_fetched_at_per_video_region_date() -> None:
    older = tt.flatten_video_record(
        _make_youtube_item(video_id="vid1", view_count="1000"),
        region="US",
        fetched_at="2026-12-05T06:00:00Z",
    )
    newer = tt.flatten_video_record(
        _make_youtube_item(video_id="vid1", view_count="2500"),
        region="US",
        fetched_at="2026-12-05T12:00:00Z",
    )
    other_region = tt.flatten_video_record(
        _make_youtube_item(video_id="vid1", view_count="1800"),
        region="GB",
        fetched_at="2026-12-05T06:00:00Z",
    )
    other_date = tt.flatten_video_record(
        _make_youtube_item(video_id="vid1", view_count="3000"),
        region="US",
        fetched_at="2026-12-06T06:00:00Z",
    )

    deduped = tt.deduplicate_records([newer, older, other_region, other_date])
    assert len(deduped) == 3

    by_key = {(r["video_id"], r["region"], r["fetched_date"]): r for r in deduped}
    assert by_key[("vid1", "US", "2026-12-05")]["view_count"] == 2500
    assert by_key[("vid1", "US", "2026-12-05")]["fetched_at"] == "2026-12-05T12:00:00Z"
    assert by_key[("vid1", "GB", "2026-12-05")]["view_count"] == 1800
    assert by_key[("vid1", "US", "2026-12-06")]["view_count"] == 3000


# ---------------------------------------------------------------------------
# Data Quality Threshold Checks
# ---------------------------------------------------------------------------


def test_dq_drops_bad_rows_when_within_5_percent_threshold() -> None:
    good_items = [
        tt.flatten_video_record(
            _make_youtube_item(video_id=f"vid_{i}", view_count="1000"),
            region="US",
            fetched_at="2026-12-05T12:00:00Z",
        )
        for i in range(24)
    ]
    bad_item = tt.flatten_video_record(
        _make_youtube_item(video_id=None, view_count="1000"),
        region="US",
        fetched_at="2026-12-05T12:00:00Z",
    )

    # 1 bad out of 25 = 4.0% <= 5.0%
    valid, rejected = tt.validate_and_filter_records(good_items + [bad_item])
    assert len(valid) == 24
    assert len(rejected) == 1
    assert rejected[0]["rejection_reason"] == "null_video_id"


def test_dq_raises_when_bad_rows_exceed_5_percent() -> None:
    good_items = [
        tt.flatten_video_record(
            _make_youtube_item(video_id=f"vid_{i}", view_count="1000"),
            region="IN",
            fetched_at="2026-12-05T12:00:00Z",
        )
        for i in range(18)
    ]
    bad_null_id = tt.flatten_video_record(
        _make_youtube_item(video_id="", view_count="500"),
        region="IN",
        fetched_at="2026-12-05T12:00:00Z",
    )
    bad_null_views = tt.flatten_video_record(
        _make_youtube_item(video_id="vid_bad", view_count=None),
        region="IN",
        fetched_at="2026-12-05T12:00:00Z",
    )

    # 2 bad out of 20 = 10.0% > 5.0%
    with pytest.raises(tt.DataQualityError, match="exceeds threshold"):
        tt.validate_and_filter_records(good_items + [bad_null_id, bad_null_views])


# ---------------------------------------------------------------------------
# End-to-End Transform & Parquet Compatibility
# ---------------------------------------------------------------------------


def test_transform_records_and_parquet_roundtrip(tmp_path: Path) -> None:
    raw_docs = [
        {
            "kind": "youtube#videoListResponse",
            "pipeline_metadata": {"region": "US", "fetched_at": "2026-12-05T06:00:00Z"},
            "items": [
                _make_youtube_item(video_id="v1", view_count="100000", like_count="5000", comment_count="500"),
            ],
        },
        {
            "kind": "youtube#videoListResponse",
            "pipeline_metadata": {"region": "US", "fetched_at": "2026-12-05T12:00:00Z"},
            "items": [
                _make_youtube_item(video_id="v1", view_count="150000", like_count="7500", comment_count="750"),
                _make_youtube_item(
                    video_id="v2",
                    title="Quick Short",
                    duration="PT28S",
                    view_count="90000",
                    like_count="9000",
                    comment_count="900",
                ),
            ],
        },
    ]

    transformed = tt.transform_records(raw_docs)
    assert len(transformed) == 2

    df = pd.DataFrame(transformed)
    parquet_dir = tmp_path / "processed"
    df.to_parquet(parquet_dir, partition_cols=["fetched_date", "region"], index=False)

    loaded = pd.read_parquet(parquet_dir)
    assert len(loaded) == 2
    assert set(loaded["video_id"]) == {"v1", "v2"}
