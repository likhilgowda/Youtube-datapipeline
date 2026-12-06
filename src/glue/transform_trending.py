"""AWS Glue PySpark ETL job for transforming raw YouTube trending JSON into Parquet.

Reads raw YouTube Data API v3 JSON payloads from S3, flattens nested fields,
parses ISO-8601 video durations into seconds, computes derived analytics
metrics (engagement_rate, views_per_hour, trending_score, is_short), enforces
data quality thresholds (>5% bad rows fails the job), deduplicates by
(video_id, region, fetched_date) keeping the latest fetched_at, and writes
Snappy-compressed Parquet partitioned by fetched_date and region.

Also exposes pure-Python transformation functions with identical business logic
so unit tests can validate flattening, metrics, deduplication, and DQ checks
without requiring a Spark JVM.
"""

from __future__ import annotations

import logging
import os
import re
import sys
from datetime import datetime, timezone
from typing import Any

logger = logging.getLogger("youtube_trending.transform")

if not logging.getLogger().handlers:
    logging.basicConfig(
        level=logging.INFO,
        format="%(asctime)s %(levelname)s [%(name)s] %(message)s",
    )

# ISO-8601 duration pattern supporting days, hours, minutes, seconds (e.g. PT4M13S, P1DT2H)
_ISO8601_DURATION_RE = re.compile(
    r"^P(?:(?P<days>\d+)D)?(?:T(?:(?P<hours>\d+)H)?(?:(?P<minutes>\d+)M)?(?:(?P<seconds>\d+)S)?)?$"
)

MAX_BAD_ROW_RATIO = 0.05
SHORT_MAX_DURATION_SECONDS = 60


class DataQualityError(RuntimeError):
    """Raised when rejected rows exceed the allowed data quality threshold."""


# ---------------------------------------------------------------------------
# Pure-Python Canonical Transformation Helpers
# ---------------------------------------------------------------------------


def parse_iso8601_duration(duration_str: str | None) -> int | None:
    """Convert an ISO-8601 duration string (e.g., 'PT4M13S') into integer seconds.

    Returns None when the input is None, empty, or not a valid ISO-8601 duration.
    """
    if not duration_str or not isinstance(duration_str, str):
        return None

    match = _ISO8601_DURATION_RE.match(duration_str.strip())
    if not match:
        return None

    # Ensure at least one duration unit was present (reject bare "P" or "PT")
    if not any(match.group(unit) is not None for unit in ("days", "hours", "minutes", "seconds")):
        return None

    days = int(match.group("days") or 0)
    hours = int(match.group("hours") or 0)
    minutes = int(match.group("minutes") or 0)
    seconds = int(match.group("seconds") or 0)
    return days * 86400 + hours * 3600 + minutes * 60 + seconds


def _parse_iso_timestamp(value: str | None) -> datetime | None:
    """Parse an ISO-8601 UTC timestamp string into a timezone-aware datetime."""
    if not value or not isinstance(value, str):
        return None
    normalized = value.strip()
    if normalized.endswith("Z"):
        normalized = normalized[:-1] + "+00:00"
    try:
        parsed = datetime.fromisoformat(normalized)
        if parsed.tzinfo is None:
            parsed = parsed.replace(tzinfo=timezone.utc)
        return parsed.astimezone(timezone.utc)
    except ValueError:
        return None


def _safe_int(value: Any) -> int | None:
    """Safely coerce a numeric string/int to int, returning None if invalid or missing."""
    if value is None or isinstance(value, bool):
        return None
    try:
        return int(value)
    except (ValueError, TypeError):
        return None


def compute_engagement_rate(
    like_count: int | None,
    comment_count: int | None,
    view_count: int | None,
) -> float:
    """Calculate engagement_rate = (likes + comments) / views.

    Returns 0.0 when view_count is missing or <= 0.
    """
    if view_count is None or view_count <= 0:
        return 0.0
    likes = max(like_count or 0, 0)
    comments = max(comment_count or 0, 0)
    return round((likes + comments) / float(view_count), 6)


def compute_views_per_hour(
    view_count: int | None,
    published_at: str | None,
    fetched_at: str | None,
) -> float:
    """Calculate views_per_hour since video publication (clamped to >= 1.0 hour)."""
    if view_count is None or view_count <= 0:
        return 0.0

    pub_dt = _parse_iso_timestamp(published_at)
    fetch_dt = _parse_iso_timestamp(fetched_at)
    if pub_dt is None or fetch_dt is None:
        elapsed_hours = 1.0
    else:
        diff_hours = (fetch_dt - pub_dt).total_seconds() / 3600.0
        elapsed_hours = max(diff_hours, 1.0)

    return round(float(view_count) / elapsed_hours, 4)


def compute_trending_score(views_per_hour: float, engagement_rate: float) -> float:
    """Calculate composite trending_score = views_per_hour * (1 + engagement_rate * 10)."""
    return round(max(views_per_hour, 0.0) * (1.0 + max(engagement_rate, 0.0) * 10.0), 4)


def flatten_video_record(
    item: dict[str, Any],
    region: str,
    fetched_at: str,
) -> dict[str, Any]:
    """Flatten a single YouTube Data API v3 `videos.list` item into analytics schema."""
    snippet = item.get("snippet") or {}
    statistics = item.get("statistics") or {}
    content_details = item.get("contentDetails") or {}
    topic_details = item.get("topicDetails") or {}

    video_id_raw = item.get("id")
    video_id = str(video_id_raw).strip() if video_id_raw not in (None, "") else None

    view_count = _safe_int(statistics.get("viewCount"))
    like_count_raw = _safe_int(statistics.get("likeCount"))
    comment_count_raw = _safe_int(statistics.get("commentCount"))
    like_count = like_count_raw if like_count_raw is not None else 0
    comment_count = comment_count_raw if comment_count_raw is not None else 0

    duration_iso = content_details.get("duration")
    duration_seconds = parse_iso8601_duration(duration_iso)

    published_at = snippet.get("publishedAt")
    fetch_dt = _parse_iso_timestamp(fetched_at)
    fetched_at_norm = fetch_dt.strftime("%Y-%m-%dT%H:%M:%SZ") if fetch_dt else fetched_at
    fetched_date = fetch_dt.strftime("%Y-%m-%d") if fetch_dt else str(fetched_at)[:10]

    tags_raw = snippet.get("tags")
    tags = [str(tag) for tag in tags_raw] if isinstance(tags_raw, list) else []

    topics_raw = topic_details.get("topicCategories")
    topic_categories = [str(topic) for topic in topics_raw] if isinstance(topics_raw, list) else []

    engagement_rate = compute_engagement_rate(like_count, comment_count, view_count)
    views_per_hour = compute_views_per_hour(view_count, published_at, fetched_at_norm)
    trending_score = compute_trending_score(views_per_hour, engagement_rate)
    is_short = duration_seconds is not None and duration_seconds < SHORT_MAX_DURATION_SECONDS

    return {
        "video_id": video_id,
        "title": snippet.get("title"),
        "channel_id": snippet.get("channelId"),
        "channel_title": snippet.get("channelTitle"),
        "published_at": published_at,
        "category_id": str(snippet["categoryId"]) if snippet.get("categoryId") is not None else None,
        "tags": tags,
        "topic_categories": topic_categories,
        "view_count": view_count,
        "like_count": like_count,
        "comment_count": comment_count,
        "duration": duration_seconds,
        "duration_iso": duration_iso,
        "region": region.upper() if region else None,
        "fetched_at": fetched_at_norm,
        "fetched_date": fetched_date,
        "engagement_rate": engagement_rate,
        "views_per_hour": views_per_hour,
        "trending_score": trending_score,
        "is_short": is_short,
    }


def validate_and_filter_records(
    records: list[dict[str, Any]],
    max_bad_ratio: float = MAX_BAD_ROW_RATIO,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Validate flattened records, log rejected rows, and enforce bad-row threshold.

    Drops rows where `video_id` is null/empty or `view_count` is null or < 0.
    Raises `DataQualityError` if bad_count / total_count > `max_bad_ratio`.
    """
    valid: list[dict[str, Any]] = []
    rejected: list[dict[str, Any]] = []

    for row in records:
        reasons: list[str] = []
        if not row.get("video_id"):
            reasons.append("null_video_id")
        view_count = row.get("view_count")
        if view_count is None:
            reasons.append("null_view_count")
        elif view_count < 0:
            reasons.append("negative_view_count")

        if reasons:
            rejected_entry = {**row, "rejection_reason": ",".join(reasons)}
            rejected.append(rejected_entry)
            logger.warning(
                "DQ rejected row: video_id=%s region=%s fetched_at=%s reason=%s",
                row.get("video_id"),
                row.get("region"),
                row.get("fetched_at"),
                rejected_entry["rejection_reason"],
            )
        else:
            valid.append(row)

    total = len(records)
    if total > 0:
        bad_ratio = len(rejected) / float(total)
        logger.info(
            "DQ check complete: total=%d valid=%d rejected=%d bad_ratio=%.4f",
            total,
            len(valid),
            len(rejected),
            bad_ratio,
        )
        if bad_ratio > max_bad_ratio:
            raise DataQualityError(
                f"Data quality check failed: {len(rejected)}/{total} rows ({bad_ratio:.2%}) "
                f"exceeds threshold of {max_bad_ratio:.2%}."
            )

    return valid, rejected


def deduplicate_records(records: list[dict[str, Any]]) -> list[dict[str, Any]]:
    """Deduplicate records by (video_id, region, fetched_date), keeping latest fetched_at."""
    latest_by_key: dict[tuple[str | None, str | None, str | None], dict[str, Any]] = {}

    for row in records:
        key = (row.get("video_id"), row.get("region"), row.get("fetched_date"))
        existing = latest_by_key.get(key)
        if existing is None:
            latest_by_key[key] = row
            continue

        cur_dt = _parse_iso_timestamp(row.get("fetched_at"))
        prev_dt = _parse_iso_timestamp(existing.get("fetched_at"))
        if cur_dt is not None and prev_dt is not None:
            if cur_dt >= prev_dt:
                latest_by_key[key] = row
        elif str(row.get("fetched_at") or "") >= str(existing.get("fetched_at") or ""):
            latest_by_key[key] = row

    return list(latest_by_key.values())


def transform_records(
    raw_documents: list[dict[str, Any]],
    *,
    default_region: str | None = None,
    default_fetched_at: str | None = None,
    max_bad_ratio: float = MAX_BAD_ROW_RATIO,
) -> list[dict[str, Any]]:
    """Run the full flattening, DQ, and deduplication pipeline on raw JSON documents."""
    flattened: list[dict[str, Any]] = []
    for doc in raw_documents:
        meta = doc.get("pipeline_metadata") or {}
        region = meta.get("region") or default_region or "UNKNOWN"
        fetched_at = (
            meta.get("fetched_at")
            or default_fetched_at
            or datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        )
        for item in doc.get("items") or []:
            flattened.append(flatten_video_record(item, region=region, fetched_at=fetched_at))

    valid, _ = validate_and_filter_records(flattened, max_bad_ratio=max_bad_ratio)
    return deduplicate_records(valid)


# ---------------------------------------------------------------------------
# AWS Glue / PySpark Distributed Pipeline
# ---------------------------------------------------------------------------


def transform_dataframe(spark: Any, raw_df: Any, max_bad_ratio: float = MAX_BAD_ROW_RATIO) -> Any:
    """Transform a raw YouTube JSON Spark DataFrame into curated Parquet-ready DataFrame."""
    from pyspark.sql import Window
    from pyspark.sql import functions as F
    from pyspark.sql.types import IntegerType

    parse_duration_udf = F.udf(parse_iso8601_duration, IntegerType())

    # Capture source S3 key to fall back on path metadata if pipeline_metadata is absent
    with_source = raw_df.withColumn("_source_file", F.input_file_name())

    has_metadata = "pipeline_metadata" in raw_df.columns
    if has_metadata:
        region_expr = F.coalesce(
            F.col("pipeline_metadata.region"),
            F.regexp_extract(F.col("_source_file"), r"region=([A-Z]{2})", 1),
        )
        fetched_at_raw = F.coalesce(
            F.col("pipeline_metadata.fetched_at"),
            F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss'Z'"),
        )
    else:
        region_expr = F.regexp_extract(F.col("_source_file"), r"region=([A-Z]{2})", 1)
        fetched_at_raw = F.date_format(F.current_timestamp(), "yyyy-MM-dd'T'HH:mm:ss'Z'")

    exploded = (
        with_source.withColumn("_region", F.upper(region_expr))
        .withColumn("_fetched_at_str", fetched_at_raw)
        .withColumn("item", F.explode(F.col("items")))
    )

    flattened = exploded.select(
        F.nullif(F.trim(F.col("item.id").cast("string")), F.lit("")).alias("video_id"),
        F.col("item.snippet.title").cast("string").alias("title"),
        F.col("item.snippet.channelId").cast("string").alias("channel_id"),
        F.col("item.snippet.channelTitle").cast("string").alias("channel_title"),
        F.to_timestamp(F.col("item.snippet.publishedAt")).alias("published_at"),
        F.col("item.snippet.categoryId").cast("string").alias("category_id"),
        F.coalesce(F.col("item.snippet.tags"), F.array().cast("array<string>")).alias("tags"),
        F.coalesce(
            F.col("item.topicDetails.topicCategories"),
            F.array().cast("array<string>"),
        ).alias("topic_categories"),
        F.col("item.statistics.viewCount").cast("bigint").alias("view_count"),
        F.coalesce(F.col("item.statistics.likeCount").cast("bigint"), F.lit(0)).alias("like_count"),
        F.coalesce(F.col("item.statistics.commentCount").cast("bigint"), F.lit(0)).alias("comment_count"),
        parse_duration_udf(F.col("item.contentDetails.duration")).alias("duration"),
        F.col("item.contentDetails.duration").cast("string").alias("duration_iso"),
        F.col("_region").alias("region"),
        F.to_timestamp(F.col("_fetched_at_str")).alias("fetched_at"),
    ).withColumn("fetched_date", F.date_format(F.col("fetched_at"), "yyyy-MM-dd"))

    # Derived analytics metrics
    elapsed_hours = F.greatest(
        (F.unix_timestamp(F.col("fetched_at")) - F.unix_timestamp(F.col("published_at"))) / F.lit(3600.0),
        F.lit(1.0),
    )

    enriched = (
        flattened.withColumn(
            "engagement_rate",
            F.when(
                (F.col("view_count").isNotNull()) & (F.col("view_count") > 0),
                F.round(
                    (F.greatest(F.col("like_count"), F.lit(0)) + F.greatest(F.col("comment_count"), F.lit(0)))
                    / F.col("view_count").cast("double"),
                    6,
                ),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "views_per_hour",
            F.when(
                (F.col("view_count").isNotNull()) & (F.col("view_count") > 0),
                F.round(F.col("view_count").cast("double") / elapsed_hours, 4),
            ).otherwise(F.lit(0.0)),
        )
        .withColumn(
            "trending_score",
            F.round(
                F.col("views_per_hour") * (F.lit(1.0) + F.col("engagement_rate") * F.lit(10.0)),
                4,
            ),
        )
        .withColumn(
            "is_short",
            F.when(F.col("duration").isNotNull(), F.col("duration") < SHORT_MAX_DURATION_SECONDS).otherwise(
                F.lit(False)
            ),
        )
    )

    # Data quality validation & logging
    enriched.cache()
    total_rows = enriched.count()
    bad_condition = (
        F.col("video_id").isNull()
        | F.col("view_count").isNull()
        | (F.col("view_count") < 0)
    )
    bad_df = enriched.filter(bad_condition)
    bad_rows = bad_df.count()

    if bad_rows > 0:
        sample_rejected = bad_df.select("video_id", "title", "region", "view_count", "fetched_at").limit(20).collect()
        for bad_row in sample_rejected:
            logger.warning("DQ rejected Spark row: %s", bad_row.asDict())

    if total_rows > 0:
        bad_ratio = bad_rows / float(total_rows)
        logger.info(
            "Spark DQ check complete: total=%d valid=%d rejected=%d bad_ratio=%.4f",
            total_rows,
            total_rows - bad_rows,
            bad_rows,
            bad_ratio,
        )
        if bad_ratio > max_bad_ratio:
            enriched.unpersist()
            raise DataQualityError(
                f"Data quality check failed: {bad_rows}/{total_rows} rows ({bad_ratio:.2%}) "
                f"exceeds threshold of {max_bad_ratio:.2%}."
            )

    valid_df = enriched.filter(~bad_condition)

    # Deduplicate by (video_id, region, fetched_date), keeping latest fetched_at
    dedup_window = Window.partitionBy("video_id", "region", "fetched_date").orderBy(
        F.col("fetched_at").desc()
    )
    deduped_df = (
        valid_df.withColumn("_rn", F.row_number().over(dedup_window))
        .filter(F.col("_rn") == 1)
        .drop("_rn")
    )

    enriched.unpersist()
    return deduped_df


def run_glue_job(raw_bucket: str, processed_bucket: str, job_name: str = "youtube-trending-etl") -> None:
    """Execute the PySpark transformation job inside AWS Glue or local Spark."""
    from pyspark.context import SparkContext
    from pyspark.sql import SparkSession

    try:
        from awsglue.context import GlueContext
        from awsglue.job import Job

        sc = SparkContext.getOrCreate()
        glue_context = GlueContext(sc)
        spark = glue_context.spark_session
        job = Job(glue_context)
        job.init(job_name, {"RAW_BUCKET": raw_bucket, "PROCESSED_BUCKET": processed_bucket})
    except ImportError:
        spark = SparkSession.builder.appName(job_name).getOrCreate()
        job = None

    spark.conf.set("spark.sql.sources.partitionOverwriteMode", "dynamic")

    input_path = f"s3://{raw_bucket}/raw/"
    output_path = f"s3://{processed_bucket}/processed/"

    logger.info("Reading raw JSON from %s", input_path)
    raw_df = (
        spark.read.option("multiLine", "true")
        .option("recursiveFileLookup", "true")
        .json(input_path)
    )

    if len(raw_df.columns) == 0:
        logger.warning("No raw JSON data found at %s; exiting cleanly.", input_path)
        if job is not None:
            job.commit()
        return

    curated_df = transform_dataframe(spark, raw_df)
    logger.info("Writing partitioned Parquet to %s", output_path)
    (
        curated_df.write.mode("overwrite")
        .option("compression", "snappy")
        .partitionBy("fetched_date", "region")
        .parquet(output_path)
    )

    if job is not None:
        job.commit()
    logger.info("Glue ETL job %s completed successfully.", job_name)


def run_local_transform(input_dir: str, output_dir: str) -> int:
    """Run transformation locally on JSON files under `input_dir` and write Parquet to `output_dir`."""
    import json
    import shutil
    from pathlib import Path
    import pandas as pd

    in_path = Path(input_dir)
    out_path = Path(output_dir)
    json_files = sorted(in_path.rglob("*.json"))
    if not json_files:
        logger.warning("No JSON files found under %s", in_path)
        return 1

    raw_docs = [json.loads(p.read_text(encoding="utf-8")) for p in json_files]
    transformed = transform_records(raw_docs)
    df = pd.DataFrame(transformed)
    out_path.mkdir(parents=True, exist_ok=True)

    # Mirror Spark's dynamic partitionOverwriteMode by replacing affected partitions
    for fetched_date, region in df[["fetched_date", "region"]].drop_duplicates().itertuples(index=False):
        partition_dir = out_path / f"fetched_date={fetched_date}" / f"region={region}"
        if partition_dir.exists():
            shutil.rmtree(partition_dir)

    df.to_parquet(out_path, partition_cols=["fetched_date", "region"], index=False)
    logger.info("Local transform wrote %d deduplicated rows to %s", len(df), out_path)
    return 0


def main() -> int:
    """Resolve AWS Glue or CLI arguments and launch the transformation job."""
    raw_bucket = os.environ.get("RAW_BUCKET", "")
    processed_bucket = os.environ.get("PROCESSED_BUCKET", "")
    job_name = "youtube-trending-etl"

    try:
        from awsglue.utils import getResolvedOptions

        args = getResolvedOptions(sys.argv, ["JOB_NAME", "RAW_BUCKET", "PROCESSED_BUCKET"])
        job_name = args["JOB_NAME"]
        raw_bucket = args["RAW_BUCKET"]
        processed_bucket = args["PROCESSED_BUCKET"]
    except ImportError:
        import argparse

        parser = argparse.ArgumentParser(description="Transform raw YouTube trending JSON to Parquet.")
        parser.add_argument("--RAW_BUCKET", default=raw_bucket)
        parser.add_argument("--PROCESSED_BUCKET", default=processed_bucket)
        parser.add_argument("--local-input-dir", default="")
        parser.add_argument("--local-output-dir", default="")
        parsed = parser.parse_args()
        if parsed.local_input_dir and parsed.local_output_dir:
            return run_local_transform(parsed.local_input_dir, parsed.local_output_dir)
        raw_bucket = parsed.RAW_BUCKET
        processed_bucket = parsed.PROCESSED_BUCKET

    if not raw_bucket or not processed_bucket:
        logger.error("Both RAW_BUCKET and PROCESSED_BUCKET must be provided.")
        return 1

    run_glue_job(raw_bucket=raw_bucket, processed_bucket=processed_bucket, job_name=job_name)
    return 0


if __name__ == "__main__":
    sys.exit(main())
