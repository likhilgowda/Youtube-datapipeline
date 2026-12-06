-- =============================================================================
-- Top 10 Trending Videos by Views per Region (Latest Available Date)
-- Database: youtube_trending_dev_db (or your configured Terraform glue_database_name)
-- Table:    processed (created by AWS Glue Crawler over s3://<processed>/processed/)
-- =============================================================================

WITH latest_partition AS (
    SELECT MAX(fetched_date) AS max_date
    FROM youtube_trending_dev_db.processed
),
ranked_videos AS (
    SELECT
        p.region,
        p.fetched_date,
        p.video_id,
        p.title,
        p.channel_title,
        p.category_id,
        p.view_count,
        p.like_count,
        p.comment_count,
        p.duration AS duration_seconds,
        p.is_short,
        p.engagement_rate,
        p.views_per_hour,
        p.trending_score,
        ROW_NUMBER() OVER (
            PARTITION BY p.region
            ORDER BY p.view_count DESC, p.trending_score DESC
        ) AS region_rank
    FROM youtube_trending_dev_db.processed p
    CROSS JOIN latest_partition lp
    WHERE p.fetched_date = lp.max_date
)
SELECT
    region,
    region_rank,
    fetched_date,
    video_id,
    title,
    channel_title,
    category_id,
    view_count,
    like_count,
    comment_count,
    duration_seconds,
    is_short,
    ROUND(engagement_rate * 100, 2) AS engagement_rate_pct,
    ROUND(views_per_hour, 2) AS views_per_hour,
    ROUND(trending_score, 2) AS trending_score
FROM ranked_videos
WHERE region_rank <= 10
ORDER BY region ASC, region_rank ASC;
