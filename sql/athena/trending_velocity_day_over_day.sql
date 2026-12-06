-- =============================================================================
-- Trending Velocity Day-over-Day (Regional & Global Momentum Comparison)
-- Database: youtube_trending_dev_db
-- Table:    processed
-- =============================================================================

WITH daily_metrics AS (
    SELECT
        p.fetched_date,
        p.region,
        COUNT(DISTINCT p.video_id) AS trending_video_count,
        SUM(p.view_count) AS total_views,
        ROUND(AVG(p.views_per_hour), 2) AS avg_views_per_hour,
        ROUND(AVG(p.trending_score), 2) AS avg_trending_score,
        ROUND(AVG(p.engagement_rate) * 100, 3) AS avg_engagement_rate_pct
    FROM youtube_trending_dev_db.processed p
    WHERE p.fetched_date >= DATE_FORMAT(DATE_ADD('day', -30, CURRENT_DATE), '%Y-%m-%d')
    GROUP BY p.fetched_date, p.region
),
with_previous_day AS (
    SELECT
        fetched_date,
        region,
        trending_video_count,
        total_views,
        avg_views_per_hour,
        avg_trending_score,
        avg_engagement_rate_pct,
        LAG(avg_views_per_hour) OVER (
            PARTITION BY region
            ORDER BY fetched_date ASC
        ) AS prev_day_avg_views_per_hour,
        LAG(total_views) OVER (
            PARTITION BY region
            ORDER BY fetched_date ASC
        ) AS prev_day_total_views
    FROM daily_metrics
)
SELECT
    fetched_date,
    region,
    trending_video_count,
    total_views,
    avg_views_per_hour,
    prev_day_avg_views_per_hour,
    ROUND(avg_views_per_hour - prev_day_avg_views_per_hour, 2) AS velocity_delta_per_hour,
    ROUND(
        100.0 * (avg_views_per_hour - prev_day_avg_views_per_hour)
        / NULLIF(prev_day_avg_views_per_hour, 0),
        2
    ) AS velocity_dod_pct_change,
    ROUND(
        100.0 * (total_views - prev_day_total_views)
        / NULLIF(prev_day_total_views, 0),
        2
    ) AS total_views_dod_pct_change,
    avg_trending_score,
    avg_engagement_rate_pct
FROM with_previous_day
ORDER BY fetched_date DESC, region ASC;
