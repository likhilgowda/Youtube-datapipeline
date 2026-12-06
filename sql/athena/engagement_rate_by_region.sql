-- =============================================================================
-- Engagement Rate by Region (Overall + Shorts vs. Standard Videos Breakdown)
-- Database: youtube_trending_dev_db
-- Table:    processed
-- =============================================================================

SELECT
    p.region,
    COUNT(DISTINCT p.video_id) AS unique_videos,
    COUNT(*) AS total_observations,
    SUM(p.view_count) AS total_views,
    SUM(p.like_count) AS total_likes,
    SUM(p.comment_count) AS total_comments,
    ROUND(AVG(p.engagement_rate) * 100, 3) AS avg_engagement_rate_pct,
    ROUND(APPROX_PERCENTILE(p.engagement_rate, 0.5) * 100, 3) AS median_engagement_rate_pct,
    ROUND(
        100.0 * (SUM(p.like_count) + SUM(p.comment_count)) / NULLIF(SUM(p.view_count), 0),
        3
    ) AS weighted_engagement_rate_pct,
    ROUND(
        AVG(CASE WHEN p.is_short THEN p.engagement_rate END) * 100,
        3
    ) AS shorts_avg_engagement_rate_pct,
    ROUND(
        AVG(CASE WHEN NOT p.is_short THEN p.engagement_rate END) * 100,
        3
    ) AS standard_avg_engagement_rate_pct,
    ROUND(AVG(p.duration), 1) AS avg_duration_seconds
FROM youtube_trending_dev_db.processed p
WHERE p.fetched_date >= DATE_FORMAT(DATE_ADD('day', -30, CURRENT_DATE), '%Y-%m-%d')
GROUP BY p.region
ORDER BY weighted_engagement_rate_pct DESC;
