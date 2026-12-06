-- =============================================================================
-- Channel Leaderboard (Top Creators by Reach, Appearances & Trending Score)
-- Database: youtube_trending_dev_db
-- Table:    processed
-- =============================================================================

WITH channel_stats AS (
    SELECT
        p.channel_id,
        MAX(p.channel_title) AS channel_title,
        COUNT(DISTINCT p.video_id) AS unique_trending_videos,
        COUNT(DISTINCT p.region) AS distinct_regions,
        COUNT(*) AS total_chart_appearances,
        SUM(p.view_count) AS cumulative_views,
        MAX(p.view_count) AS peak_video_views,
        SUM(p.like_count) AS cumulative_likes,
        SUM(p.comment_count) AS cumulative_comments,
        ROUND(AVG(p.engagement_rate) * 100, 3) AS avg_engagement_rate_pct,
        ROUND(MAX(p.trending_score), 2) AS peak_trending_score,
        ROUND(AVG(p.trending_score), 2) AS avg_trending_score
    FROM youtube_trending_dev_db.processed p
    WHERE p.fetched_date >= DATE_FORMAT(DATE_ADD('day', -30, CURRENT_DATE), '%Y-%m-%d')
      AND p.channel_id IS NOT NULL
    GROUP BY p.channel_id
)
SELECT
    ROW_NUMBER() OVER (ORDER BY cumulative_views DESC, unique_trending_videos DESC) AS leaderboard_rank,
    channel_id,
    channel_title,
    unique_trending_videos,
    distinct_regions,
    total_chart_appearances,
    cumulative_views,
    peak_video_views,
    cumulative_likes,
    cumulative_comments,
    avg_engagement_rate_pct,
    peak_trending_score,
    avg_trending_score
FROM channel_stats
ORDER BY leaderboard_rank ASC
LIMIT 50;
