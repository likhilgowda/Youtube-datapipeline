-- =============================================================================
-- Category Performance Across Regions
-- Database: youtube_trending_dev_db
-- Table:    processed
-- =============================================================================

SELECT
    p.category_id,
    CASE p.category_id
        WHEN '1'  THEN 'Film & Animation'
        WHEN '2'  THEN 'Autos & Vehicles'
        WHEN '10' THEN 'Music'
        WHEN '15' THEN 'Pets & Animals'
        WHEN '17' THEN 'Sports'
        WHEN '19' THEN 'Travel & Events'
        WHEN '20' THEN 'Gaming'
        WHEN '22' THEN 'People & Blogs'
        WHEN '23' THEN 'Comedy'
        WHEN '24' THEN 'Entertainment'
        WHEN '25' THEN 'News & Politics'
        WHEN '26' THEN 'Howto & Style'
        WHEN '27' THEN 'Education'
        WHEN '28' THEN 'Science & Technology'
        WHEN '29' THEN 'Nonprofits & Activism'
        ELSE CONCAT('Category ', COALESCE(p.category_id, 'Unknown'))
    END AS category_name,
    COUNT(DISTINCT p.video_id) AS unique_trending_videos,
    COUNT(*) AS total_trending_appearances,
    COUNT(DISTINCT p.region) AS regions_reached,
    SUM(p.view_count) AS total_views,
    ROUND(AVG(p.view_count), 0) AS avg_views_per_entry,
    ROUND(AVG(p.engagement_rate) * 100, 3) AS avg_engagement_rate_pct,
    ROUND(AVG(p.views_per_hour), 2) AS avg_views_per_hour,
    ROUND(AVG(p.trending_score), 2) AS avg_trending_score,
    SUM(CASE WHEN p.is_short THEN 1 ELSE 0 END) AS shorts_count,
    ROUND(
        100.0 * SUM(CASE WHEN p.is_short THEN 1 ELSE 0 END) / NULLIF(COUNT(*), 0),
        2
    ) AS shorts_share_pct
FROM youtube_trending_dev_db.processed p
WHERE p.fetched_date >= DATE_FORMAT(DATE_ADD('day', -30, CURRENT_DATE), '%Y-%m-%d')
GROUP BY 1, 2
ORDER BY total_views DESC;
