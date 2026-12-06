# Amazon QuickSight Dashboard Specification — YouTube Trending Analytics

This guide accompanies [dashboard_spec.json](dashboard_spec.json) and provides the dataset schema, calculated fields, filter controls, visual layout, and step-by-step instructions to deploy the dashboard in Amazon QuickSight.

---

## 1. Dataset Definition

| Property | Value |
|---|---|
| **Data Source Type** | Amazon Athena (`youtube-trending-dev-analytics` workgroup) |
| **Glue Catalog / Database** | `AwsDataCatalog` / `youtube_trending_dev_db` |
| **Table** | `processed` |
| **Storage Mode** | `SPICE` (recommended; refresh every 6 hours after Glue Crawler completes) |

### Source Columns

- **Dimensions**: `video_id`, `title`, `channel_id`, `channel_title`, `category_id`, `region`, `fetched_date`, `duration_iso`, `is_short`
- **Timestamps**: `published_at`, `fetched_at`
- **Measures**: `view_count`, `like_count`, `comment_count`, `duration` (seconds), `engagement_rate`, `views_per_hour`, `trending_score`

---

## 2. Calculated Fields

Add the following calculated fields in the QuickSight dataset/analysis editor (all defined in `dashboard_spec.json`):

1. **`fetched_date_dt`** (Dataset transform):
   ```text
   parseDate({fetched_date}, 'yyyy-MM-dd')
   ```
2. **`category_name`** (Dataset transform):
   Maps YouTube `category_id` values (`1`..`29`) to human-readable category names (`Music`, `Gaming`, `Entertainment`, `Sports`, etc.).
3. **`engagement_rate_pct`** (Dataset transform):
   ```text
   {engagement_rate} * 100
   ```
4. **`video_format`** (Dataset transform):
   ```text
   ifelse({is_short} = 1, 'YouTube Short (<60s)', 'Standard Video')
   ```
5. **`weighted_engagement_rate_pct`** (Analysis measure):
   ```text
   ((sum({like_count}) + sum({comment_count})) / nullIf(sum({view_count}), 0)) * 100
   ```
6. **`avg_views_per_video`** (Analysis measure):
   ```text
   sum({view_count}) / distinct_count({video_id})
   ```

---

## 3. Global Dashboard Filters (Pinned Controls)

All three filters apply to **All Visuals** on the `YouTube Trending Overview` sheet:

| Control | Field | Type | Default |
|---|---|---|---|
| **Region** | `region` | Multi-select dropdown | All 10 regions (`US`, `IN`, `GB`, `DE`, `FR`, `JP`, `KR`, `BR`, `CA`, `AU`) |
| **Trending Date** | `fetched_date_dt` | Date range picker (Day granularity) | Last 30 days |
| **Category** | `category_name` | Multi-select dropdown | All categories |

---

## 4. Dashboard Visuals (6 Visuals)

| # | Visual Name | Chart Type | X / Category / Group By | Value / Y-Axis | Color / Split |
|---|---|---|---|---|---|
| 1 | **Top Videos by Views** | Horizontal Bar Chart | `title` (Top 15 by Max `view_count`) | `MAX(view_count)` | `region` |
| 2 | **Views by Region** | Vertical Bar Chart | `region` (sorted DESC) | `SUM(view_count)` | — |
| 3 | **Category Performance** | Clustered Bar + Line Combo | `category_name` | Bar: `SUM(view_count)`, Line: `AVG(trending_score)` | — |
| 4 | **Channel Leaderboard** | Pivot / Aggregated Table | `channel_title` | `DISTINCT_COUNT(video_id)`, `DISTINCT_COUNT(region)`, `SUM(view_count)`, `AVG(engagement_rate_pct)`, `MAX(trending_score)` | — |
| 5 | **Engagement Rate by Region (%)** | Clustered Horizontal Bar | `region` | `AVG(engagement_rate_pct)` | `video_format` (Shorts vs Standard) |
| 6 | **Trending Velocity Over Time** | Multi-Series Line Chart | `fetched_date_dt` (Day) | `AVG(views_per_hour)` | `region` |

---

## 5. Step-by-Step Instructions to Import into QuickSight

### Prerequisites

1. Ensure the Terraform stack is deployed and the Glue Crawler has populated `youtube_trending_dev_db.processed`.
2. In the AWS Console, open **Amazon QuickSight** -> **Manage QuickSight** -> **Security & permissions** -> **Manage** and grant QuickSight read access to:
   - **Amazon Athena**
   - Your **processed** S3 bucket (`youtube-trending-dev-processed-<account_id>`)
   - Your **athena-results** S3 bucket (`youtube-trending-dev-athena-results-<account_id>`)

### Option A: Automated Import via AWS CLI (Using `dashboard_spec.json`)

1. Set your AWS account, region, and QuickSight user ARN:
   ```bash
   export AWS_ACCOUNT_ID=$(aws sts get-caller-identity --query Account --output text)
   export AWS_REGION="us-east-1"
   export QS_USER_ARN="arn:aws:quicksight:${AWS_REGION}:${AWS_ACCOUNT_ID}:user/default/Admin/your-user"
   ```
2. Extract `dataSource`, `dataSet`, and `dashboardDefinition` from `dashboard_spec.json` (substituting `${AWS_ACCOUNT_ID}` and `${AWS_REGION}`):
   ```bash
   jq --arg acct "$AWS_ACCOUNT_ID" --arg reg "$AWS_REGION" \
     '.dataSource' dashboards/quicksight/dashboard_spec.json > /tmp/qs-datasource.json

   aws quicksight create-data-source \
     --aws-account-id "$AWS_ACCOUNT_ID" \
     --cli-input-json file:///tmp/qs-datasource.json \
     --permissions "[{\"Principal\":\"${QS_USER_ARN}\",\"Actions\":[\"quicksight:DescribeDataSource\",\"quicksight:DescribeDataSourcePermissions\",\"quicksight:PassDataSource\",\"quicksight:UpdateDataSource\",\"quicksight:DeleteDataSource\",\"quicksight:UpdateDataSourcePermissions\"]}]"
   ```
3. Create the SPICE dataset:
   ```bash
   sed "s/\${AWS_ACCOUNT_ID}/${AWS_ACCOUNT_ID}/g; s/\${AWS_REGION}/${AWS_REGION}/g" \
     dashboards/quicksight/dashboard_spec.json | jq '.dataSet' > /tmp/qs-dataset.json

   aws quicksight create-data-set \
     --aws-account-id "$AWS_ACCOUNT_ID" \
     --cli-input-json file:///tmp/qs-dataset.json \
     --permissions "[{\"Principal\":\"${QS_USER_ARN}\",\"Actions\":[\"quicksight:DescribeDataSet\",\"quicksight:DescribeDataSetPermissions\",\"quicksight:PassDataSet\",\"quicksight:DescribeIngestion\",\"quicksight:ListIngestions\",\"quicksight:UpdateDataSet\",\"quicksight:DeleteDataSet\",\"quicksight:CreateIngestion\",\"quicksight:CancelIngestion\",\"quicksight:UpdateDataSetPermissions\"]}]"
   ```
4. Create the QuickSight Dashboard:
   ```bash
   sed "s/\${AWS_ACCOUNT_ID}/${AWS_ACCOUNT_ID}/g; s/\${AWS_REGION}/${AWS_REGION}/g" \
     dashboards/quicksight/dashboard_spec.json | jq '.dashboardDefinition' > /tmp/qs-definition.json

   aws quicksight create-dashboard \
     --aws-account-id "$AWS_ACCOUNT_ID" \
     --dashboard-id "youtube-trending-global-analytics" \
     --name "YouTube Trending Global Analytics" \
     --definition file:///tmp/qs-definition.json \
     --permissions "[{\"Principal\":\"${QS_USER_ARN}\",\"Actions\":[\"quicksight:DescribeDashboard\",\"quicksight:ListDashboardVersions\",\"quicksight:UpdateDashboardPermissions\",\"quicksight:QueryDashboard\",\"quicksight:UpdateDashboard\",\"quicksight:DeleteDashboard\",\"quicksight:DescribeDashboardPermissions\",\"quicksight:UpdateDashboardPublishedVersion\"]}]"
   ```
5. Schedule a 6-hour SPICE refresh (`create-refresh-schedule`) aligned with the Glue Crawler schedule (`cron(45 */6 * * ? *)`).

### Option B: Manual Setup in QuickSight Console

1. Open **QuickSight** -> **Datasets** -> **New dataset** -> **Athena**.
2. Name the data source `youtube-trending-athena-ds` and choose workgroup `youtube-trending-dev-analytics`.
3. Select database `youtube_trending_dev_db` and table `processed`, then select **Import to SPICE**.
4. In **Edit/Preview data**, add the 4 dataset calculated fields (`fetched_date_dt`, `category_name`, `engagement_rate_pct`, `video_format`) and click **Save & publish**.
5. Create an Analysis, add the 3 global filters (`region`, `fetched_date_dt`, `category_name`) pinned to the top controls bar, and build the 6 visuals listed in Section 4.
6. Click **Publish** -> **Publish dashboard** as `YouTube Trending Global Analytics`.
