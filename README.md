# YouTube Trending Data Pipeline

An end-to-end, low-cost, serverless data engineering pipeline on AWS that ingests trending YouTube videos across **10 regions** (`US`, `IN`, `GB`, `DE`, `FR`, `JP`, `KR`, `BR`, `CA`, `AU`) every 6 hours, stores raw JSON in Amazon S3 (with Glacier archival after 90 days), transforms and deduplicates records with AWS Glue PySpark into partitioned Parquet, catalogs tables with AWS Glue Crawler, and enables analytics in Amazon Athena and Amazon QuickSight.

---

## Architecture

```text
+--------------------+     Every 6 Hours      +----------------------------------+
|  Amazon EventBridge| ---------------------> |  AWS Lambda (Python 3.11)        |
|  rate(6 hours)     |                        |  src/lambda/fetch_trending.py    |
+--------------------+                        |  - Quota tracker (10k/day)       |
                                              |  - TTL cache + exp. backoff      |
                                              +----------------+-----------------+
                                                               |
                                                               | YouTube Data API v3
                                                               | videos.list (chart=mostPopular,
                                                               | maxResults=50, 10 regions)
                                                               v
+--------------------------------------------------------------------------------+
| Amazon S3 (Raw Bucket)                                                         |
| s3://<raw-bucket>/raw/year=YYYY/month=MM/day=DD/region=XX/trending_*.json      |
| Lifecycle: Transition to S3 Glacier after 90 days                              |
+--------------------------------------+-----------------------------------------+
                                       |
                                       | Scheduled Glue Trigger (every 6h +15m)
                                       v
+--------------------------------------------------------------------------------+
| AWS Glue 4.0 PySpark Job (2x G.1X On-Demand)                                   |
| src/glue/transform_trending.py                                                 |
| - Flatten snippet/statistics/contentDetails/topicDetails                       |
| - Parse ISO-8601 duration -> seconds, compute engagement_rate, views_per_hour, |
|   trending_score, is_short (<60s)                                              |
| - Data Quality gate (drop null video_id/view_count; fail if >5% bad rows)      |
| - Deduplicate by (video_id, region, fetched_date) keeping latest fetched_at    |
+--------------------------------------+-----------------------------------------+
                                       |
                                       v
+--------------------------------------------------------------------------------+
| Amazon S3 (Processed Bucket)                                                   |
| s3://<processed-bucket>/processed/fetched_date=YYYY-MM-DD/region=XX/*.parquet  |
+--------------------------------------+-----------------------------------------+
                                       |
                                       | AWS Glue Crawler (every 6h +30m)
                                       v
+--------------------------------------+-----------------------------------------+
| AWS Glue Data Catalog (youtube_trending_dev_db.processed)                      |
+------------------+-----------------------------------+-------------------------+
                   |                                   |
                   v                                   v
+----------------------------------+   +-----------------------------------------+
| Amazon Athena (SQL Analytics)    |   | Amazon QuickSight (BI Dashboard)        |
| sql/athena/*.sql                 |   | dashboards/quicksight/dashboard_spec.*  |
| Results -> s3://<athena-bucket>  |   +-----------------------------------------+
+----------------------------------+
```

---

## Project Structure

```text
youtube-trending-pipeline/
├── terraform/
│   ├── versions.tf                 # Terraform & AWS provider configuration
│   ├── variables.tf                # Configurable parameters & validations
│   ├── terraform.tfvars.example    # Example Terraform variable values
│   ├── s3.tf                       # Raw, processed, athena-results buckets & lifecycle
│   ├── iam.tf                      # Least-privilege IAM roles (Lambda, Glue ETL, Crawler)
│   ├── lambda_eventbridge.tf       # Lambda zip packaging + 6-hour EventBridge trigger
│   ├── glue_athena.tf              # Glue DB, Glue Job, Crawler, Trigger, Athena Workgroup
│   └── outputs.tf                  # Bucket names, ARNs, role ARNs, Glue/Athena outputs
├── src/
│   ├── lambda/
│   │   └── fetch_trending.py       # YouTube API v3 ingestion Lambda + local CLI
│   └── glue/
│       └── transform_trending.py   # Glue PySpark ETL + pure-Python transform helpers
├── sql/
│   └── athena/
│       ├── top_10_trending_by_views_per_region.sql
│       ├── category_performance.sql
│       ├── channel_leaderboard.sql
│       ├── trending_velocity_day_over_day.sql
│       └── engagement_rate_by_region.sql
├── dashboards/
│   ├── data/
│   │   └── trending_snapshot.json    # Committed dataset snapshot for public dashboards
│   ├── export_dashboard.py           # Generates snapshot JSON & GitHub Pages HTML
│   ├── streamlit_app.py              # Live Streamlit Community Cloud dashboard
│   └── quicksight/
│       ├── dashboard_spec.json       # QuickSight DataSource, DataSet, Dashboard spec
│       └── dashboard_spec.md         # Import & configuration walkthrough
├── docs/
│   └── index.html                    # GitHub Pages interactive Plotly.js dashboard
├── tests/
│   ├── test_transform.py           # Unit tests (flattening, metrics, dedup, DQ, Parquet)
│   └── test_fetch_trending.py      # Unit tests (S3 key, quota, cache, retries, partial fail)
├── .env.example
├── .gitignore
├── requirements.txt
└── README.md
```

---

## Prerequisites

- **Python 3.11+**
- **Terraform >= 1.5.0**
- **AWS CLI v2** configured with credentials (`aws configure`)
- **Google Cloud / YouTube Data API v3 Key**

---

## 1. How to Get a YouTube Data API v3 Key

1. Sign in to the [Google Cloud Console](https://console.cloud.google.com/).
2. Create a new project (e.g., `youtube-trending-pipeline`) or select an existing one.
3. Navigate to **APIs & Services** -> **Library**.
4. Search for **YouTube Data API v3** and click **Enable**.
5. Navigate to **APIs & Services** -> **Credentials** -> **+ Create Credentials** -> **API Key**.
6. Copy the generated key.
7. *(Recommended)* Click **Edit API key** -> **API restrictions** -> **Restrict key** -> select **YouTube Data API v3**.
8. Default quota is **10,000 units/day**. Each `videos.list` request costs **1 unit**, so 10 regions x 4 runs/day uses only **40 units/day** (0.4% of quota).

---

## 2. Local Setup

```bash
# 1. Create and activate a virtual environment
python -m venv .venv
# Linux/macOS:
source .venv/bin/activate
# Windows PowerShell:
# .\.venv\Scripts\Activate.ps1

# 2. Install Python dependencies
pip install -r requirements.txt

# 3. Configure local environment variables
cp .env.example .env
# Edit .env and set YOUTUBE_API_KEY, RAW_BUCKET, AWS_REGION

# 4. Run unit tests
pytest -v
```

---

## 3. Deploy Infrastructure with Terraform

```bash
cd terraform

# Copy example variables and set your YouTube API key
cp terraform.tfvars.example terraform.tfvars
# Edit terraform.tfvars (never commit terraform.tfvars to git)

# Initialize providers
terraform init

# Preview changes
terraform plan

# Provision S3 buckets, IAM roles, Lambda, EventBridge, Glue Job, Crawler, Athena Workgroup
terraform apply
```

Note the bucket names and ARNs printed by `terraform output`.

---

## 4. How to Test Lambda Locally

You can run the ingestion script locally in **dry-run** mode (calls YouTube API without writing to S3) or write raw JSON to a local directory:

```bash
# Load .env variables (PowerShell / Bash)
export YOUTUBE_API_KEY="your_real_api_key"
export AWS_REGION="us-east-1"

# Dry run for 2 regions (no S3 write)
python src/lambda/fetch_trending.py --regions US IN --dry-run

# Fetch all 10 regions and save partitioned JSON locally under ./tmp_raw/
python src/lambda/fetch_trending.py --local-dir ./tmp_raw
```

To invoke the deployed Lambda directly in AWS:

```bash
aws lambda invoke \
  --function-name youtube-trending-dev-fetch-trending \
  --payload '{}' \
  --cli-binary-format raw-in-base64-out \
  response.json && cat response.json
```

---

## 5. How to Run the AWS Glue Job

The Glue job runs automatically every 6 hours (`cron(15 */6 * * ? *)`), or you can trigger it on demand after raw files land in S3:

```bash
# Start the Glue PySpark transformation job
aws glue start-job-run --job-name youtube-trending-dev-transform-trending

# Check job run status
aws glue get-job-runs --job-name youtube-trending-dev-transform-trending --max-items 1

# Run the Glue Crawler to register new Parquet partitions in Athena
aws glue start-crawler --name youtube-trending-dev-processed-crawler
```

---

## 6. How to View Data in Amazon Athena & QuickSight

1. Open the **Amazon Athena** console in your deployment region.
2. Switch **Workgroup** to `youtube-trending-dev-analytics` (auto-configures the `athena-results` S3 bucket and a 10 GB per-query scan guardrail).
3. Select **Database**: `youtube_trending_dev_db` and verify table `processed` is listed.
4. Run any of the 5 analytics queries in `sql/athena/`:
   - `sql/athena/top_10_trending_by_views_per_region.sql`
   - `sql/athena/category_performance.sql`
   - `sql/athena/channel_leaderboard.sql`
   - `sql/athena/trending_velocity_day_over_day.sql`
   - `sql/athena/engagement_rate_by_region.sql`
5. For BI dashboards:
   - **Free Public Dashboards (Recommended for GitHub)**:
     - **GitHub Pages**: Static interactive dashboard in `docs/index.html` (generated via `python dashboards/export_dashboard.py`).
     - **Streamlit Community Cloud**: Live Python app at `dashboards/streamlit_app.py` (reads live S3 when AWS secrets are configured, or falls back to `dashboards/data/trending_snapshot.json`).
   - **Enterprise AWS BI**: Follow [dashboards/quicksight/dashboard_spec.md](dashboards/quicksight/dashboard_spec.md) to import `dashboards/quicksight/dashboard_spec.json`.

---

## 7. Push to GitHub & Host Public Dashboards (Free)

### Push to GitHub (Secrets Safe)

`.gitignore` excludes `.env`, `terraform/terraform.tfvars`, `.terraform/`, `*.tfstate*`, `tmp_raw/`, and `tmp_processed/`.

```bash
git add .
git commit -m "Add end-to-end YouTube Trending Data Pipeline and dashboards"
git branch -M main
git remote add origin https://github.com/<your-username>/<your-repo>.git
git push -u origin main
```

### Deploy Dashboard on GitHub Pages (`docs/index.html`)

1. Open your GitHub repository -> **Settings** -> **Pages**.
2. Under **Build and deployment**, set **Source** to **Deploy from a branch**.
3. Select branch **`main`** and folder **`/docs`**, then click **Save**.
4. Your live dashboard will be published at:
   `https://<your-username>.github.io/<your-repo>/`

### Deploy Dashboard on Streamlit Community Cloud (`dashboards/streamlit_app.py`)

1. Sign in at [share.streamlit.io](https://share.streamlit.io/) with your GitHub account.
2. Click **Create app** -> select your repository, branch `main`, and main file path:
   `dashboards/streamlit_app.py`
3. *(Optional — for live S3 data)* Open **Advanced settings -> Secrets** and add:
   ```toml
   RAW_BUCKET = "youtube-trending-dev-raw-755329540298"
   AWS_REGION = "us-east-1"
   AWS_ACCESS_KEY_ID = "your_readonly_s3_access_key"
   AWS_SECRET_ACCESS_KEY = "your_readonly_s3_secret_key"
   ```
   *(If omitted, the app automatically loads `dashboards/data/trending_snapshot.json`.)*
4. Click **Deploy** to get your live URL: `https://<your-app>.streamlit.app`.

---

## 8. Monthly Cost Estimate (Low-Cost On-Demand Architecture)

Assuming 4 runs/day (every 6 hours), 10 regions x 50 videos = 500 records/run (~1.5 MB raw JSON/run, ~45 MB/month):

| Service | Usage Assumptions | Estimated Monthly Cost (USD) |
|---|---|---|
| **YouTube Data API v3** | 40 quota units/day (limit: 10,000/day) | **$0.00** (Free quota) |
| **AWS Lambda** | 120 invocations/mo, 256 MB, ~10s avg | **$0.00** (Within Always-Free tier) |
| **Amazon EventBridge** | 120 scheduled rule triggers/mo | **$0.00** (Free for AWS service targets) |
| **Amazon S3** | < 1 GB raw + processed + Glacier after 90d | **~$0.05** |
| **AWS Glue ETL (On-Demand)** | 2x G.1X (2 DPU) x ~2 min/run x 120 runs/mo (~8 DPU-hrs @ \$0.44/DPU-hr) | **~$3.52** *(or ~\$0.88/mo if scheduled 1x/day)* |
| **AWS Glue Crawler** | 2 DPU x ~1 min/run x 120 runs/mo (~4 DPU-hrs) | **~$1.76** *(or ~\$0.44/mo if scheduled 1x/day)* |
| **Amazon Athena** | Partitioned Snappy Parquet scans (< 10 GB/mo @ \$5/TB) | **< $0.05** |
| **Total (Pipeline Core)** | Without QuickSight Author license | **~$5.40 / month** |
| **Amazon QuickSight** *(optional)* | 1 Author (SPICE included up to 10 GB) | **\$24.00 / month** (Standard/Enterprise Author) |

> **Cost Tip:** Adjusting `glue_job_schedule` and `glue_crawler_schedule` in `terraform/variables.tf` from every 6 hours to once daily (`cron(15 0 * * ? *)`) reduces monthly Glue costs to **~$1.40/month** while keeping 6-hour raw ingestion intact.
