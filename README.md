<p align="center">
  <img src="assets/logo.png" alt="YouTube Data Pipeline Logo" width="420" />
</p>

<h1 align="center">YouTube Trending Data Pipeline</h1>

<p align="center">
  <strong>End-to-end serverless AWS data engineering pipeline tracking trending YouTube videos across 10 global regions</strong>
</p>

<p align="center">
  <img src="https://img.shields.io/badge/Python-3.11-3776AB?style=flat-square&logo=python&logoColor=white" alt="Python 3.11" />
  <img src="https://img.shields.io/badge/AWS-Lambda%20%7C%20S3%20%7C%20Glue%20%7C%20Athena-FF9900?style=flat-square&logo=amazonaws&logoColor=white" alt="AWS" />
  <img src="https://img.shields.io/badge/Terraform-IaC-7B42BC?style=flat-square&logo=terraform&logoColor=white" alt="Terraform" />
  <img src="https://img.shields.io/badge/PySpark-Glue%204.0-E25A1C?style=flat-square&logo=apachespark&logoColor=white" alt="PySpark" />
  <img src="https://img.shields.io/badge/Dashboards-Pages%20%7C%20Streamlit%20%7C%20QuickSight-EF4444?style=flat-square" alt="Dashboards" />
</p>

---

## Overview

This project implements a production-grade, low-cost data pipeline that collects top trending YouTube videos every 6 hours across **10 regions** (`US`, `IN`, `GB`, `DE`, `FR`, `JP`, `KR`, `BR`, `CA`, `AU`), archives raw JSON in Amazon S3, transforms and deduplicates records with AWS Glue (PySpark) into partitioned Parquet, catalogs schemas for Amazon Athena SQL analytics, and serves interactive dashboards via **GitHub Pages**, **Streamlit Community Cloud**, and **Amazon QuickSight**.

### Key Highlights
- **Resilient Ingestion (`src/lambda/fetch_trending.py`)**: Calls YouTube Data API v3 (`videos.list`, `chart=mostPopular`, `maxResults=50`) with a 10,000 units/day quota ledger, TTL response caching, exponential backoff with jitter, and per-region error isolation.
- **Infrastructure as Code (`terraform/`)**: Provisions encrypted S3 buckets (`raw`, `processed`, `athena-results`), 90-day Glacier lifecycle archival, least-privilege IAM roles, EventBridge 6-hour scheduler, Glue 4.0 ETL job, Glue Crawler, and Athena Workgroup.
- **PySpark ETL & Data Quality (`src/glue/transform_trending.py`)**: Flattens nested JSON, parses ISO-8601 durations to seconds, derives `engagement_rate`, `views_per_hour`, `trending_score`, and `is_short`, deduplicates by `(video_id, region, fetched_date)`, and fails the job if `>5%` of rows fail DQ checks.
- **Analytics & Public Dashboards**: Includes 5 ready-to-run Athena SQL queries, QuickSight spec (`JSON` + `MD`), a zero-server GitHub Pages dashboard (`docs/index.html`), and a Streamlit Cloud app (`dashboards/streamlit_app.py`).

---

## System Architecture

<p align="center">
  <img src="assets/architecture_flow.jpg" alt="YouTube Trending Data Pipeline System Flow" width="100%" />
</p>

<details>
<summary>View Text Architecture Diagram</summary>

```text
+--------------------+     Every 6 Hours      +----------------------------------+
|  Amazon EventBridge| ---------------------> |  AWS Lambda (Python 3.11)        |
|  rate(6 hours)     |                        |  src/lambda/fetch_trending.py    |
+--------------------+                        |  - Quota tracker (10k/day)       |
                                              |  - TTL cache + exp. backoff      |
                                              +----------------+-----------------+
                                                               |
                                                               | YouTube Data API v3
                                                               | videos.list (10 regions)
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
| - ISO-8601 duration -> seconds, engagement_rate, views_per_hour,               |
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
| Amazon Athena (SQL Analytics)    |   | Dashboards                              |
| sql/athena/*.sql                 |   | - QuickSight (dashboards/quicksight/)   |
| Results -> s3://<athena-bucket>  |   | - GitHub Pages (docs/index.html)        |
+----------------------------------+   | - Streamlit Cloud (streamlit_app.py)    |
                                       +-----------------------------------------+
```

</details>

---

## Project Structure

```text
youtube-trending-pipeline/
├── assets/
│   ├── logo.png                                # Project logo
│   └── architecture_flow.jpg                   # System flow diagram
├── terraform/
│   ├── versions.tf                             # Terraform & AWS provider config
│   ├── variables.tf                            # Input variables & validations
│   ├── terraform.tfvars.example                # Variable template (safe to commit)
│   ├── s3.tf                                   # S3 buckets & 90-day Glacier lifecycle
│   ├── iam.tf                                  # Least-privilege IAM roles
│   ├── lambda_eventbridge.tf                   # Lambda zip packaging + 6h EventBridge rule
│   ├── glue_athena.tf                          # Glue DB, Job, Crawler, Trigger, Athena Workgroup
│   └── outputs.tf                              # Bucket names, ARNs, role ARNs
├── src/
│   ├── lambda/
│   │   └── fetch_trending.py                   # YouTube Data API v3 ingestion Lambda & CLI
│   └── glue/
│       └── transform_trending.py               # Glue PySpark ETL & local Parquet runner
├── sql/
│   └── athena/
│       ├── top_10_trending_by_views_per_region.sql
│       ├── category_performance.sql
│       ├── channel_leaderboard.sql
│       ├── trending_velocity_day_over_day.sql
│       └── engagement_rate_by_region.sql
├── dashboards/
│   ├── data/
│   │   └── trending_snapshot.json              # Transformed 490-row snapshot for public BI
│   ├── export_dashboard.py                     # Generates snapshot JSON & docs/index.html
│   ├── streamlit_app.py                        # Streamlit Community Cloud dashboard
│   └── quicksight/
│       ├── dashboard_spec.json                 # QuickSight DataSource, DataSet & Dashboard spec
│       └── dashboard_spec.md                   # QuickSight import guide
├── docs/
│   └── index.html                              # GitHub Pages interactive Plotly.js dashboard
├── tests/
│   ├── test_transform.py                       # PySpark-equivalent transform, DQ & dedup tests
│   └── test_fetch_trending.py                  # Quota, cache, retry & partial-failure tests
├── .streamlit/
│   └── config.toml                             # Streamlit dark theme configuration
├── .env.example                                # Local environment variables template
├── .gitignore
├── requirements.txt
└── README.md
```

---

## Getting Started

### 1. Get a YouTube Data API v3 Key
1. Open the [Google Cloud Console](https://console.cloud.google.com/) and create/select a project.
2. Enable **YouTube Data API v3** in **APIs & Services -> Library**.
3. Create an API key under **APIs & Services -> Credentials -> + Create Credentials -> API Key**.
4. *(Recommended)* Restrict the key to **YouTube Data API v3**.
   - Free quota is **10,000 units/day**; 10 regions x 4 runs/day consumes only **40 units/day**.

### 2. Local Setup & Unit Tests

```bash
# Install dependencies
pip install -r requirements.txt

# Configure local environment
cp .env.example .env
# Add your YOUTUBE_API_KEY in .env

# Run unit tests (24 tests)
pytest -v
```

### 3. Test Ingestion & Transformation Locally

```bash
# Dry-run test against YouTube Data API v3
python src/lambda/fetch_trending.py --regions US IN --dry-run

# Fetch all 10 regions into ./tmp_raw/
python src/lambda/fetch_trending.py --local-dir ./tmp_raw

# Transform raw JSON to partitioned Parquet in ./tmp_processed/
python src/glue/transform_trending.py --local-input-dir ./tmp_raw --local-output-dir ./tmp_processed

# Refresh static dashboard snapshot & GitHub Pages HTML
python dashboards/export_dashboard.py
```

---

## Deploy to AWS with Terraform

```bash
cd terraform
cp terraform.tfvars.example terraform.tfvars
# Set youtube_api_key inside terraform.tfvars (never commit terraform.tfvars)

terraform init
terraform plan
terraform apply
```

### Run & Verify AWS Components

```bash
# Trigger Lambda ingestion manually
aws lambda invoke --function-name youtube-trending-dev-fetch-trending --payload '{}' response.json

# Run Glue PySpark ETL job and Crawler
aws glue start-job-run --job-name youtube-trending-dev-transform-trending
aws glue start-crawler --name youtube-trending-dev-processed-crawler
```

### View Analytics in Amazon Athena
1. Open **Amazon Athena** -> switch Workgroup to `youtube-trending-dev-analytics`.
2. Select database `youtube_trending_dev_db` and table `processed`.
3. Execute any query in [`sql/athena/`](sql/athena/).

---

## Public Dashboards (Free Hosting)

### 1. GitHub Pages (`docs/index.html`) + Automated Daily GitHub Actions
1. Push this repository to GitHub.
2. Open **Settings -> Pages** -> set **Source** to **Deploy from a branch** (`main`, folder `/docs`).
3. Visit `https://<your-username>.github.io/<your-repo>/`.
4. *(Optional Auto-Refresh)* The workflow [`.github/workflows/refresh_dashboard.yml`](.github/workflows/refresh_dashboard.yml) runs daily at `02:00 UTC` (and manually via **Actions -> Refresh Public Dashboard -> Run workflow**). Add **either** `YOUTUBE_API_KEY` **or** read-only AWS S3 secrets (`RAW_BUCKET`, `AWS_REGION`, `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`) in **Settings -> Secrets and variables -> Actions**.
5. Unit tests run automatically on every push via [`.github/workflows/ci.yml`](.github/workflows/ci.yml).

### 2. Streamlit Community Cloud (`dashboards/streamlit_app.py`)
1. Open [share.streamlit.io](https://share.streamlit.io/), click **Create app**, select this repo (`main`), and set main file path to `dashboards/streamlit_app.py`.
2. *(Optional live S3 mode)* Add `RAW_BUCKET`, `AWS_REGION`, `AWS_ACCESS_KEY_ID`, and `AWS_SECRET_ACCESS_KEY` (using a read-only IAM user) in **App Settings -> Secrets**. Without secrets, it automatically loads `dashboards/data/trending_snapshot.json`.
3. Test locally anytime via:
   ```bash
   streamlit run dashboards/streamlit_app.py
   ```

### 3. Amazon QuickSight
Follow [`dashboards/quicksight/dashboard_spec.md`](dashboards/quicksight/dashboard_spec.md) to import [`dashboards/quicksight/dashboard_spec.json`](dashboards/quicksight/dashboard_spec.json) (6 visuals, 6 calculated fields, Region/Date/Category filters).

---

## Sample Transformed Data

Sample rows produced from live YouTube Data API v3 data (`490` deduplicated rows across `10` regions):

| `region` | `title` | `view_count` | `engagement_rate` | `is_short` |
|---|---|---:|---:|:---:|
| `IN` | मोर करेजा हो \| Power Star #Pawan Singh \| Mor Kareja Ho | 22,703,265 | 1.10% | `false` |
| `AU` | Star Wars: Starfighter \| Teaser Trailer | 21,795,624 | 1.56% | `false` |
| `FR` | Marvel’s Iron Man \| Official Reveal Trailer | 18,972,751 | 2.69% | `false` |
| `US` | Marvel’s Iron Man \| Official Reveal Trailer | 18,957,463 | 2.69% | `false` |
| `AU` | River \| Official Trailer 2 | 9,177,884 | 0.11% | `false` |

---

## Monthly Cost Estimate

| Service | Usage Assumptions | Estimated Cost (USD) |
|---|---|---:|
| **YouTube Data API v3** | 40 units/day (limit: 10,000/day) | **$0.00** |
| **AWS Lambda + EventBridge** | 120 runs/mo, 256 MB | **$0.00** (Free Tier) |
| **Amazon S3** | < 1 GB raw + processed + 90d Glacier | **~$0.05** |
| **AWS Glue (On-Demand)** | 2x `G.1X` ETL + Crawler (`cron(15 */6 * * ? *)`) | **~$5.28** *(~$1.32/mo if run 1x/day)* |
| **Amazon Athena** | Partitioned Snappy Parquet scans (< 10 GB/mo) | **< $0.05** |
| **GitHub Pages / Streamlit Cloud** | Public repository hosting | **$0.00** |
| **Amazon QuickSight** *(optional)* | 1 Author (enterprise BI) | **\$24.00** |
