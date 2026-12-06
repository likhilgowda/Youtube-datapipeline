"""Streamlit Cloud dashboard for the YouTube Trending Data Pipeline.

Implements the 6-visual analytics layout and global filters defined in
dashboards/quicksight/dashboard_spec.json. Reads live data from AWS S3 when
credentials/bucket secrets are configured, or falls back automatically to the
committed snapshot at dashboards/data/trending_snapshot.json.
"""

from __future__ import annotations

import json
import os
import sys
from pathlib import Path
from typing import Any

import boto3
import pandas as pd
import plotly.express as px
import plotly.graph_objects as go
import streamlit as st
from botocore.exceptions import ClientError, NoCredentialsError

PROJECT_ROOT = Path(__file__).resolve().parents[1]
GLUE_DIR = PROJECT_ROOT / "src" / "glue"
if str(GLUE_DIR) not in sys.path:
    sys.path.insert(0, str(GLUE_DIR))

import transform_trending as tt  # noqa: E402

SNAPSHOT_PATH = PROJECT_ROOT / "dashboards" / "data" / "trending_snapshot.json"

CATEGORY_MAP: dict[str, str] = {
    "1": "Film & Animation",
    "2": "Autos & Vehicles",
    "10": "Music",
    "15": "Pets & Animals",
    "17": "Sports",
    "19": "Travel & Events",
    "20": "Gaming",
    "22": "People & Blogs",
    "23": "Comedy",
    "24": "Entertainment",
    "25": "News & Politics",
    "26": "Howto & Style",
    "27": "Education",
    "28": "Science & Technology",
    "29": "Nonprofits & Activism",
}


def _get_setting(key: str, default: str = "") -> str:
    """Read configuration from Streamlit secrets first, then environment variables."""
    try:
        if key in st.secrets:
            return str(st.secrets[key])
    except Exception:  # noqa: BLE001 - secrets.toml may not exist locally
        pass
    return os.environ.get(key, default)


@st.cache_data(ttl=1800, show_spinner="Loading YouTube trending data...")
def load_data() -> tuple[pd.DataFrame, str]:
    """Load transformed data from S3 raw bucket (if configured) or local snapshot."""
    raw_bucket = _get_setting("RAW_BUCKET").strip()
    aws_region = _get_setting("AWS_REGION", "us-east-1").strip()
    aws_key = _get_setting("AWS_ACCESS_KEY_ID").strip()
    aws_secret = _get_setting("AWS_SECRET_ACCESS_KEY").strip()

    if raw_bucket and aws_key and aws_secret:
        try:
            s3 = boto3.client(
                "s3",
                region_name=aws_region,
                aws_access_key_id=aws_key,
                aws_secret_access_key=aws_secret,
            )
            paginator = s3.get_paginator("list_objects_v2")
            raw_docs: list[dict[str, Any]] = []
            for page in paginator.paginate(Bucket=raw_bucket, Prefix="raw/"):
                for obj in page.get("Contents", []):
                    if obj["Key"].endswith(".json"):
                        body = s3.get_object(Bucket=raw_bucket, Key=obj["Key"])["Body"].read()
                        raw_docs.append(json.loads(body.decode("utf-8")))
            if raw_docs:
                df = pd.DataFrame(tt.transform_records(raw_docs))
                df["category_name"] = df["category_id"].astype(str).map(
                    lambda cid: CATEGORY_MAP.get(cid, f"Category {cid}")
                )
                return df, f"Live S3 (s3://{raw_bucket}/raw/)"
        except (ClientError, NoCredentialsError):
            pass

    if SNAPSHOT_PATH.exists():
        df = pd.read_json(SNAPSHOT_PATH)
        if "category_name" not in df.columns:
            df["category_name"] = df["category_id"].astype(str).map(
                lambda cid: CATEGORY_MAP.get(cid, f"Category {cid}")
            )
        return df, "Committed Pipeline Snapshot"

    raise FileNotFoundError(
        f"No data source available. Run dashboards/export_dashboard.py to create {SNAPSHOT_PATH}."
    )


def format_compact(num: float) -> str:
    """Format large integer counts into readable K/M/B strings."""
    if num >= 1e9:
        return f"{num / 1e9:.2f}B"
    if num >= 1e6:
        return f"{num / 1e6:.2f}M"
    if num >= 1e3:
        return f"{num / 1e3:.1f}K"
    return f"{int(num)}"


def main() -> None:
    st.set_page_config(
        page_title="YouTube Trending Global Analytics",
        page_icon="▶",
        layout="wide",
    )

    st.title("YouTube Trending Global Analytics")
    st.caption("10 Regions • YouTube Data API v3 • AWS Lambda -> S3 -> PySpark ETL -> Analytics")

    df, source_label = load_data()
    df["fetched_date"] = df["fetched_date"].astype(str)
    df["region"] = df["region"].astype(str)
    df["engagement_rate_pct"] = df["engagement_rate"] * 100.0
    df["video_format"] = df["is_short"].map(
        lambda s: "YouTube Short (<60s)" if bool(s) else "Standard Video"
    )

    # Sidebar Filters
    st.sidebar.header("Dashboard Filters")
    st.sidebar.info(f"Source: **{source_label}**")

    all_regions = sorted(df["region"].dropna().unique().tolist())
    selected_regions = st.sidebar.multiselect("Region", all_regions, default=all_regions)

    all_dates = sorted(df["fetched_date"].dropna().unique().tolist(), reverse=True)
    selected_dates = st.sidebar.multiselect("Trending Date", all_dates, default=all_dates)

    all_categories = sorted(df["category_name"].dropna().unique().tolist())
    selected_categories = st.sidebar.multiselect("Category", all_categories, default=all_categories)

    format_choice = st.sidebar.radio(
        "Video Format",
        ["All Formats", "Standard Video", "YouTube Short (<60s)"],
    )

    filtered = df[
        df["region"].isin(selected_regions)
        & df["fetched_date"].isin(selected_dates)
        & df["category_name"].isin(selected_categories)
    ]
    if format_choice != "All Formats":
        filtered = filtered[filtered["video_format"] == format_choice]

    if filtered.empty:
        st.warning("No rows match the selected filters.")
        return

    # KPI Row
    k1, k2, k3, k4, k5 = st.columns(5)
    k1.metric("Trending Entries", f"{len(filtered):,}")
    k2.metric("Unique Videos", f"{filtered['video_id'].nunique():,}")
    k3.metric("Total Views", format_compact(float(filtered["view_count"].sum())))
    k4.metric("Avg Engagement", f"{filtered['engagement_rate_pct'].mean():.2f}%")
    k5.metric("Shorts Share", f"{filtered['is_short'].mean() * 100:.1f}%")

    # Row 1: Top Videos & Views by Region
    c1, c2 = st.columns(2)
    with c1:
        st.subheader("1. Top Videos by Views")
        top_videos = (
            filtered.sort_values("view_count", ascending=False)
            .drop_duplicates(subset=["video_id"])
            .head(15)
            .sort_values("view_count", ascending=True)
        )
        top_videos["short_title"] = top_videos["title"].str.slice(0, 42)
        fig_top = px.bar(
            top_videos,
            x="view_count",
            y="short_title",
            color="region",
            orientation="h",
            hover_data=["title", "channel_title", "engagement_rate_pct"],
            labels={"view_count": "Views", "short_title": "Video Title"},
        )
        fig_top.update_layout(height=420, margin=dict(t=10, b=30, l=10, r=10))
        st.plotly_chart(fig_top, use_container_width=True)

    with c2:
        st.subheader("2. Views by Region")
        views_reg = (
            filtered.groupby("region", as_index=False)["view_count"]
            .sum()
            .sort_values("view_count", ascending=False)
        )
        fig_reg = px.bar(
            views_reg,
            x="region",
            y="view_count",
            color="view_count",
            color_continuous_scale="Blues",
            labels={"region": "Region", "view_count": "Total Views"},
        )
        fig_reg.update_layout(height=420, coloraxis_showscale=False, margin=dict(t=10, b=30, l=10, r=10))
        st.plotly_chart(fig_reg, use_container_width=True)

    # Row 2: Category Performance & Engagement Rate by Region
    c3, c4 = st.columns(2)
    with c3:
        st.subheader("3. Category Performance (Views & Avg Trending Score)")
        cat_perf = (
            filtered.groupby("category_name", as_index=False)
            .agg(total_views=("view_count", "sum"), avg_score=("trending_score", "mean"))
            .sort_values("total_views", ascending=False)
        )
        fig_cat = go.Figure()
        fig_cat.add_trace(
            go.Bar(x=cat_perf["category_name"], y=cat_perf["total_views"], name="Total Views")
        )
        fig_cat.add_trace(
            go.Scatter(
                x=cat_perf["category_name"],
                y=cat_perf["avg_score"],
                name="Avg Trending Score",
                yaxis="y2",
                mode="lines+markers",
            )
        )
        fig_cat.update_layout(
            height=420,
            margin=dict(t=20, b=80, l=10, r=40),
            xaxis=dict(tickangle=-30),
            yaxis=dict(title="Total Views"),
            yaxis2=dict(title="Avg Score", overlaying="y", side="right", showgrid=False),
            legend=dict(orientation="h", y=1.12),
        )
        st.plotly_chart(fig_cat, use_container_width=True)

    with c4:
        st.subheader("5. Engagement Rate by Region (%)")
        eng_reg = (
            filtered.groupby(["region", "video_format"], as_index=False)["engagement_rate_pct"]
            .mean()
            .sort_values("region")
        )
        fig_eng = px.bar(
            eng_reg,
            x="engagement_rate_pct",
            y="region",
            color="video_format",
            barmode="group",
            orientation="h",
            labels={"engagement_rate_pct": "Avg Engagement Rate (%)", "region": "Region"},
        )
        fig_eng.update_layout(height=420, legend=dict(orientation="h", y=1.12), margin=dict(t=20, b=30, l=10, r=10))
        st.plotly_chart(fig_eng, use_container_width=True)

    # Row 3: Trending Velocity Over Time
    st.subheader("6. Trending Velocity Over Time (Avg Views/Hour)")
    vel = (
        filtered.groupby(["fetched_date", "region"], as_index=False)["views_per_hour"]
        .mean()
        .sort_values("fetched_date")
    )
    fig_vel = px.line(
        vel,
        x="fetched_date",
        y="views_per_hour",
        color="region",
        markers=True,
        labels={"fetched_date": "Date", "views_per_hour": "Avg Views / Hour"},
    )
    fig_vel.update_layout(height=360, margin=dict(t=10, b=30, l=10, r=10))
    st.plotly_chart(fig_vel, use_container_width=True)

    # Row 4: Channel Leaderboard
    st.subheader("4. Channel Leaderboard (Top 25 Creators)")
    leaderboard = (
        filtered.groupby("channel_title", as_index=False)
        .agg(
            unique_videos=("video_id", "nunique"),
            regions_reached=("region", "nunique"),
            cumulative_views=("view_count", "sum"),
            avg_engagement_pct=("engagement_rate_pct", "mean"),
            peak_trending_score=("trending_score", "max"),
        )
        .sort_values("cumulative_views", ascending=False)
        .head(25)
        .reset_index(drop=True)
    )
    leaderboard.index = leaderboard.index + 1
    leaderboard["avg_engagement_pct"] = leaderboard["avg_engagement_pct"].round(2)
    leaderboard["peak_trending_score"] = leaderboard["peak_trending_score"].round(0).astype(int)
    st.dataframe(leaderboard, use_container_width=True)


if __name__ == "__main__":
    main()
