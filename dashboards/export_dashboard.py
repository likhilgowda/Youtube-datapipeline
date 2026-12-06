"""Export transformed YouTube trending data to JSON snapshot and GitHub Pages HTML.

Reads partitioned Parquet files from `tmp_processed/` (or transforms `tmp_raw/`
if Parquet does not exist yet), writes `dashboards/data/trending_snapshot.json`,
and generates a self-contained interactive Plotly.js dashboard at `docs/index.html`
for zero-cost hosting on GitHub Pages.
"""

from __future__ import annotations

import argparse
import json
import sys
from pathlib import Path
from typing import Any

import pandas as pd

PROJECT_ROOT = Path(__file__).resolve().parents[1]
GLUE_DIR = PROJECT_ROOT / "src" / "glue"
if str(GLUE_DIR) not in sys.path:
    sys.path.insert(0, str(GLUE_DIR))

import transform_trending as tt  # noqa: E402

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


def load_transformed_dataframe(processed_dir: Path, raw_dir: Path) -> pd.DataFrame:
    """Load transformed Parquet dataset or transform raw JSON files on the fly."""
    parquet_files = list(processed_dir.rglob("*.parquet"))
    if parquet_files:
        df = pd.read_parquet(processed_dir)
    else:
        json_files = sorted(raw_dir.rglob("*.json"))
        if not json_files:
            raise FileNotFoundError(
                f"No Parquet files in {processed_dir} and no raw JSON files in {raw_dir}."
            )
        raw_docs = [json.loads(p.read_text(encoding="utf-8")) for p in json_files]
        df = pd.DataFrame(tt.transform_records(raw_docs))

    if "category_name" not in df.columns:
        df["category_name"] = df["category_id"].astype(str).map(
            lambda cid: CATEGORY_MAP.get(cid, f"Category {cid}")
        )
    df["fetched_date"] = df["fetched_date"].astype(str)
    df["region"] = df["region"].astype(str)
    return df


def build_snapshot_records(df: pd.DataFrame) -> list[dict[str, Any]]:
    """Select and serialize dashboard-ready columns cleanly to JSON-safe dicts."""
    keep_cols = [
        "video_id",
        "title",
        "channel_id",
        "channel_title",
        "published_at",
        "category_id",
        "category_name",
        "view_count",
        "like_count",
        "comment_count",
        "duration",
        "duration_iso",
        "region",
        "fetched_at",
        "fetched_date",
        "engagement_rate",
        "views_per_hour",
        "trending_score",
        "is_short",
    ]
    available = [c for c in keep_cols if c in df.columns]
    records: list[dict[str, Any]] = []
    for row in df[available].to_dict(orient="records"):
        clean: dict[str, Any] = {}
        for key, val in row.items():
            if pd.isna(val):
                clean[key] = None
            elif hasattr(val, "item"):
                clean[key] = val.item()
            else:
                clean[key] = val
        records.append(clean)
    return records


HTML_TEMPLATE = r"""<!DOCTYPE html>
<html lang="en">
<head>
  <meta charset="UTF-8" />
  <meta name="viewport" content="width=device-width, initial-scale=1.0" />
  <title>YouTube Trending Global Analytics Dashboard</title>
  <script src="https://cdn.plot.ly/plotly-2.35.2.min.js"></script>
  <style>
    :root {
      --bg: #0b1120;
      --surface: #111827;
      --surface-alt: #1e293b;
      --border: #293548;
      --text: #f8fafc;
      --muted: #94a3b8;
      --accent: #ef4444;
      --accent-soft: rgba(239, 68, 68, 0.14);
      --blue: #38bdf8;
      --green: #22c55e;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: Inter, -apple-system, BlinkMacSystemFont, "Segoe UI", Roboto, sans-serif;
      background: var(--bg);
      color: var(--text);
      line-height: 1.5;
    }
    header {
      padding: 1.5rem 2rem;
      border-bottom: 1px solid var(--border);
      background: linear-gradient(180deg, rgba(239, 68, 68, 0.09), transparent);
      display: flex;
      flex-wrap: wrap;
      justify-content: space-between;
      align-items: center;
      gap: 1rem;
    }
    .brand h1 {
      margin: 0;
      font-size: 1.5rem;
      font-weight: 700;
      letter-spacing: -0.02em;
    }
    .brand p {
      margin: 0.25rem 0 0;
      color: var(--muted);
      font-size: 0.9rem;
    }
    .badge {
      background: var(--accent-soft);
      color: #fca5a5;
      border: 1px solid rgba(239, 68, 68, 0.35);
      padding: 0.35rem 0.75rem;
      border-radius: 999px;
      font-size: 0.8rem;
      font-weight: 600;
    }
    main {
      max-width: 1440px;
      margin: 0 auto;
      padding: 1.5rem 2rem 3rem;
    }
    .filters {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(210px, 1fr));
      gap: 1rem;
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 1rem 1.25rem;
      margin-bottom: 1.5rem;
    }
    .filter-group label {
      display: block;
      font-size: 0.75rem;
      text-transform: uppercase;
      letter-spacing: 0.06em;
      color: var(--muted);
      margin-bottom: 0.4rem;
    }
    select, button {
      width: 100%;
      background: var(--surface-alt);
      color: var(--text);
      border: 1px solid var(--border);
      border-radius: 8px;
      padding: 0.55rem 0.75rem;
      font-size: 0.9rem;
    }
    button.reset-btn {
      cursor: pointer;
      background: var(--accent-soft);
      border-color: rgba(239, 68, 68, 0.4);
      color: #fecaca;
      font-weight: 600;
      margin-top: 1.35rem;
    }
    button.reset-btn:hover { background: rgba(239, 68, 68, 0.25); }
    .kpis {
      display: grid;
      grid-template-columns: repeat(auto-fit, minmax(190px, 1fr));
      gap: 1rem;
      margin-bottom: 1.5rem;
    }
    .kpi-card {
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 1rem 1.25rem;
    }
    .kpi-label {
      font-size: 0.78rem;
      color: var(--muted);
      text-transform: uppercase;
      letter-spacing: 0.05em;
    }
    .kpi-value {
      font-size: 1.65rem;
      font-weight: 700;
      margin-top: 0.25rem;
    }
    .grid {
      display: grid;
      grid-template-columns: repeat(12, 1fr);
      gap: 1.25rem;
    }
    .card {
      grid-column: span 6;
      background: var(--surface);
      border: 1px solid var(--border);
      border-radius: 12px;
      padding: 1rem 1.25rem;
      min-height: 400px;
    }
    .card.full { grid-column: span 12; }
    .card h2 {
      margin: 0 0 0.75rem;
      font-size: 1rem;
      font-weight: 600;
      color: var(--text);
    }
    .chart { width: 100%; height: 340px; }
    .table-wrap {
      overflow-x: auto;
      max-height: 360px;
    }
    table {
      width: 100%;
      border-collapse: collapse;
      font-size: 0.87rem;
    }
    th, td {
      text-align: left;
      padding: 0.6rem 0.75rem;
      border-bottom: 1px solid var(--border);
    }
    th {
      position: sticky;
      top: 0;
      background: var(--surface-alt);
      color: var(--muted);
      font-weight: 600;
      font-size: 0.78rem;
      text-transform: uppercase;
    }
    td.num, th.num { text-align: right; }
    tr:hover td { background: rgba(56, 189, 248, 0.06); }
    footer {
      text-align: center;
      color: var(--muted);
      font-size: 0.82rem;
      padding: 1.5rem 2rem 2.5rem;
    }
    @media (max-width: 960px) {
      .card { grid-column: span 12; }
    }
  </style>
</head>
<body>
  <header>
    <div class="brand">
      <h1>YouTube Trending Global Analytics</h1>
      <p>10 Regions &bull; YouTube Data API v3 &bull; AWS Lambda &rarr; S3 &rarr; PySpark ETL &rarr; Parquet</p>
    </div>
    <div class="badge" id="snapshot-badge">Snapshot Loaded</div>
  </header>

  <main>
    <section class="filters">
      <div class="filter-group">
        <label for="regionFilter">Region</label>
        <select id="regionFilter"><option value="ALL">All Regions (10)</option></select>
      </div>
      <div class="filter-group">
        <label for="dateFilter">Fetched Date</label>
        <select id="dateFilter"><option value="ALL">All Dates</option></select>
      </div>
      <div class="filter-group">
        <label for="categoryFilter">Category</label>
        <select id="categoryFilter"><option value="ALL">All Categories</option></select>
      </div>
      <div class="filter-group">
        <label for="formatFilter">Video Format</label>
        <select id="formatFilter">
          <option value="ALL">All Formats</option>
          <option value="STANDARD">Standard Videos (&ge;60s)</option>
          <option value="SHORT">YouTube Shorts (&lt;60s)</option>
        </select>
      </div>
      <div class="filter-group">
        <button class="reset-btn" id="resetBtn">Reset Filters</button>
      </div>
    </section>

    <section class="kpis">
      <div class="kpi-card"><div class="kpi-label">Trending Entries</div><div class="kpi-value" id="kpiVideos">-</div></div>
      <div class="kpi-card"><div class="kpi-label">Unique Videos</div><div class="kpi-value" id="kpiUnique">-</div></div>
      <div class="kpi-card"><div class="kpi-label">Total Views</div><div class="kpi-value" id="kpiViews">-</div></div>
      <div class="kpi-card"><div class="kpi-label">Avg Engagement Rate</div><div class="kpi-value" id="kpiEngagement">-</div></div>
      <div class="kpi-card"><div class="kpi-label">Shorts Share</div><div class="kpi-value" id="kpiShorts">-</div></div>
    </section>

    <section class="grid">
      <div class="card">
        <h2>1. Top Videos by Views (Top 15)</h2>
        <div id="chartTopVideos" class="chart"></div>
      </div>
      <div class="card">
        <h2>2. Total Views by Region</h2>
        <div id="chartViewsRegion" class="chart"></div>
      </div>
      <div class="card">
        <h2>3. Category Performance (Views &amp; Avg Trending Score)</h2>
        <div id="chartCategory" class="chart"></div>
      </div>
      <div class="card">
        <h2>5. Engagement Rate by Region (Standard vs Shorts)</h2>
        <div id="chartEngagement" class="chart"></div>
      </div>
      <div class="card full">
        <h2>6. Trending Velocity (Avg Views/Hour) by Region &amp; Date</h2>
        <div id="chartVelocity" class="chart"></div>
      </div>
      <div class="card full">
        <h2>4. Channel Leaderboard (Top 25 Creators)</h2>
        <div class="table-wrap">
          <table>
            <thead>
              <tr>
                <th>#</th>
                <th>Channel</th>
                <th class="num">Unique Videos</th>
                <th class="num">Regions</th>
                <th class="num">Cumulative Views</th>
                <th class="num">Avg Engagement %</th>
                <th class="num">Peak Trending Score</th>
              </tr>
            </thead>
            <tbody id="leaderboardBody"></tbody>
          </table>
        </div>
      </div>
    </section>
  </main>

  <footer>
    Generated by <code>dashboards/export_dashboard.py</code> &bull; Built from transformed Parquet data
  </footer>

  <script>
    const RAW_DATA = __EMBEDDED_DATA__;

    function makeLayout(overrides = {}) {
      const base = {
        paper_bgcolor: "rgba(0,0,0,0)",
        plot_bgcolor: "rgba(0,0,0,0)",
        font: { color: "#e2e8f0", size: 12 },
        margin: { t: 16, r: 24, b: 48, l: 64 },
        xaxis: { gridcolor: "#1e293b", zerolinecolor: "#334155", automargin: true },
        yaxis: { gridcolor: "#1e293b", zerolinecolor: "#334155", automargin: true }
      };
      return {
        ...base,
        ...overrides,
        margin: { ...base.margin, ...(overrides.margin || {}) },
        xaxis: { ...base.xaxis, ...(overrides.xaxis || {}) },
        yaxis: { ...base.yaxis, ...(overrides.yaxis || {}) }
      };
    }
    const plotCfg = { responsive: true, displayModeBar: false };

    const regionSel = document.getElementById("regionFilter");
    const dateSel = document.getElementById("dateFilter");
    const catSel = document.getElementById("categoryFilter");
    const fmtSel = document.getElementById("formatFilter");

    function populateFilters() {
      const regions = [...new Set(RAW_DATA.map(d => d.region).filter(Boolean))].sort();
      const dates = [...new Set(RAW_DATA.map(d => d.fetched_date).filter(Boolean))].sort().reverse();
      const cats = [...new Set(RAW_DATA.map(d => d.category_name).filter(Boolean))].sort();

      regions.forEach(r => regionSel.add(new Option(r, r)));
      dates.forEach(dt => dateSel.add(new Option(dt, dt)));
      cats.forEach(c => catSel.add(new Option(c, c)));

      document.getElementById("snapshot-badge").textContent =
        `${RAW_DATA.length.toLocaleString()} Rows | ${dates[0] || "Latest"}`;
    }

    function escapeHtml(str) {
      return String(str)
        .replace(/&/g, "&amp;")
        .replace(/</g, "&lt;")
        .replace(/>/g, "&gt;")
        .replace(/"/g, "&quot;")
        .replace(/'/g, "&#39;");
    }

    function fmtCompact(n) {
      if (n >= 1e9) return (n / 1e9).toFixed(2) + "B";
      if (n >= 1e6) return (n / 1e6).toFixed(2) + "M";
      if (n >= 1e3) return (n / 1e3).toFixed(1) + "K";
      return String(Math.round(n));
    }

    function getFiltered() {
      return RAW_DATA.filter(d => {
        if (regionSel.value !== "ALL" && d.region !== regionSel.value) return false;
        if (dateSel.value !== "ALL" && d.fetched_date !== dateSel.value) return false;
        if (catSel.value !== "ALL" && d.category_name !== catSel.value) return false;
        if (fmtSel.value === "SHORT" && !d.is_short) return false;
        if (fmtSel.value === "STANDARD" && d.is_short) return false;
        return true;
      });
    }

    function render() {
      const rows = getFiltered();
      const uniqueIds = new Set(rows.map(r => r.video_id));
      const totalViews = rows.reduce((s, r) => s + (r.view_count || 0), 0);
      const avgEng = rows.length
        ? (rows.reduce((s, r) => s + (r.engagement_rate || 0), 0) / rows.length) * 100
        : 0;
      const shortsPct = rows.length
        ? (rows.filter(r => r.is_short).length / rows.length) * 100
        : 0;

      document.getElementById("kpiVideos").textContent = rows.length.toLocaleString();
      document.getElementById("kpiUnique").textContent = uniqueIds.size.toLocaleString();
      document.getElementById("kpiViews").textContent = fmtCompact(totalViews);
      document.getElementById("kpiEngagement").textContent = avgEng.toFixed(2) + "%";
      document.getElementById("kpiShorts").textContent = shortsPct.toFixed(1) + "%";

      // 1. Top Videos by Views (dedup across regions by max views)
      const byVideo = new Map();
      rows.forEach(r => {
        const cur = byVideo.get(r.video_id);
        if (!cur || (r.view_count || 0) > (cur.view_count || 0)) byVideo.set(r.video_id, r);
      });
      const topVideos = [...byVideo.values()]
        .sort((a, b) => (b.view_count || 0) - (a.view_count || 0))
        .slice(0, 15)
        .reverse();

      Plotly.newPlot("chartTopVideos", [{
        type: "bar",
        orientation: "h",
        x: topVideos.map(v => v.view_count),
        y: topVideos.map(v => (v.title || "").slice(0, 38) + ((v.title || "").length > 38 ? "..." : "")),
        text: topVideos.map(v => `${v.region} | ${fmtCompact(v.view_count)}`),
        textposition: "auto",
        marker: { color: "#ef4444" },
        hovertemplate: "%{y}<br>Views: %{x:,}<extra></extra>"
      }], makeLayout({
        margin: { t: 10, r: 20, b: 40, l: 210 },
        xaxis: { type: "linear", rangemode: "tozero" },
        yaxis: { type: "category" }
      }), plotCfg);

      // 2. Views by Region
      const regMap = {};
      rows.forEach(r => { regMap[r.region] = (regMap[r.region] || 0) + (r.view_count || 0); });
      const regEntries = Object.entries(regMap).sort((a, b) => b[1] - a[1]);
      Plotly.newPlot("chartViewsRegion", [{
        type: "bar",
        x: regEntries.map(e => e[0]),
        y: regEntries.map(e => e[1]),
        marker: { color: "#38bdf8" },
        hovertemplate: "Region %{x}<br>Views: %{y:,}<extra></extra>"
      }], makeLayout({
        xaxis: { type: "category", title: "Region" },
        yaxis: { type: "linear", rangemode: "tozero", title: "Total Views" }
      }), plotCfg);

      // 3. Category Performance (Bar: total views, Line: avg trending score)
      const catStats = {};
      rows.forEach(r => {
        const c = r.category_name || "Unknown";
        if (!catStats[c]) catStats[c] = { views: 0, scoreSum: 0, count: 0 };
        catStats[c].views += (r.view_count || 0);
        catStats[c].scoreSum += (r.trending_score || 0);
        catStats[c].count += 1;
      });
      const catEntries = Object.entries(catStats).sort((a, b) => b[1].views - a[1].views);
      Plotly.newPlot("chartCategory", [
        {
          type: "bar",
          name: "Total Views",
          x: catEntries.map(e => e[0]),
          y: catEntries.map(e => e[1].views),
          marker: { color: "#6366f1" }
        },
        {
          type: "scatter",
          mode: "lines+markers",
          name: "Avg Trending Score",
          yaxis: "y2",
          x: catEntries.map(e => e[0]),
          y: catEntries.map(e => e[1].scoreSum / e[1].count),
          line: { color: "#f59e0b", width: 2.5 },
          marker: { size: 7 }
        }
      ], makeLayout({
        margin: { t: 24, r: 64, b: 95, l: 64 },
        xaxis: { type: "category", tickangle: -30 },
        yaxis: { type: "linear", rangemode: "tozero", title: "Total Views" },
        yaxis2: { type: "linear", overlaying: "y", side: "right", showgrid: false, title: "Avg Score", automargin: true },
        legend: { orientation: "h", y: 1.12 }
      }), plotCfg);

      // 5. Engagement Rate by Region (Standard vs Shorts)
      const engStats = {};
      rows.forEach(r => {
        if (!engStats[r.region]) engStats[r.region] = { stdSum: 0, stdN: 0, shSum: 0, shN: 0 };
        const pct = (r.engagement_rate || 0) * 100;
        if (r.is_short) { engStats[r.region].shSum += pct; engStats[r.region].shN += 1; }
        else { engStats[r.region].stdSum += pct; engStats[r.region].stdN += 1; }
      });
      const engRegions = Object.keys(engStats).sort();
      Plotly.newPlot("chartEngagement", [
        {
          type: "bar",
          orientation: "h",
          name: "Standard Videos",
          y: engRegions,
          x: engRegions.map(r => engStats[r].stdN ? engStats[r].stdSum / engStats[r].stdN : 0),
          marker: { color: "#22c55e" }
        },
        {
          type: "bar",
          orientation: "h",
          name: "YouTube Shorts (<60s)",
          y: engRegions,
          x: engRegions.map(r => engStats[r].shN ? engStats[r].shSum / engStats[r].shN : 0),
          marker: { color: "#f43f5e" }
        }
      ], makeLayout({
        barmode: "group",
        legend: { orientation: "h", y: 1.12 },
        xaxis: { type: "linear", rangemode: "tozero", title: "Avg Engagement Rate (%)" },
        yaxis: { type: "category" }
      }), plotCfg);

      // 6. Trending Velocity Over Time (Avg Views/Hour by Region)
      const velByRegDate = {};
      rows.forEach(r => {
        const key = `${r.region}|${r.fetched_date}`;
        if (!velByRegDate[key]) velByRegDate[key] = { region: r.region, date: r.fetched_date, sum: 0, n: 0 };
        velByRegDate[key].sum += (r.views_per_hour || 0);
        velByRegDate[key].n += 1;
      });
      const velTracesMap = {};
      Object.values(velByRegDate).forEach(entry => {
        if (!velTracesMap[entry.region]) velTracesMap[entry.region] = [];
        velTracesMap[entry.region].push({ date: entry.date, avg: entry.sum / entry.n });
      });
      const velTraces = Object.entries(velTracesMap).sort().map(([reg, pts]) => {
        pts.sort((a, b) => a.date.localeCompare(b.date));
        return {
          type: "scatter",
          mode: "lines+markers",
          name: reg,
          x: pts.map(p => p.date),
          y: pts.map(p => Math.round(p.avg)),
          marker: { size: 9 }
        };
      });
      Plotly.newPlot("chartVelocity", velTraces, makeLayout({
        xaxis: { type: "category", title: "Fetched Date" },
        yaxis: { type: "linear", rangemode: "tozero", title: "Avg Views / Hour" },
        legend: { orientation: "h", y: 1.15 }
      }), plotCfg);

      // 4. Channel Leaderboard Table
      const chStats = {};
      rows.forEach(r => {
        const cid = r.channel_id || r.channel_title || "unknown";
        if (!chStats[cid]) {
          chStats[cid] = {
            title: r.channel_title || cid,
            videos: new Set(),
            regions: new Set(),
            views: 0,
            engSum: 0,
            n: 0,
            peakScore: 0
          };
        }
        chStats[cid].videos.add(r.video_id);
        chStats[cid].regions.add(r.region);
        chStats[cid].views += (r.view_count || 0);
        chStats[cid].engSum += (r.engagement_rate || 0) * 100;
        chStats[cid].n += 1;
        chStats[cid].peakScore = Math.max(chStats[cid].peakScore, r.trending_score || 0);
      });
      const topChannels = Object.values(chStats)
        .sort((a, b) => b.views - a.views)
        .slice(0, 25);

      const tbody = document.getElementById("leaderboardBody");
      tbody.innerHTML = topChannels.map((c, idx) => `
        <tr>
          <td>${idx + 1}</td>
          <td>${escapeHtml(c.title)}</td>
          <td class="num">${c.videos.size}</td>
          <td class="num">${c.regions.size}</td>
          <td class="num">${c.views.toLocaleString()}</td>
          <td class="num">${(c.engSum / c.n).toFixed(2)}%</td>
          <td class="num">${Math.round(c.peakScore).toLocaleString()}</td>
        </tr>
      `).join("");
    }

    [regionSel, dateSel, catSel, fmtSel].forEach(el => el.addEventListener("change", render));
    document.getElementById("resetBtn").addEventListener("click", () => {
      regionSel.value = "ALL";
      dateSel.value = "ALL";
      catSel.value = "ALL";
      fmtSel.value = "ALL";
      render();
    });

    populateFilters();
    render();
  </script>
</body>
</html>
"""


def main() -> int:
    parser = argparse.ArgumentParser(description="Export dashboard JSON snapshot and GitHub Pages HTML.")
    parser.add_argument("--processed-dir", type=Path, default=PROJECT_ROOT / "tmp_processed")
    parser.add_argument("--raw-dir", type=Path, default=PROJECT_ROOT / "tmp_raw")
    parser.add_argument(
        "--snapshot-out",
        type=Path,
        default=PROJECT_ROOT / "dashboards" / "data" / "trending_snapshot.json",
    )
    parser.add_argument(
        "--html-out",
        type=Path,
        default=PROJECT_ROOT / "docs" / "index.html",
    )
    args = parser.parse_args()

    df = load_transformed_dataframe(args.processed_dir, args.raw_dir)
    records = build_snapshot_records(df)

    args.snapshot_out.parent.mkdir(parents=True, exist_ok=True)
    serialized = json.dumps(records, ensure_ascii=False)
    args.snapshot_out.write_text(serialized, encoding="utf-8")

    args.html_out.parent.mkdir(parents=True, exist_ok=True)
    safe_embedded_json = serialized.replace("</", "<\\/")
    html_content = HTML_TEMPLATE.replace("__EMBEDDED_DATA__", safe_embedded_json)
    args.html_out.write_text(html_content, encoding="utf-8")

    print(f"Wrote {len(records)} records to {args.snapshot_out} and {args.html_out}")
    return 0


if __name__ == "__main__":
    sys.exit(main())
