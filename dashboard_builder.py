"""
dashboard_builder.py  (GCP Edition — v4)
------------------------------------------
Generates a single, self-contained HTML dashboard for RJLD data. Runs as the
final step of both the weekly collector flow and the Aim 2 Vertex AI
pipeline (Dockerfile.dashboard, a Cloud Run Job) — never run by hand from a
notebook cell.

New in v4 (on top of the unchanged v3 O*NET/salary/source dashboard):
  • Thematic label filter — multi-select over rjld_labels.THEMATIC_LABELS,
    driven by job_postings_labeled (Aim 2 classifier output).
  • Co-occurrence network panel — nodes sized by label frequency, edges
    weighted by PMI, rendered from the GCS-exported network JSON
    (rjld_cooccurrence.py's build_network_json output) so hybrid role types
    (e.g. spiritual_care + digital_facilitation) are visible at a glance.
  • load_dashboard_data() — new convenience loader that joins
    job_postings_enriched to the latest job_postings_labeled scores and
    pulls the network JSON from GCS, so callers don't have to hand-assemble
    three data sources before calling build_dashboard_html().

Chart.js is loaded via <script src="CDN"> (unchanged from v3) — no
inline-embed dependency, so there is no risk of a stub/incomplete embedded
copy silently breaking every chart.

GCS/BQ environment variables expected:
    GCS_BUCKET, GCP_PROJECT, BQ_DATASET
"""

import json
import re
import os
from datetime import datetime

from rjld_labels import THEMATIC_LABELS

_CHARTJS_CDN = "https://cdn.jsdelivr.net/npm/chart.js@4.4.4/dist/chart.umd.min.js"


def _safe_json(records: list[dict]) -> str:
    """Serialise record dicts to JSON, handling numpy scalars / NaN / Inf from BQ DataFrames."""
    import math

    def clean(v):
        if hasattr(v, "item"):
            v = v.item()
        if v is None:
            return None
        if isinstance(v, float) and (math.isnan(v) or math.isinf(v)):
            return None
        return v

    cleaned = [{k: clean(v) for k, v in r.items()} for r in records]
    return json.dumps(cleaned, default=str)


def _extract_state(location: str) -> str:
    if not isinstance(location, str):
        return "Unknown"
    m = re.search(r",\s*([A-Z]{2})(?:[;,]|$)", location)
    if m:
        return m.group(1)
    m = re.search(r"\b([A-Z]{2})\s+\d{5}\b", location)
    if m:
        return m.group(1)
    return "Unknown"


# ---------------------------------------------------------------------------
# NEW — data loading that stitches together enrichment + Aim 2 labels + network
# ---------------------------------------------------------------------------

def load_dashboard_data(project_id: str | None = None, dataset: str | None = None,
                         bucket: str | None = None):
    """
    Returns (df, network_json). df is job_postings_enriched left-joined to
    the most recent job_postings_labeled score per dedup_key (label columns
    will be null for rows that predate Aim 2 scoring — the dashboard treats
    that as "unscored", not "false"). network_json is None if the
    co-occurrence export hasn't been produced yet.
    """
    from google.cloud import bigquery, storage
    import pandas as pd

    project_id = project_id or os.environ["GCP_PROJECT"]
    dataset    = dataset    or os.environ.get("BQ_DATASET", "rjld")
    bucket     = bucket     or os.environ.get("GCS_BUCKET")

    client = bigquery.Client(project=project_id)
    label_cols = ", ".join(f"l.{lbl}" for lbl in THEMATIC_LABELS)
    query = f"""
        SELECT e.*, {label_cols}, l.model_version
        FROM `{project_id}.{dataset}.job_postings_enriched` e
        LEFT JOIN (
            SELECT * FROM `{project_id}.{dataset}.job_postings_labeled`
            QUALIFY ROW_NUMBER() OVER (PARTITION BY dedup_key ORDER BY scored_timestamp DESC) = 1
        ) l USING (dedup_key)
    """
    try:
        df = client.query(query).to_dataframe()
    except Exception:
        # job_postings_labeled doesn't exist yet (Aim 2 hasn't run) — fall back
        df = client.query(f"SELECT * FROM `{project_id}.{dataset}.job_postings_enriched`").to_dataframe()
        for lbl in THEMATIC_LABELS:
            df[lbl] = pd.NA

    network_json = None
    if bucket:
        try:
            blob = storage.Client(project=project_id).bucket(bucket).blob("rjld/network/label_network.json")
            network_json = json.loads(blob.download_as_text())
        except Exception:
            network_json = None

    return df, network_json


# ---------------------------------------------------------------------------
# build_dashboard_html
# ---------------------------------------------------------------------------

def build_dashboard_html(df, title="Religious Jobs Longitudinal Dataset (RJLD)", network_json=None):
    """
    Accepts an enriched (optionally Aim-2-labeled) RJLD DataFrame and returns
    a fully self-contained HTML string. `network_json` (from
    rjld_cooccurrence.py, loaded via load_dashboard_data()) drives the
    co-occurrence network panel; the panel is omitted if network_json is None.
    """
    import pandas as pd

    df = df.copy()

    if "dedup_key" in df.columns:
        df["dedup_key"] = df["dedup_key"].astype(str)
        df = df.drop_duplicates(subset=["dedup_key"], keep="last")
    else:
        df = df.drop_duplicates()

    for sal_col in ("salary_min", "salary_max"):
        if sal_col in df.columns:
            df[sal_col] = pd.to_numeric(df[sal_col], errors="coerce")

    has_labels = any(lbl in df.columns for lbl in THEMATIC_LABELS)

    keep_cols = [c for c in [
        "title", "organization", "location", "state", "source", "platform",
        "open_date", "retrieval_timestamp", "relevance_score",
        "salary_min", "salary_max", "query_keyword", "url", "competency_tier",
    ] if c in df.columns]

    if "state" not in df.columns and "location" in df.columns:
        df["state"] = df["location"].apply(_extract_state)
        keep_cols.append("state")

    if "description_snippet" in df.columns:
        cleaned_desc = (
            df["description_snippet"].astype(str)
            .str.replace(r"<[^>]+>", " ", regex=True)
            .str.replace(r"&[a-zA-Z]+;|&#\d+;", " ", regex=True)
        )
        df["_desc_short"] = cleaned_desc.str.slice(0, 300)
        keep_cols.append("_desc_short")

    label_cols_present = [lbl for lbl in THEMATIC_LABELS if lbl in df.columns]
    for lbl in label_cols_present:
        df[lbl] = df[lbl].astype("boolean")
        keep_cols.append(lbl)

    records = df[keep_cols].to_dict(orient="records")
    for r in records:
        if "_desc_short" in r:
            r["description_snippet"] = r.pop("_desc_short")
        for lbl in label_cols_present:
            r[lbl] = bool(r[lbl]) if r.get(lbl) is not None else None
    data_json = _safe_json(records)
    network_data_json = json.dumps(network_json) if network_json else "null"
    labels_json = json.dumps(THEMATIC_LABELS)

    total_records = len(df)
    n_sources = df["source"].nunique() if "source" in df.columns else 0
    avg_relevance = round(df["relevance_score"].mean(), 2) if "relevance_score" in df.columns and total_records else 0
    n_labeled = int(df[label_cols_present].notna().any(axis=1).sum()) if label_cols_present else 0

    date_col = "open_date" if "open_date" in df.columns else ("retrieval_timestamp" if "retrieval_timestamp" in df.columns else None)
    date_range = "N/A"
    if date_col:
        try:
            parsed = df[date_col].dropna().astype(str)
            date_range = f"{parsed.min()[:10]} to {parsed.max()[:10]}"
        except Exception:
            date_range = "N/A"

    generated_at = datetime.now().strftime("%Y-%m-%d %H:%M UTC")

    html = f"""<!DOCTYPE html>
<html lang="en">
<head>
<meta charset="UTF-8">
<meta name="viewport" content="width=device-width, initial-scale=1.0">
<title>{title}</title>
<script src="{_CHARTJS_CDN}"></script>
<style>
  :root {{
    --ink:#eae6da; --ink-dim:#a8a396; --bg:#12182b;
    --bg-panel:#1a2140; --bg-panel-2:#202850;
    --gold:#c9a227; --gold-dim:#8a721f; --rule:#303a63;
    --font-display:Georgia,'Times New Roman',serif;
    --font-body:-apple-system,BlinkMacSystemFont,'Segoe UI',Roboto,Helvetica,Arial,sans-serif;
    --font-mono:ui-monospace,'SF Mono',Consolas,'Courier New',monospace;
  }}
  *{{box-sizing:border-box;}}
  body{{margin:0;background:var(--bg);color:var(--ink);font-family:var(--font-body);line-height:1.5;}}
  header{{padding:48px 40px 32px;border-bottom:1px solid var(--rule);
    background:radial-gradient(ellipse at top left,rgba(201,162,39,.08),transparent 60%);}}
  .eyebrow{{font-family:var(--font-mono);font-size:12px;letter-spacing:.12em;
    text-transform:uppercase;color:var(--gold);margin:0 0 10px;}}
  h1{{font-family:var(--font-display);font-weight:700;font-size:32px;margin:0 0 8px;color:var(--ink);}}
  h2{{font-family:var(--font-display);font-size:18px;margin:0 0 12px;color:var(--ink);}}
  .subtitle{{color:var(--ink-dim);font-size:14px;margin:0;}}
  .stat-row{{display:grid;grid-template-columns:repeat(auto-fit,minmax(160px,1fr));
    gap:1px;background:var(--rule);border-top:1px solid var(--rule);border-bottom:1px solid var(--rule);}}
  .stat{{background:var(--bg);padding:22px 24px;}}
  .stat-value{{font-family:var(--font-mono);font-size:26px;color:var(--gold);font-weight:500;}}
  .stat-label{{font-size:11px;text-transform:uppercase;letter-spacing:.08em;color:var(--ink-dim);margin-top:4px;}}
  main{{padding:32px 40px 60px;max-width:1400px;margin:0 auto;}}
  .panel{{background:var(--bg-panel);border:1px solid var(--rule);border-radius:4px;padding:20px 24px;margin-bottom:24px;}}
  .controls{{display:flex;gap:16px;align-items:center;margin-bottom:16px;flex-wrap:wrap;
    background:var(--bg-panel);border:1px solid var(--rule);border-radius:4px;padding:16px 20px;}}
  .controls .field{{display:flex;flex-direction:column;gap:4px;}}
  .controls label{{font-size:11px;text-transform:uppercase;letter-spacing:.06em;color:var(--ink-dim);}}
  select,input[type="date"],input[type="text"]{{background:var(--bg-panel-2);color:var(--ink);
    border:1px solid var(--rule);border-radius:3px;padding:6px 10px;font-size:13px;font-family:var(--font-body);}}
  select[multiple]{{min-width:200px;min-height:70px;}}
  button{{background:var(--gold-dim);color:var(--ink);border:none;border-radius:3px;padding:8px 16px;
    font-size:13px;cursor:pointer;}}
  button:hover{{background:var(--gold);color:var(--bg);}}
  table{{width:100%;border-collapse:collapse;font-size:13px;}}
  th,td{{padding:8px 10px;border-bottom:1px solid var(--rule);text-align:left;}}
  th{{color:var(--gold);cursor:pointer;font-size:11px;text-transform:uppercase;letter-spacing:.05em;}}
  a{{color:var(--gold);}}
  .wc-dim{{opacity:.45;}}
  #wordCloud span{{display:inline-block;margin:3px 6px;color:var(--gold);}}
  .chart-grid{{display:grid;grid-template-columns:repeat(auto-fit,minmax(420px,1fr));gap:24px;}}
  canvas{{max-height:340px;}}
  svg text{{fill:var(--ink);font-family:var(--font-body);}}
</style>
</head>
<body>
<header>
  <p class="eyebrow">Penn State Great Valley &middot; D.Eng. Research</p>
  <h1>{title}</h1>
  <p class="subtitle">Generated {generated_at} &middot; postings span {date_range}</p>
</header>
<div class="stat-row">
  <div class="stat"><div class="stat-value">{total_records:,}</div><div class="stat-label">Total Postings</div></div>
  <div class="stat"><div class="stat-value">{n_sources}</div><div class="stat-label">Sources</div></div>
  <div class="stat"><div class="stat-value">{avg_relevance}</div><div class="stat-label">Avg Relevance</div></div>
  <div class="stat"><div class="stat-value">{n_labeled:,}</div><div class="stat-label">Aim 2 Labeled</div></div>
</div>
<main>
  <div class="controls">
    <div class="field"><label>Source</label><select id="filterSource"><option value="">All</option></select></div>
    <div class="field"><label>State</label><select id="filterState"><option value="">All</option></select></div>
    <div class="field"><label>Role Keyword</label><select id="filterRole"><option value="">All</option></select></div>
    <div class="field"><label>Thematic Label</label><select id="filterLabel" multiple>{"".join(f'<option value="{l}">{l.replace("_"," ").title()}</option>' for l in THEMATIC_LABELS)}</select></div>
    <div class="field"><label>From</label><input type="date" id="filterDateStart"></div>
    <div class="field"><label>To</label><input type="date" id="filterDateEnd"></div>
    <button id="btnReset">Reset</button>
    <button id="btnCSV">Download CSV</button>
    <button id="btnJSON">Download JSON</button>
  </div>

  <div class="chart-grid">
    <div class="panel"><h2>Postings by Source</h2><canvas id="chartSource"></canvas></div>
    <div class="panel"><h2>Salary Range</h2><canvas id="chartSalary"></canvas></div>
    <div class="panel"><h2>Competency Tier</h2><canvas id="chartTier"></canvas></div>
    <div class="panel"><h2>Thematic Label Frequency (Aim 2)</h2><canvas id="chartLabels"></canvas></div>
  </div>

  <div class="panel">
    <h2>Label Co-occurrence Network (Aim 2)</h2>
    <p class="subtitle" id="networkEmpty" style="display:none;">Not yet available &mdash; run rjld_cooccurrence.py after the Aim 2 classifier has scored postings.</p>
    <svg id="networkSvg" viewBox="0 0 700 420" style="width:100%;height:420px;"></svg>
  </div>

  <div class="panel">
    <h2>Word Cloud</h2>
    <div id="wordCloud"></div>
  </div>

  <div class="panel">
    <h2>Postings</h2>
    <input type="text" id="tableSearch" placeholder="Search title or organization…" style="margin-bottom:10px;width:300px;">
    <table>
      <thead><tr>
        <th data-key="title">Title</th><th data-key="organization">Organization</th>
        <th data-key="state">State</th><th data-key="source">Source</th>
        <th data-key="open_date">Opened</th><th data-key="relevance_score">Relevance</th>
      </tr></thead>
      <tbody id="tableBody"></tbody>
    </table>
    <div style="margin-top:10px;display:flex;gap:10px;align-items:center;">
      <button id="btnPrev">Prev</button><span id="pageInfo"></span><button id="btnNext">Next</button>
    </div>
  </div>
</main>

<script>
(function() {{
  var ALL_DATA = {data_json};
  var NETWORK_DATA = {network_data_json};
  var LABELS = {labels_json};
  var filtered = ALL_DATA.slice();
  var page = 0, PAGE_SIZE = 25, sortKey = "relevance_score", sortDir = -1;
  var charts = {{}};

  function populateFilters() {{
    function fillSelect(id, values) {{
      var el = document.getElementById(id);
      values.forEach(function(v) {{
        if (!v) return;
        var opt = document.createElement("option");
        opt.value = v; opt.textContent = v;
        el.appendChild(opt);
      }});
    }}
    fillSelect("filterSource", Array.from(new Set(ALL_DATA.map(function(r){{return r.source;}}))).sort());
    fillSelect("filterState", Array.from(new Set(ALL_DATA.map(function(r){{return r.state;}}))).sort());
    fillSelect("filterRole", Array.from(new Set(ALL_DATA.map(function(r){{return r.query_keyword;}}))).sort());
  }}

  function selectedLabels() {{
    return Array.from(document.getElementById("filterLabel").selectedOptions).map(function(o){{return o.value;}});
  }}

  function applyFilters() {{
    var src = document.getElementById("filterSource").value;
    var st  = document.getElementById("filterState").value;
    var role = document.getElementById("filterRole").value;
    var labels = selectedLabels();
    var dStart = document.getElementById("filterDateStart").value;
    var dEnd   = document.getElementById("filterDateEnd").value;

    filtered = ALL_DATA.filter(function(r) {{
      if (src && r.source !== src) return false;
      if (st && r.state !== st) return false;
      if (role && r.query_keyword !== role) return false;
      if (labels.length && !labels.every(function(l){{ return r[l] === true; }})) return false;
      var d = (r.open_date || r.retrieval_timestamp || "").slice(0,10);
      if (dStart && d && d < dStart) return false;
      if (dEnd && d && d > dEnd) return false;
      return true;
    }});
    page = 0;
    renderCharts(); renderWordCloud(); renderTable();
  }}

  function resetFilters() {{
    document.getElementById("filterSource").value = "";
    document.getElementById("filterState").value = "";
    document.getElementById("filterRole").value = "";
    document.getElementById("filterLabel").selectedIndex = -1;
    document.getElementById("filterDateStart").value = "";
    document.getElementById("filterDateEnd").value = "";
    applyFilters();
  }}

  function countBy(key) {{
    var counts = {{}};
    filtered.forEach(function(r) {{
      var v = r[key] || "Unknown";
      counts[v] = (counts[v] || 0) + 1;
    }});
    return counts;
  }}

  function destroyChart(id) {{ if (charts[id]) {{ charts[id].destroy(); }} }}

  function renderCharts() {{
    var srcCounts = countBy("source");
    destroyChart("source");
    charts.source = new Chart(document.getElementById("chartSource"), {{
      type: "bar",
      data: {{ labels: Object.keys(srcCounts), datasets: [{{ label: "Postings", data: Object.values(srcCounts), backgroundColor: "#c9a227" }}] }},
      options: {{ plugins: {{ legend: {{ display: false }} }} }}
    }});

    var sMin = filtered.map(function(r){{return parseFloat(r.salary_min);}}).filter(function(v){{return !isNaN(v);}});
    var buckets = {{"<30k":0,"30-50k":0,"50-70k":0,"70-100k":0,"100k+":0}};
    sMin.forEach(function(v) {{
      if (v < 30000) buckets["<30k"]++;
      else if (v < 50000) buckets["30-50k"]++;
      else if (v < 70000) buckets["50-70k"]++;
      else if (v < 100000) buckets["70-100k"]++;
      else buckets["100k+"]++;
    }});
    destroyChart("salary");
    charts.salary = new Chart(document.getElementById("chartSalary"), {{
      type: "bar",
      data: {{ labels: Object.keys(buckets), datasets: [{{ label: "Postings", data: Object.values(buckets), backgroundColor: "#8a721f" }}] }},
      options: {{ plugins: {{ legend: {{ display: false }} }} }}
    }});

    var tierCounts = countBy("competency_tier");
    destroyChart("tier");
    charts.tier = new Chart(document.getElementById("chartTier"), {{
      type: "doughnut",
      data: {{ labels: Object.keys(tierCounts), datasets: [{{ data: Object.values(tierCounts),
        backgroundColor: ["#c9a227","#8a721f","#eae6da"] }}] }},
    }});

    var labelCounts = LABELS.map(function(l) {{
      return filtered.filter(function(r){{ return r[l] === true; }}).length;
    }});
    destroyChart("labels");
    charts.labels = new Chart(document.getElementById("chartLabels"), {{
      type: "bar",
      data: {{ labels: LABELS.map(function(l){{return l.replace(/_/g," ");}}),
        datasets: [{{ label: "Postings", data: labelCounts, backgroundColor: "#c9a227" }}] }},
      options: {{ indexAxis: "y", plugins: {{ legend: {{ display: false }} }} }}
    }});
  }}

  // ── Co-occurrence network (plain SVG, no extra library) ─────────────────
  function renderNetwork() {{
    var svg = document.getElementById("networkSvg");
    if (!NETWORK_DATA || !NETWORK_DATA.nodes || !NETWORK_DATA.nodes.length) {{
      document.getElementById("networkEmpty").style.display = "block";
      return;
    }}
    var W = 700, H = 420, cx = W/2, cy = H/2, R = 150;
    var nodes = NETWORK_DATA.nodes, edges = NETWORK_DATA.edges || [];
    var maxFreq = Math.max.apply(null, nodes.map(function(n){{return n.frequency||1;}})) || 1;
    var pos = {{}};
    nodes.forEach(function(n, i) {{
      var angle = (2 * Math.PI * i) / nodes.length - Math.PI/2;
      pos[n.id] = {{ x: cx + R * Math.cos(angle), y: cy + R * Math.sin(angle) }};
    }});
    var maxW = Math.max.apply(null, edges.map(function(e){{return e.weight||0;}})) || 1;
    var svgParts = [];
    edges.forEach(function(e) {{
      var a = pos[e.source], b = pos[e.target];
      if (!a || !b) return;
      var w = Math.max(1, 6 * (e.weight / maxW));
      svgParts.push('<line x1="'+a.x+'" y1="'+a.y+'" x2="'+b.x+'" y2="'+b.y+
        '" stroke="#c9a227" stroke-opacity="0.55" stroke-width="'+w+'"></line>');
    }});
    nodes.forEach(function(n) {{
      var p = pos[n.id];
      var r = 16 + 26 * ((n.frequency||0) / maxFreq);
      svgParts.push('<circle cx="'+p.x+'" cy="'+p.y+'" r="'+r+'" fill="#202850" stroke="#c9a227" stroke-width="2"></circle>');
      svgParts.push('<text x="'+p.x+'" y="'+(p.y + r + 16)+'" font-size="12" text-anchor="middle">'+n.id.replace(/_/g," ")+'</text>');
      svgParts.push('<text x="'+p.x+'" y="'+(p.y + 4)+'" font-size="11" text-anchor="middle" fill="#c9a227">'+n.frequency+'</text>');
    }});
    svg.innerHTML = svgParts.join("");
  }}

  // ── Word cloud ─────────────────────────────────────────────────────────
  var STOP = new Set([
    "the","and","or","of","to","in","a","an","for","with","on","at","from",
    "is","are","be","as","by","this","that","we","will","our","your","have",
    "not","all","can","you","it","its","their","other","new","more","about",
    "must","has","each","been","up","they","any","also","church","position"
  ]);

  function renderWordCloud() {{
    var wc = document.getElementById("wordCloud");
    wc.innerHTML = "";
    var wm = {{}};
    filtered.forEach(function(r) {{
      var text = (r.title || "") + " " + (r.description_snippet || "");
      text.toLowerCase().replace(/[^a-z\\s]/g,"").split(/\\s+/).forEach(function(w) {{
        if (w.length > 3 && !STOP.has(w)) wm[w] = (wm[w] || 0) + 1;
      }});
    }});
    var top = Object.entries(wm).sort(function(a,b){{return b[1]-a[1];}}).slice(0,60);
    if (!top.length) {{
      wc.innerHTML = "<span style=\\"color:var(--ink-dim);font-size:13px\\">No data</span>";
      return;
    }}
    var maxF = top[0][1], minF = top[top.length-1][1];
    top.forEach(function(entry) {{
      var word = entry[0], f = entry[1];
      var span = document.createElement("span");
      var t = maxF === minF ? 0.5 : (f - minF) / (maxF - minF);
      span.style.fontSize = (13 + t * 26) + "px";
      span.className = t < 0.3 ? "wc-dim" : "";
      span.title = f + " occurrences";
      span.textContent = word;
      wc.appendChild(span);
    }});
  }}

  // ── Table ──────────────────────────────────────────────────────────────
  document.querySelectorAll("thead th[data-key]").forEach(function(th) {{
    th.addEventListener("click", function() {{
      var key = th.getAttribute("data-key");
      if (sortKey === key) {{ sortDir *= -1; }} else {{ sortKey = key; sortDir = -1; }}
      document.querySelectorAll("thead th").forEach(function(h) {{ h.classList.remove("sorted-asc","sorted-desc"); }});
      renderTable();
    }});
  }});

  function renderTable() {{
    var q = (document.getElementById("tableSearch").value || "").toLowerCase();
    var rows = filtered.filter(function(r) {{
      return !q || (r.title||"").toLowerCase().includes(q) || (r.organization||"").toLowerCase().includes(q);
    }});
    rows.sort(function(a,b) {{
      var av = a[sortKey] || "", bv = b[sortKey] || "";
      return av < bv ? sortDir : av > bv ? -sortDir : 0;
    }});
    var total = rows.length, start = page * PAGE_SIZE, slice = rows.slice(start, start + PAGE_SIZE);
    document.getElementById("tableBody").innerHTML = slice.map(function(r) {{
      var link = r.url ? "<a href=\\""+r.url+"\\" target=\\"_blank\\" rel=\\"noopener\\">"+(r.title||"")+"</a>" : (r.title||"");
      return "<tr><td>"+link+"</td><td>"+(r.organization||"")+"</td><td>"+(r.state||"")+"</td>"+
        "<td>"+(r.source||"")+"</td><td>"+(r.open_date||"").slice(0,10)+"</td>"+
        "<td>"+(parseFloat(r.relevance_score)||0).toFixed(2)+"</td></tr>";
    }}).join("");
    document.getElementById("pageInfo").textContent = "Page "+(page+1)+" of "+Math.max(1, Math.ceil(total/PAGE_SIZE))+" ("+total.toLocaleString()+" rows)";
    document.getElementById("btnPrev").disabled = page === 0;
    document.getElementById("btnNext").disabled = start + PAGE_SIZE >= total;
  }}

  // ── Downloads ────────────────────────────────────────────────────────────
  function triggerDownload(content, filename, mime) {{
    var blob = new Blob([content], {{type: mime}});
    var url = URL.createObjectURL(blob);
    var a = document.createElement("a");
    a.href = url; a.download = filename;
    document.body.appendChild(a); a.click(); document.body.removeChild(a);
    URL.revokeObjectURL(url);
  }}
  function dateSlug() {{ return new Date().toISOString().slice(0,10); }}
  function downloadCSV() {{
    if (!filtered.length) {{ alert("No records match the current filters."); return; }}
    var preferred = ["title","organization","location","state","source","platform","open_date",
      "salary_min","salary_max","relevance_score","competency_tier"].concat(LABELS).concat(["url","description_snippet"]);
    var allKeys = Object.keys(filtered[0]);
    var cols = preferred.filter(function(c){{return allKeys.includes(c);}})
      .concat(allKeys.filter(function(c){{return !preferred.includes(c);}}));
    function esc(v) {{ return '"' + String(v == null ? "" : v).replace(/"/g,'""') + '"'; }}
    var rows = [cols.map(esc).join(",")].concat(filtered.map(function(r){{return cols.map(function(k){{return esc(r[k]);}}).join(",");}}));
    triggerDownload(rows.join("\\n"), "rjld_export_"+dateSlug()+".csv", "text/csv;charset=utf-8;");
  }}
  function downloadJSON() {{
    if (!filtered.length) {{ alert("No records match the current filters."); return; }}
    triggerDownload(JSON.stringify(filtered, null, 2), "rjld_export_"+dateSlug()+".json", "application/json");
  }}

  document.getElementById("filterSource").addEventListener("change", applyFilters);
  document.getElementById("filterState").addEventListener("change", applyFilters);
  document.getElementById("filterRole").addEventListener("change", applyFilters);
  document.getElementById("filterLabel").addEventListener("change", applyFilters);
  document.getElementById("filterDateStart").addEventListener("change", applyFilters);
  document.getElementById("filterDateEnd").addEventListener("change", applyFilters);
  document.getElementById("btnReset").addEventListener("click", resetFilters);
  document.getElementById("btnCSV").addEventListener("click", downloadCSV);
  document.getElementById("btnJSON").addEventListener("click", downloadJSON);
  document.getElementById("tableSearch").addEventListener("input", renderTable);
  document.getElementById("btnPrev").addEventListener("click", function(){{ page = Math.max(0, page-1); renderTable(); }});
  document.getElementById("btnNext").addEventListener("click", function(){{ page++; renderTable(); }});

  populateFilters();
  applyFilters();
  renderNetwork();
}})();
</script>
</body>
</html>"""
    return html


def build_and_upload_dashboard(
    df,
    title:      str        = "Religious Jobs Longitudinal Dataset (RJLD)",
    bucket:     str | None = None,
    blob_name:  str | None = None,
    project_id: str | None = None,
    network_json=None,
) -> str | None:
    """Build the dashboard HTML and upload it to GCS. Returns the gs:// URI, or None on failure."""
    try:
        from google.cloud import storage as gcs

        project_id = project_id or os.environ.get("GCP_PROJECT")
        bucket     = bucket     or os.environ["GCS_BUCKET"]
        date_slug  = datetime.now().strftime("%Y%m%d_%H%M")
        blob_name  = blob_name  or f"rjld/dashboards/rjld_dashboard_{date_slug}.html"

        if network_json is None:
            try:
                blob = gcs.Client(project=project_id).bucket(bucket).blob("rjld/network/label_network.json")
                network_json = json.loads(blob.download_as_text())
            except Exception:
                network_json = None

        html   = build_dashboard_html(df, title=title, network_json=network_json)
        client = gcs.Client(project=project_id)
        blob   = client.bucket(bucket).blob(blob_name)
        blob.upload_from_string(html.encode("utf-8"), content_type="text/html; charset=utf-8")

        uri = f"gs://{bucket}/{blob_name}"
        print(f"Dashboard uploaded → {uri}")
        return uri
    except Exception as exc:
        import traceback
        traceback.print_exc()
        print(f"GCS upload failed ({exc}). HTML was built but not uploaded.")
        return None
