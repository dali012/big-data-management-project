import base64
import csv
import json
import os
import random
import time
import uuid
from datetime import datetime, timezone
from pathlib import Path

import docker
import requests
from flask import Flask, jsonify, render_template_string, request, send_from_directory

app = Flask(__name__)

HDFS_WEB_URL = os.getenv("HDFS_WEB_URL", "http://namenode:9870")
DEFAULT_LOG_TAIL = int(os.getenv("DEFAULT_LOG_TAIL", "120"))
SYNTHETIC_WEB_URL = os.getenv("SYNTHETIC_WEB_URL", "http://synthetic-web:5000")
SNAPSHOT_DIR = Path(os.getenv("SNAPSHOT_DIR", "/app/snapshots"))
SNAPSHOT_DIR.mkdir(parents=True, exist_ok=True)

CURATED_SQL = "parquet.`hdfs://namenode:9000/data/curated/events`"
CF_SQL = "parquet.`hdfs://namenode:9000/data/recommendations/cf`"
GRAPH_SQL = "parquet.`hdfs://namenode:9000/data/recommendations/graph`"
RAW_TEXT_SQL = "text.`hdfs://namenode:9000/data/raw/events/*/*/*/*/*.log`"

EVENT_SCHEMA_SQL = (
    "event_id STRING, timestamp STRING, user_id STRING, session_id STRING, "
    "event_type STRING, product_id STRING, category STRING, device_type STRING, "
    "price DOUBLE, referrer STRING"
)

SERVICE_CONTAINERS = [
    item.strip()
    for item in os.getenv(
        "SERVICE_CONTAINERS",
        "zookeeper,kafka,namenode,datanode,spark-master,spark-worker,flume,synthetic-web,dashboard",
    ).split(",")
    if item.strip()
]

SERVICE_LINKS = {
    "dashboard": "http://localhost:5050",
    "synthetic-web": "http://localhost:5000",
    "namenode": "http://localhost:9870",
    "spark-master": "http://localhost:8080",
    "spark-worker": "http://localhost:8081",
    "kafka": "http://localhost:9092",
    "zookeeper": "http://localhost:2181",
}

HDFS_TARGETS = {
    "raw_events": "/data/raw/events",
    "curated_events": "/data/curated/events",
    "realtime_counts": "/data/analytics/realtime_event_counts",
    "cf_recommendations": "/data/recommendations/cf",
    "graph_recommendations": "/data/recommendations/graph",
}

SCENARIOS = {
    "flash_sale_spike": {
        "description": "High-intensity shopping behavior around a few products.",
        "default_events": 120,
    },
    "click_storm": {
        "description": "Large volume of click events on one product (bot-like traffic).",
        "default_events": 150,
    },
    "cold_start_user": {
        "description": "Creates a new user with sparse behavior for fallback recommendation demo.",
        "default_events": 20,
    },
    "add_to_cart_burst": {
        "description": "Strong intent burst (product_view + add_to_cart + purchase).",
        "default_events": 100,
    },
}

DASHBOARD_HTML = """
<!doctype html>
<html lang="en">
<head>
  <meta charset="utf-8" />
  <meta name="viewport" content="width=device-width,initial-scale=1" />
  <title>Pipeline Intelligence Dashboard</title>
  <style>
    :root {
      --bg: #f5f7fb;
      --card: #ffffff;
      --ink: #1f2937;
      --muted: #6b7280;
      --line: #e5e7eb;
      --accent: #0f766e;
      --ok: #0f766e;
      --warn: #b45309;
      --err: #b91c1c;
    }
    * { box-sizing: border-box; }
    body {
      margin: 0;
      font-family: "Segoe UI", Tahoma, Geneva, Verdana, sans-serif;
      color: var(--ink);
      background: radial-gradient(circle at top right, #e0f2fe, var(--bg));
    }
    .wrap { max-width: 1300px; margin: 0 auto; padding: 20px; }
    h1 { margin: 0 0 6px; font-size: 30px; }
    .sub { margin: 0 0 18px; color: var(--muted); font-size: 14px; }
    .grid { display: grid; gap: 14px; grid-template-columns: repeat(auto-fit, minmax(280px, 1fr)); margin-bottom: 16px; }
    .card {
      background: var(--card);
      border: 1px solid var(--line);
      border-radius: 12px;
      padding: 14px;
      box-shadow: 0 8px 24px rgba(15, 23, 42, 0.05);
    }
    .title { margin: 0 0 10px; font-size: 15px; font-weight: 700; color: var(--accent); }
    .tiny { font-size: 12px; color: var(--muted); }
    .list { margin: 0; padding-left: 18px; }
    .list li { margin: 4px 0; }
    .row { display: flex; align-items: center; flex-wrap: wrap; gap: 8px; margin-bottom: 8px; }
    input, select, button {
      border: 1px solid var(--line);
      background: #fff;
      border-radius: 8px;
      padding: 7px 10px;
      font-size: 14px;
    }
    button {
      background: #0f766e;
      border-color: #0f766e;
      color: #fff;
      cursor: pointer;
    }
    pre {
      margin: 0;
      background: #0f172a;
      color: #d1d5db;
      border-radius: 10px;
      padding: 10px;
      max-height: 330px;
      overflow: auto;
      font-size: 12px;
      line-height: 1.35;
      white-space: pre-wrap;
      word-break: break-word;
    }
    a { color: #0369a1; text-decoration: none; font-weight: 600; }
    a:hover { text-decoration: underline; }
    .ok { color: var(--ok); font-weight: 600; }
    .warn { color: var(--warn); font-weight: 600; }
    .err { color: var(--err); font-weight: 600; }
  </style>
</head>
<body>
  <div class="wrap">
    <h1>Pipeline Intelligence Dashboard</h1>
    <p class="sub">All-in-one demo surface: services, logs, recommendations, explainability, quality, latency, snapshots, and scenario injection.</p>

    <div class="grid">
      <section class="card">
        <h2 class="title">Quick Links</h2>
        <ul id="links" class="list"></ul>
      </section>

      <section class="card">
        <h2 class="title">Pipeline Results (HDFS)</h2>
        <pre id="resultsBox">Loading...</pre>
      </section>

      <section class="card">
        <h2 class="title">Health Alerts</h2>
        <button id="healthBtn">Refresh Health</button>
        <pre id="healthBox">Click refresh.</pre>
      </section>

      <section class="card">
        <h2 class="title">Latency Metrics</h2>
        <button id="latencyBtn">Refresh Latency</button>
        <pre id="latencyBox">Click refresh.</pre>
      </section>

      <section class="card">
        <h2 class="title">Data Quality</h2>
        <button id="dqBtn">Refresh Quality</button>
        <pre id="dqBox">Click refresh.</pre>
      </section>

      <section class="card">
        <h2 class="title">Trending Products</h2>
        <div class="row">
          <input id="trendTopN" type="number" min="3" max="50" value="10" />
          <input id="trendWindow" type="number" min="5" max="720" value="60" />
          <button id="trendingBtn">Load Trending</button>
        </div>
        <pre id="trendingBox">Click load.</pre>
      </section>
    </div>

    <div class="grid">
      <section class="card">
        <h2 class="title">User Journey Viewer</h2>
        <div class="row">
          <input id="journeyUser" value="u_00001" />
          <input id="journeyLimit" type="number" min="5" max="100" value="20" />
          <button id="journeyBtn">Load Journey</button>
        </div>
        <pre id="journeyBox">Click load.</pre>
      </section>

      <section class="card">
        <h2 class="title">Recommendation Explorer</h2>
        <div class="row">
          <input id="recUser" value="u_00001" />
          <input id="recTopN" type="number" min="3" max="30" value="10" />
          <button id="recBtn">Load Recommendations</button>
        </div>
        <pre id="recBox">Click load.</pre>
      </section>

      <section class="card">
        <h2 class="title">Model Comparison</h2>
        <button id="compareBtn">Compare CF vs Graph</button>
        <pre id="compareBox">Click compare.</pre>
      </section>

      <section class="card">
        <h2 class="title">Explainability</h2>
        <button id="explainBtn">Explain Recommendations</button>
        <pre id="explainBox">Click explain.</pre>
      </section>
    </div>

    <div class="grid">
      <section class="card">
        <h2 class="title">Scenario Injector</h2>
        <div class="row">
          <select id="scenarioSelect"></select>
          <input id="scenarioEvents" type="number" min="5" max="500" value="100" />
          <button id="scenarioBtn">Inject Scenario</button>
        </div>
        <pre id="scenarioBox">Select scenario and inject.</pre>
      </section>

      <section class="card">
        <h2 class="title">Demo Snapshot Export</h2>
        <div class="row">
          <input id="snapshotUser" value="u_00001" />
          <button id="snapshotBtn">Create Snapshot</button>
          <button id="snapshotListBtn">Refresh Snapshot List</button>
        </div>
        <pre id="snapshotBox">Create snapshot to export evidence.</pre>
        <ul id="snapshotList" class="list"></ul>
      </section>
    </div>

    <section class="card" style="margin-bottom: 14px;">
      <h2 class="title">Docker Services</h2>
      <button id="servicesBtn">Refresh Services</button>
      <div id="services"></div>
    </section>

    <section class="card">
      <h2 class="title">Service Logs</h2>
      <div class="row">
        <select id="serviceSelect"></select>
        <input id="tailInput" type="number" value="120" min="20" max="1000" />
        <button id="logsBtn">Refresh Logs</button>
      </div>
      <pre id="logBox">Loading logs...</pre>
    </section>
  </div>

  <script>
    const serviceSelect = document.getElementById('serviceSelect');
    const logBox = document.getElementById('logBox');
    const tailInput = document.getElementById('tailInput');

    const recUser = document.getElementById('recUser');
    const recTopN = document.getElementById('recTopN');

    const journeyUser = document.getElementById('journeyUser');
    const journeyLimit = document.getElementById('journeyLimit');

    async function fetchJSON(url, options = {}) {
      const res = await fetch(url, options);
      const data = await res.json();
      if (!res.ok) throw new Error(data.error || JSON.stringify(data));
      return data;
    }

    function statusClass(status) {
      if (!status) return 'warn';
      const s = status.toLowerCase();
      if (s.includes('running')) return 'ok';
      if (s.includes('exited') || s.includes('dead') || s.includes('error')) return 'err';
      return 'warn';
    }

    function pretty(obj) {
      return JSON.stringify(obj, null, 2);
    }

    async function loadLinks() {
      const data = await fetchJSON('/api/links');
      const links = document.getElementById('links');
      links.innerHTML = '';
      data.links.forEach((item) => {
        const li = document.createElement('li');
        li.innerHTML = `<a href="${item.url}" target="_blank" rel="noreferrer">${item.name}</a> <span class="tiny">${item.url}</span>`;
        links.appendChild(li);
      });
    }

    async function loadResults() {
      const data = await fetchJSON('/api/results');
      document.getElementById('resultsBox').textContent = pretty(data);
    }

    async function loadServices() {
      const data = await fetchJSON('/api/services');
      const servicesDiv = document.getElementById('services');
      servicesDiv.innerHTML = '';
      serviceSelect.innerHTML = '';

      data.services.forEach((svc) => {
        const row = document.createElement('div');
        row.className = 'row';
        row.innerHTML = `<strong>${svc.name}</strong> <span class="${statusClass(svc.status)}">${svc.status}</span> <span class="tiny">${svc.image || ''}</span>`;
        servicesDiv.appendChild(row);

        const option = document.createElement('option');
        option.value = svc.name;
        option.textContent = svc.name;
        serviceSelect.appendChild(option);
      });

      if (!serviceSelect.value && data.services.length > 0) {
        serviceSelect.value = data.services[0].name;
      }
    }

    async function loadLogs() {
      if (!serviceSelect.value) return;
      logBox.textContent = 'Loading logs...';
      const tail = Number(tailInput.value || 120);
      const data = await fetchJSON(`/api/services/${encodeURIComponent(serviceSelect.value)}/logs?tail=${tail}`);
      logBox.textContent = data.logs || '(no logs)';
    }

    async function loadHealth() {
      document.getElementById('healthBox').textContent = 'Loading health...';
      const data = await fetchJSON('/api/alerts/pipeline');
      document.getElementById('healthBox').textContent = pretty(data);
    }

    async function loadLatency() {
      document.getElementById('latencyBox').textContent = 'Loading latency...';
      const data = await fetchJSON('/api/latency');
      document.getElementById('latencyBox').textContent = pretty(data);
    }

    async function loadDataQuality() {
      document.getElementById('dqBox').textContent = 'Loading data quality...';
      const data = await fetchJSON('/api/data-quality');
      document.getElementById('dqBox').textContent = pretty(data);
    }

    async function loadTrending() {
      const topN = Number(document.getElementById('trendTopN').value || 10);
      const window = Number(document.getElementById('trendWindow').value || 60);
      document.getElementById('trendingBox').textContent = 'Loading trending...';
      const data = await fetchJSON(`/api/trending?top_n=${topN}&window_minutes=${window}`);
      document.getElementById('trendingBox').textContent = pretty(data);
    }

    async function loadJourney() {
      document.getElementById('journeyBox').textContent = 'Loading journey...';
      const user = encodeURIComponent(journeyUser.value.trim());
      const limit = Number(journeyLimit.value || 20);
      const data = await fetchJSON(`/api/users/${user}/journey?limit=${limit}`);
      document.getElementById('journeyBox').textContent = pretty(data);
    }

    async function loadRecommendations() {
      document.getElementById('recBox').textContent = 'Loading recommendations...';
      const user = encodeURIComponent(recUser.value.trim());
      const topN = Number(recTopN.value || 10);
      const data = await fetchJSON(`/api/recommendations/${user}?top_n=${topN}`);
      document.getElementById('recBox').textContent = pretty(data);
    }

    async function loadComparison() {
      document.getElementById('compareBox').textContent = 'Comparing models...';
      const user = encodeURIComponent(recUser.value.trim());
      const topN = Number(recTopN.value || 10);
      const data = await fetchJSON(`/api/recommendations/${user}/compare?top_n=${topN}`);
      document.getElementById('compareBox').textContent = pretty(data);
    }

    async function loadExplainability() {
      document.getElementById('explainBox').textContent = 'Explaining recommendations...';
      const user = encodeURIComponent(recUser.value.trim());
      const topN = Number(recTopN.value || 10);
      const data = await fetchJSON(`/api/recommendations/${user}/explain?top_n=${topN}`);
      document.getElementById('explainBox').textContent = pretty(data);
    }

    async function loadScenarios() {
      const data = await fetchJSON('/api/scenarios');
      const select = document.getElementById('scenarioSelect');
      select.innerHTML = '';
      data.scenarios.forEach((s) => {
        const option = document.createElement('option');
        option.value = s.name;
        option.textContent = `${s.name} - ${s.description}`;
        option.setAttribute('data-default-events', s.default_events);
        select.appendChild(option);
      });
      if (data.scenarios.length > 0) {
        document.getElementById('scenarioEvents').value = data.scenarios[0].default_events;
      }
      select.addEventListener('change', () => {
        const selected = select.options[select.selectedIndex];
        document.getElementById('scenarioEvents').value = selected.getAttribute('data-default-events') || 100;
      });
    }

    async function injectScenario() {
      document.getElementById('scenarioBox').textContent = 'Injecting scenario...';
      const scenario = document.getElementById('scenarioSelect').value;
      const events = Number(document.getElementById('scenarioEvents').value || 100);
      const data = await fetchJSON('/api/scenarios/inject', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ scenario, events })
      });
      document.getElementById('scenarioBox').textContent = pretty(data);
    }

    async function createSnapshot() {
      document.getElementById('snapshotBox').textContent = 'Creating snapshot...';
      const user = document.getElementById('snapshotUser').value.trim();
      const data = await fetchJSON('/api/snapshot', {
        method: 'POST',
        headers: { 'Content-Type': 'application/json' },
        body: JSON.stringify({ sample_user: user })
      });
      document.getElementById('snapshotBox').textContent = pretty(data);
      await listSnapshots();
    }

    async function listSnapshots() {
      const data = await fetchJSON('/api/snapshot/list');
      const list = document.getElementById('snapshotList');
      list.innerHTML = '';
      data.files.forEach((f) => {
        const li = document.createElement('li');
        li.innerHTML = `<a href="${f.download_url}" target="_blank">${f.name}</a> <span class="tiny">(${f.size_bytes} bytes)</span>`;
        list.appendChild(li);
      });
    }

    document.getElementById('servicesBtn').addEventListener('click', loadServices);
    document.getElementById('logsBtn').addEventListener('click', loadLogs);
    document.getElementById('healthBtn').addEventListener('click', loadHealth);
    document.getElementById('latencyBtn').addEventListener('click', loadLatency);
    document.getElementById('dqBtn').addEventListener('click', loadDataQuality);
    document.getElementById('trendingBtn').addEventListener('click', loadTrending);
    document.getElementById('journeyBtn').addEventListener('click', loadJourney);
    document.getElementById('recBtn').addEventListener('click', loadRecommendations);
    document.getElementById('compareBtn').addEventListener('click', loadComparison);
    document.getElementById('explainBtn').addEventListener('click', loadExplainability);
    document.getElementById('scenarioBtn').addEventListener('click', injectScenario);
    document.getElementById('snapshotBtn').addEventListener('click', createSnapshot);
    document.getElementById('snapshotListBtn').addEventListener('click', listSnapshots);

    serviceSelect.addEventListener('change', loadLogs);

    (async () => {
      try {
        await loadLinks();
        await loadServices();
        await loadResults();
        await loadLogs();
        await loadScenarios();
        await listSnapshots();
      } catch (err) {
        console.error(err);
      }
    })();
  </script>
</body>
</html>
"""


def _docker_client() -> docker.DockerClient:
    return docker.from_env()


def _safe_int(value: str | None, default: int, min_v: int, max_v: int) -> int:
    try:
        val = int(value) if value is not None else default
    except ValueError:
        return default
    return max(min_v, min(max_v, val))


def _escape_sql(value: str) -> str:
    return value.replace("'", "''")


def _extract_data_lines(raw_output: str) -> list[str]:
    lines = []
    skip_prefixes = (
        "Setting default log level",
        "To adjust logging level",
        "Warning:",
        "mesg:",
    )

    for line in raw_output.splitlines():
        s = line.strip()
        if not s:
            continue
        if s.startswith(skip_prefixes):
            continue
        if s.startswith("26/"):
            continue
        if " WARN " in s or " INFO " in s:
            continue
        if s.startswith("at "):
            continue
        if s.startswith("Time taken:"):
            continue
        lines.append(s)
    return lines


def _exec_in_container(container_name: str, shell_command: str) -> tuple[int, str]:
    client = _docker_client()
    container = client.containers.get(container_name)
    exit_code, output = container.exec_run(["sh", "-c", shell_command])
    return int(exit_code), output.decode("utf-8", errors="replace")


def _run_spark_sql(query: str) -> list[str]:
    encoded_query = base64.b64encode(query.encode("utf-8")).decode("utf-8")
    query_file = f"/tmp/dashboard_query_{uuid.uuid4().hex}.sql"
    cmd = (
        "QF='"
        + query_file
        + "'; "
        "echo '"
        + encoded_query
        + "' | base64 -d > \"$QF\"; "
        "/opt/spark/bin/spark-sql -S -f \"$QF\"; "
        "RC=$?; rm -f \"$QF\"; exit $RC"
    )

    last_error = "spark-sql execution failed"
    for attempt in range(3):
        code, output = _exec_in_container("spark-master", cmd)
        if code == 0:
            return _extract_data_lines(output)
        last_error = output.strip() or last_error
        time.sleep(0.5 * (attempt + 1))

    raise RuntimeError(last_error)


def _spark_rows(query: str, columns: list[str]) -> list[dict]:
    lines = _run_spark_sql(query)
    rows = []

    for line in lines:
        if len(columns) == 1:
            rows.append({columns[0]: line})
            continue

        parts = line.split("\t")
        if len(parts) < len(columns):
            continue

        row = {}
        for idx, col_name in enumerate(columns):
            row[col_name] = parts[idx]
        rows.append(row)

    return rows


def _spark_scalar(query: str, default: str = "0") -> str:
    rows = _spark_rows(query, ["value"])
    if not rows:
        return default
    return rows[-1]["value"]


def _to_float(value: str | int | float | None, default: float = 0.0) -> float:
    try:
        if value is None:
            return default
        return float(value)
    except (TypeError, ValueError):
        return default


def _to_int(value: str | int | None, default: int = 0) -> int:
    try:
        if value is None:
            return default
        return int(float(value))
    except (TypeError, ValueError):
        return default


def _hdfs_get(path: str, op: str) -> dict:
    url = f"{HDFS_WEB_URL}/webhdfs/v1{path}"
    response = requests.get(url, params={"op": op}, timeout=8)
    response.raise_for_status()
    return response.json()


def _content_summary(path: str) -> dict:
    data = _hdfs_get(path, "GETCONTENTSUMMARY")
    return data.get("ContentSummary", {})


def _list_status(path: str) -> list[dict]:
    data = _hdfs_get(path, "LISTSTATUS")
    return data.get("FileStatuses", {}).get("FileStatus", [])


def _sample_entries(path: str, limit: int = 5) -> list[dict]:
    try:
        entries = _list_status(path)
        entries.sort(key=lambda x: x.get("modificationTime", 0), reverse=True)
        return entries[:limit]
    except Exception:
        return []


def _container_status(container_name: str) -> dict:
    try:
        client = _docker_client()
        container = client.containers.get(container_name)
        state = container.attrs.get("State", {})
        return {
            "name": container_name,
            "status": state.get("Status", "unknown"),
            "image": container.image.tags[0] if container.image.tags else container.image.short_id,
            "startedAt": state.get("StartedAt"),
        }
    except docker.errors.NotFound:
        return {"name": container_name, "status": "not_found", "image": None, "startedAt": None}
    except Exception as exc:
        return {
            "name": container_name,
            "status": f"error: {exc}",
            "image": None,
            "startedAt": None,
        }


def _container_logs(container_name: str, tail: int) -> str:
    client = _docker_client()
    container = client.containers.get(container_name)
    raw = container.logs(tail=tail, timestamps=True)
    return raw.decode("utf-8", errors="replace")


def _weighted_case_sql(event_type_col: str = "event_type") -> str:
    return (
        f"CASE WHEN {event_type_col}='purchase' THEN 5 "
        f"WHEN {event_type_col}='add_to_cart' THEN 4 "
        f"WHEN {event_type_col}='product_view' THEN 3 "
        f"WHEN {event_type_col}='click' THEN 2 "
        f"ELSE 1 END"
    )


def _get_trending(top_n: int, window_minutes: int) -> list[dict]:
    top_n = max(1, min(top_n, 50))
    window_minutes = max(5, min(window_minutes, 720))

    query = f"""
    SELECT
      product_id,
      COUNT(*) AS interactions,
      SUM({_weighted_case_sql('event_type')}) AS weighted_score,
      CAST(MAX(event_time) AS STRING) AS last_event_time
    FROM {CURATED_SQL}
    WHERE event_time >= current_timestamp() - INTERVAL {window_minutes} MINUTES
    GROUP BY product_id
    ORDER BY weighted_score DESC, interactions DESC
    LIMIT {top_n}
    """

    rows = _spark_rows(query, ["product_id", "interactions", "weighted_score", "last_event_time"])
    for row in rows:
        row["interactions"] = _to_int(row.get("interactions"))
        row["weighted_score"] = _to_float(row.get("weighted_score"))
    return rows


def _get_user_journey(user_id: str, limit: int) -> list[dict]:
    safe_user = _escape_sql(user_id)
    limit = max(1, min(limit, 100))

    query = f"""
    SELECT
      CAST(event_time AS STRING) AS event_time,
      event_type,
      product_id,
      category,
      device_type,
      CAST(price AS STRING) AS price
    FROM {CURATED_SQL}
    WHERE user_id = '{safe_user}'
    ORDER BY event_time DESC
    LIMIT {limit}
    """

    return _spark_rows(
        query,
        ["event_time", "event_type", "product_id", "category", "device_type", "price"],
    )


def _get_cf_recommendations(user_id: str, top_n: int) -> list[dict]:
    safe_user = _escape_sql(user_id)
    top_n = max(1, min(top_n, 30))

    query = f"""
    SELECT product_id, CAST(score AS STRING) AS score
    FROM {CF_SQL}
    WHERE user_id = '{safe_user}'
    ORDER BY CAST(score AS DOUBLE) DESC
    LIMIT {top_n}
    """
    rows = _spark_rows(query, ["product_id", "score"])
    for row in rows:
        row["score"] = _to_float(row.get("score"))
        row["source"] = "cf"
    return rows


def _get_graph_recommendations(user_id: str, top_n: int) -> list[dict]:
    safe_user = _escape_sql(user_id)
    top_n = max(1, min(top_n, 30))

    query = f"""
    SELECT product_id, CAST(score AS STRING) AS score
    FROM {GRAPH_SQL}
    WHERE user_id = '{safe_user}'
    ORDER BY CAST(score AS DOUBLE) DESC
    LIMIT {top_n}
    """
    rows = _spark_rows(query, ["product_id", "score"])
    for row in rows:
        row["score"] = _to_float(row.get("score"))
        row["source"] = "graph"
    return rows


def _get_user_top_items(user_id: str, limit: int = 3) -> list[dict]:
    safe_user = _escape_sql(user_id)

    query = f"""
    SELECT
      product_id,
      SUM({_weighted_case_sql('event_type')}) AS affinity
    FROM {CURATED_SQL}
    WHERE user_id = '{safe_user}'
    GROUP BY product_id
    ORDER BY affinity DESC
    LIMIT {max(1, min(limit, 10))}
    """

    rows = _spark_rows(query, ["product_id", "affinity"])
    for row in rows:
        row["affinity"] = _to_float(row.get("affinity"))
    return rows


def _get_top_neighbors(user_id: str, limit: int = 5) -> list[dict]:
    safe_user = _escape_sql(user_id)
    limit = max(1, min(limit, 20))

    query = f"""
    WITH user_item AS (
      SELECT DISTINCT user_id, product_id FROM {CURATED_SQL}
    )
    SELECT
      b.user_id AS neighbor,
      COUNT(*) AS shared_products
    FROM user_item a
    JOIN user_item b ON a.product_id = b.product_id
    WHERE a.user_id = '{safe_user}'
      AND b.user_id <> '{safe_user}'
    GROUP BY b.user_id
    ORDER BY shared_products DESC
    LIMIT {limit}
    """

    rows = _spark_rows(query, ["neighbor", "shared_products"])
    for row in rows:
        row["shared_products"] = _to_int(row.get("shared_products"))
    return rows


def _get_neighbors_for_product(user_id: str, product_id: str, limit: int = 3) -> list[dict]:
    safe_user = _escape_sql(user_id)
    safe_product = _escape_sql(product_id)

    query = f"""
    WITH user_item AS (
      SELECT DISTINCT user_id, product_id FROM {CURATED_SQL}
    ),
    neighbors AS (
      SELECT
        b.user_id AS neighbor,
        COUNT(*) AS shared_products
      FROM user_item a
      JOIN user_item b ON a.product_id = b.product_id
      WHERE a.user_id = '{safe_user}'
        AND b.user_id <> '{safe_user}'
      GROUP BY b.user_id
      ORDER BY shared_products DESC
      LIMIT 10
    )
    SELECT n.neighbor, n.shared_products
    FROM neighbors n
    JOIN user_item ui ON ui.user_id = n.neighbor
    WHERE ui.product_id = '{safe_product}'
    ORDER BY n.shared_products DESC
    LIMIT {max(1, min(limit, 5))}
    """

    rows = _spark_rows(query, ["neighbor", "shared_products"])
    for row in rows:
        row["shared_products"] = _to_int(row.get("shared_products"))
    return rows


def _get_final_recommendations(user_id: str, top_n: int, window_minutes: int = 60) -> dict:
    cf_rows = _get_cf_recommendations(user_id, top_n)
    graph_rows = _get_graph_recommendations(user_id, top_n)

    final_rows = []
    seen = set()

    for row in cf_rows + graph_rows:
        key = row["product_id"]
        if key in seen:
            continue
        final_rows.append(row)
        seen.add(key)
        if len(final_rows) >= top_n:
            break

    fallback_used = False
    if not final_rows:
        trending = _get_trending(top_n=top_n, window_minutes=window_minutes)
        for row in trending:
            final_rows.append(
                {
                    "product_id": row["product_id"],
                    "score": row["weighted_score"],
                    "source": "cold_start_fallback",
                }
            )
        fallback_used = True

    return {
        "user_id": user_id,
        "top_n": top_n,
        "fallback_used": fallback_used,
        "cf": cf_rows,
        "graph": graph_rows,
        "final": final_rows,
    }


def _compare_models(user_id: str, top_n: int) -> dict:
    cf_rows = _get_cf_recommendations(user_id, top_n)
    graph_rows = _get_graph_recommendations(user_id, top_n)

    cf_set = {row["product_id"] for row in cf_rows}
    graph_set = {row["product_id"] for row in graph_rows}

    overlap = sorted(cf_set.intersection(graph_set))
    only_cf = sorted(cf_set - graph_set)
    only_graph = sorted(graph_set - cf_set)
    union_count = len(cf_set.union(graph_set))
    jaccard = (len(overlap) / union_count) if union_count else 0.0

    return {
        "user_id": user_id,
        "top_n": top_n,
        "cf_count": len(cf_rows),
        "graph_count": len(graph_rows),
        "overlap_count": len(overlap),
        "jaccard": round(jaccard, 4),
        "overlap_products": overlap,
        "only_cf_products": only_cf,
        "only_graph_products": only_graph,
    }


def _explain_recommendations(user_id: str, top_n: int) -> dict:
    recs = _get_final_recommendations(user_id, top_n)
    user_top_items = _get_user_top_items(user_id, limit=3)
    top_neighbors = _get_top_neighbors(user_id, limit=3)

    explanations = []
    for row in recs["final"]:
        source = row["source"]
        product_id = row["product_id"]

        if source == "cf":
            explanations.append(
                {
                    "product_id": product_id,
                    "source": source,
                    "score": row["score"],
                    "reason": "Recommended because it is similar to products this user strongly interacted with.",
                    "evidence": {
                        "top_user_items": user_top_items,
                    },
                }
            )
        elif source == "graph":
            neighbor_evidence = _get_neighbors_for_product(user_id, product_id, limit=3)
            explanations.append(
                {
                    "product_id": product_id,
                    "source": source,
                    "score": row["score"],
                    "reason": "Recommended from behavior of similar users in the interaction graph.",
                    "evidence": {
                        "neighbors_for_product": neighbor_evidence,
                        "top_neighbors": top_neighbors,
                    },
                }
            )
        else:
            explanations.append(
                {
                    "product_id": product_id,
                    "source": source,
                    "score": row["score"],
                    "reason": "Cold-start fallback: user has insufficient history, so trending products are returned.",
                    "evidence": {
                        "fallback": True,
                    },
                }
            )

    return {
        "user_id": user_id,
        "top_n": top_n,
        "fallback_used": recs["fallback_used"],
        "explanations": explanations,
    }


def _hdfs_latest_file_timestamp(path: str) -> dict:
    code, output = _exec_in_container(
        "namenode",
        f"hdfs dfs -ls -R {path} 2>/dev/null || true",
    )
    if code != 0:
        return {"path": path, "latest": None, "age_minutes": None}

    latest_dt = None
    latest_line = None

    for line in output.splitlines():
        s = line.strip()
        if not s.startswith("-"):
            continue
        parts = s.split()
        if len(parts) < 8:
            continue
        date_str = parts[5]
        time_str = parts[6]
        file_path = parts[7]
        try:
            dt = datetime.strptime(f"{date_str} {time_str}", "%Y-%m-%d %H:%M")
        except ValueError:
            continue

        if latest_dt is None or dt > latest_dt:
            latest_dt = dt
            latest_line = file_path

    if latest_dt is None:
        return {"path": path, "latest": None, "age_minutes": None}

    age_minutes = (datetime.now() - latest_dt).total_seconds() / 60.0
    return {
        "path": path,
        "latest": latest_dt.isoformat(),
        "age_minutes": round(age_minutes, 2),
        "latest_file": latest_line,
    }


def _pipeline_health_alerts(stale_minutes: int = 10) -> dict:
    stale_minutes = max(1, min(stale_minutes, 180))

    services = [_container_status(name) for name in SERVICE_CONTAINERS]
    unhealthy_services = [s for s in services if s.get("status") != "running"]

    raw_latest = _hdfs_latest_file_timestamp("/data/raw/events")
    curated_latest = _hdfs_latest_file_timestamp("/data/curated/events")
    cf_latest = _hdfs_latest_file_timestamp("/data/recommendations/cf")
    graph_latest = _hdfs_latest_file_timestamp("/data/recommendations/graph")

    alerts = []

    if unhealthy_services:
        alerts.append(
            {
                "severity": "critical",
                "message": "Some docker services are not running.",
                "details": [s["name"] + ": " + str(s["status"]) for s in unhealthy_services],
            }
        )

    for label, info in [
        ("raw_events", raw_latest),
        ("curated_events", curated_latest),
        ("cf_recommendations", cf_latest),
        ("graph_recommendations", graph_latest),
    ]:
        if info.get("latest") is None:
            alerts.append(
                {
                    "severity": "warning",
                    "message": f"No files found yet for {label}.",
                    "details": info,
                }
            )
        elif info.get("age_minutes") is not None and info["age_minutes"] > stale_minutes:
            alerts.append(
                {
                    "severity": "warning",
                    "message": f"{label} appears stale.",
                    "details": {
                        "age_minutes": info["age_minutes"],
                        "threshold": stale_minutes,
                        "latest": info["latest"],
                    },
                }
            )

    overall_status = "ok"
    if any(a["severity"] == "critical" for a in alerts):
        overall_status = "critical"
    elif alerts:
        overall_status = "warning"

    return {
        "status": overall_status,
        "stale_threshold_minutes": stale_minutes,
        "alerts": alerts,
        "latest_files": {
            "raw": raw_latest,
            "curated": curated_latest,
            "cf": cf_latest,
            "graph": graph_latest,
        },
    }


def _data_quality_metrics() -> dict:
    raw_query = f"""
    WITH raw AS (
      SELECT value FROM {RAW_TEXT_SQL}
    )
    SELECT
      COUNT(*) AS raw_line_count,
      SUM(CASE WHEN from_json(value, '{EVENT_SCHEMA_SQL}') IS NULL THEN 1 ELSE 0 END) AS invalid_json_count
    FROM raw
    """

    curated_query = f"""
    SELECT
      COUNT(*) AS curated_count,
      SUM(CASE WHEN user_id IS NULL OR TRIM(user_id)='' THEN 1 ELSE 0 END) AS null_user_id,
      SUM(CASE WHEN product_id IS NULL OR TRIM(product_id)='' THEN 1 ELSE 0 END) AS null_product_id,
      SUM(CASE WHEN event_type IS NULL OR TRIM(event_type)='' THEN 1 ELSE 0 END) AS null_event_type,
      SUM(CASE WHEN event_id IS NULL OR TRIM(event_id)='' THEN 1 ELSE 0 END) AS null_event_id,
      SUM(CASE WHEN event_time IS NULL THEN 1 ELSE 0 END) AS null_event_time,
      COUNT(*) - COUNT(DISTINCT event_id) AS duplicate_event_id_count
    FROM {CURATED_SQL}
    """

    raw_rows = _spark_rows(raw_query, ["raw_line_count", "invalid_json_count"])
    curated_rows = _spark_rows(
        curated_query,
        [
            "curated_count",
            "null_user_id",
            "null_product_id",
            "null_event_type",
            "null_event_id",
            "null_event_time",
            "duplicate_event_id_count",
        ],
    )

    raw = raw_rows[0] if raw_rows else {"raw_line_count": "0", "invalid_json_count": "0"}
    curated = curated_rows[0] if curated_rows else {}

    raw_line_count = _to_int(raw.get("raw_line_count"))
    invalid_json_count = _to_int(raw.get("invalid_json_count"))
    curated_count = _to_int(curated.get("curated_count"))

    metrics = {
        "raw_line_count": raw_line_count,
        "invalid_json_count": invalid_json_count,
        "invalid_json_rate": round((invalid_json_count / raw_line_count), 6) if raw_line_count else 0.0,
        "curated_count": curated_count,
        "raw_minus_curated": raw_line_count - curated_count,
        "null_user_id": _to_int(curated.get("null_user_id")),
        "null_product_id": _to_int(curated.get("null_product_id")),
        "null_event_type": _to_int(curated.get("null_event_type")),
        "null_event_id": _to_int(curated.get("null_event_id")),
        "null_event_time": _to_int(curated.get("null_event_time")),
        "duplicate_event_id_count": _to_int(curated.get("duplicate_event_id_count")),
    }
    return metrics


def _latency_metrics() -> dict:
    raw = _hdfs_latest_file_timestamp("/data/raw/events")
    curated = _hdfs_latest_file_timestamp("/data/curated/events")
    cf = _hdfs_latest_file_timestamp("/data/recommendations/cf")
    graph = _hdfs_latest_file_timestamp("/data/recommendations/graph")

    def _parse_iso(ts: str | None) -> datetime | None:
        if not ts:
            return None
        try:
            return datetime.fromisoformat(ts)
        except ValueError:
            return None

    raw_dt = _parse_iso(raw.get("latest"))
    curated_dt = _parse_iso(curated.get("latest"))
    cf_dt = _parse_iso(cf.get("latest"))
    graph_dt = _parse_iso(graph.get("latest"))

    rec_dt = None
    if cf_dt and graph_dt:
        rec_dt = max(cf_dt, graph_dt)
    elif cf_dt:
        rec_dt = cf_dt
    elif graph_dt:
        rec_dt = graph_dt

    raw_to_curated = None
    curated_to_rec = None
    end_to_end = None

    if raw_dt and curated_dt:
        raw_to_curated = round((curated_dt - raw_dt).total_seconds() / 60.0, 3)
    if curated_dt and rec_dt:
        curated_to_rec = round((rec_dt - curated_dt).total_seconds() / 60.0, 3)
    if raw_dt and rec_dt:
        end_to_end = round((rec_dt - raw_dt).total_seconds() / 60.0, 3)

    return {
        "timestamps": {
            "raw": raw,
            "curated": curated,
            "cf": cf,
            "graph": graph,
        },
        "stage_latency_minutes": {
            "raw_to_curated": raw_to_curated,
            "curated_to_recommendations": curated_to_rec,
            "raw_to_recommendations": end_to_end,
        },
    }


def _inject_event(user_id: str, product_id: str, event_type: str) -> tuple[bool, str]:
    url = f"{SYNTHETIC_WEB_URL}/simulate/{user_id}/{product_id}"
    try:
        response = requests.get(url, params={"event_type": event_type}, timeout=6)
        if response.status_code >= 400:
            return False, f"HTTP {response.status_code}: {response.text[:120]}"
        return True, "ok"
    except Exception as exc:
        return False, str(exc)


def _inject_scenario(scenario_name: str, events: int) -> dict:
    events = max(1, min(events, 500))
    scenario = SCENARIOS.get(scenario_name)
    if scenario is None:
        raise ValueError(f"Unknown scenario: {scenario_name}")

    success = 0
    failures = []
    generated_users = set()
    target_products = []

    if scenario_name == "flash_sale_spike":
        target_products = ["p_0001", "p_0002", "p_0003"]
        pattern = ["product_view", "click", "add_to_cart", "purchase"]
    elif scenario_name == "click_storm":
        target_products = ["p_0042"]
        pattern = ["click"]
    elif scenario_name == "cold_start_user":
        new_user = f"u_{random.randint(9000, 9999):05d}"
        target_products = [f"p_{random.randint(1, 300):04d}" for _ in range(5)]
        pattern = ["page_view", "product_view", "click"]
    else:  # add_to_cart_burst
        target_products = ["p_0077", "p_0088", "p_0099"]
        pattern = ["product_view", "add_to_cart", "add_to_cart", "purchase"]

    for idx in range(events):
        if scenario_name == "cold_start_user":
            user_id = new_user
        else:
            user_id = f"u_{random.randint(1, 5000):05d}"

        product_id = random.choice(target_products)
        event_type = pattern[idx % len(pattern)]

        ok, msg = _inject_event(user_id, product_id, event_type)
        generated_users.add(user_id)
        if ok:
            success += 1
        else:
            failures.append({"index": idx, "error": msg})
            if len(failures) >= 10:
                break

        time.sleep(0.005)

    return {
        "scenario": scenario_name,
        "requested_events": events,
        "sent_events": success,
        "failed_events": len(failures),
        "sample_failures": failures,
        "distinct_users": len(generated_users),
        "target_products": target_products,
    }


def _snapshot_payload(sample_user: str) -> dict:
    return {
        "generated_at": datetime.now(timezone.utc).isoformat(),
        "sample_user": sample_user,
        "services": [_container_status(name) for name in SERVICE_CONTAINERS],
        "results": {
            key: {
                "path": path,
                "summary": _content_summary(path),
                "sample_entries": _sample_entries(path, limit=3),
            }
            for key, path in HDFS_TARGETS.items()
        },
        "health": _pipeline_health_alerts(stale_minutes=10),
        "latency": _latency_metrics(),
        "data_quality": _data_quality_metrics(),
        "trending": _get_trending(top_n=10, window_minutes=60),
        "recommendations": _get_final_recommendations(sample_user, top_n=10),
        "comparison": _compare_models(sample_user, top_n=10),
        "explainability": _explain_recommendations(sample_user, top_n=10),
    }


def _write_snapshot_files(sample_user: str) -> dict:
    payload = _snapshot_payload(sample_user)
    ts = datetime.now(timezone.utc).strftime("%Y%m%dT%H%M%SZ")

    json_name = f"snapshot_{ts}.json"
    csv_name = f"snapshot_recommendations_{ts}.csv"

    json_path = SNAPSHOT_DIR / json_name
    csv_path = SNAPSHOT_DIR / csv_name

    with open(json_path, "w", encoding="utf-8") as f:
        json.dump(payload, f, indent=2)

    with open(csv_path, "w", newline="", encoding="utf-8") as f:
        writer = csv.writer(f)
        writer.writerow(["user_id", "product_id", "score", "source"])
        for row in payload.get("recommendations", {}).get("final", []):
            writer.writerow(
                [
                    payload.get("recommendations", {}).get("user_id", sample_user),
                    row.get("product_id"),
                    row.get("score"),
                    row.get("source"),
                ]
            )

    return {
        "json": json_name,
        "csv": csv_name,
        "payload": payload,
    }


@app.get("/")
def dashboard() -> str:
    return render_template_string(DASHBOARD_HTML)


@app.get("/api/health")
def health() -> tuple[dict, int]:
    return {
        "status": "ok",
        "timestamp": datetime.now(timezone.utc).isoformat(),
        "service": "dashboard",
    }, 200


@app.get("/api/links")
def links() -> tuple[dict, int]:
    payload = [{"name": k, "url": v} for k, v in SERVICE_LINKS.items()]
    return {"links": payload}, 200


@app.get("/api/services")
def services() -> tuple[dict, int]:
    statuses = [_container_status(name) for name in SERVICE_CONTAINERS]
    return {"services": statuses}, 200


@app.get("/api/services/<service_name>/logs")
def service_logs(service_name: str):
    tail_n = _safe_int(request.args.get("tail"), DEFAULT_LOG_TAIL, 20, 1000)

    if service_name not in SERVICE_CONTAINERS:
        return jsonify({"error": f"Unknown service: {service_name}"}), 404

    try:
        logs = _container_logs(service_name, tail_n)
        return jsonify({"service": service_name, "tail": tail_n, "logs": logs})
    except docker.errors.NotFound:
        return jsonify({"error": f"Container not found: {service_name}"}), 404
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


@app.get("/api/results")
def results() -> tuple[dict, int]:
    output = {}
    for key, path in HDFS_TARGETS.items():
        try:
            output[key] = {
                "path": path,
                "summary": _content_summary(path),
                "sample_entries": _sample_entries(path, limit=5),
            }
        except Exception as exc:
            output[key] = {"path": path, "error": str(exc)}
    return {"hdfsWebUrl": HDFS_WEB_URL, "results": output}, 200


@app.get("/api/trending")
def trending():
    top_n = _safe_int(request.args.get("top_n"), 10, 1, 50)
    window_minutes = _safe_int(request.args.get("window_minutes"), 60, 5, 720)

    try:
        rows = _get_trending(top_n=top_n, window_minutes=window_minutes)
        return jsonify(
            {
                "top_n": top_n,
                "window_minutes": window_minutes,
                "trending": rows,
            }
        )
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


@app.get("/api/users/<user_id>/journey")
def user_journey(user_id: str):
    limit = _safe_int(request.args.get("limit"), 20, 1, 100)
    try:
        rows = _get_user_journey(user_id=user_id, limit=limit)
        return jsonify({"user_id": user_id, "limit": limit, "events": rows})
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


@app.get("/api/recommendations/<user_id>")
def recommendations(user_id: str):
    top_n = _safe_int(request.args.get("top_n"), 10, 1, 30)
    window_minutes = _safe_int(request.args.get("window_minutes"), 60, 5, 720)

    try:
        payload = _get_final_recommendations(user_id=user_id, top_n=top_n, window_minutes=window_minutes)
        return jsonify(payload)
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


@app.get("/api/recommendations/<user_id>/compare")
def recommendation_compare(user_id: str):
    top_n = _safe_int(request.args.get("top_n"), 10, 1, 30)
    try:
        payload = _compare_models(user_id=user_id, top_n=top_n)
        return jsonify(payload)
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


@app.get("/api/recommendations/<user_id>/explain")
def recommendation_explain(user_id: str):
    top_n = _safe_int(request.args.get("top_n"), 10, 1, 20)
    try:
        payload = _explain_recommendations(user_id=user_id, top_n=top_n)
        return jsonify(payload)
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


@app.get("/api/alerts/pipeline")
def pipeline_alerts():
    stale_minutes = _safe_int(request.args.get("stale_minutes"), 10, 1, 180)
    try:
        payload = _pipeline_health_alerts(stale_minutes=stale_minutes)
        return jsonify(payload)
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


@app.get("/api/data-quality")
def data_quality():
    try:
        payload = _data_quality_metrics()
        return jsonify(payload)
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


@app.get("/api/latency")
def latency():
    try:
        payload = _latency_metrics()
        return jsonify(payload)
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


@app.get("/api/scenarios")
def scenarios():
    payload = [
        {
            "name": name,
            "description": config["description"],
            "default_events": config["default_events"],
        }
        for name, config in SCENARIOS.items()
    ]
    return jsonify({"scenarios": payload})


@app.post("/api/scenarios/inject")
def inject_scenario():
    payload = request.get_json(silent=True) or {}
    scenario = str(payload.get("scenario", "flash_sale_spike"))
    events = _safe_int(str(payload.get("events", 100)), 100, 1, 500)

    try:
        result = _inject_scenario(scenario_name=scenario, events=events)
        return jsonify(result)
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


@app.post("/api/snapshot")
def create_snapshot():
    payload = request.get_json(silent=True) or {}
    sample_user = str(payload.get("sample_user", "u_00001"))

    try:
        result = _write_snapshot_files(sample_user=sample_user)
        return jsonify(
            {
                "message": "Snapshot created",
                "files": {
                    "json": result["json"],
                    "csv": result["csv"],
                },
                "download": {
                    "json": f"/api/snapshot/download/{result['json']}",
                    "csv": f"/api/snapshot/download/{result['csv']}",
                },
            }
        )
    except Exception as exc:
        return jsonify({"error": str(exc)}), 500


@app.get("/api/snapshot/list")
def list_snapshots():
    files = []
    for item in sorted(SNAPSHOT_DIR.glob("*"), key=lambda p: p.stat().st_mtime, reverse=True):
        if not item.is_file():
            continue
        files.append(
            {
                "name": item.name,
                "size_bytes": item.stat().st_size,
                "download_url": f"/api/snapshot/download/{item.name}",
            }
        )
    return jsonify({"files": files})


@app.get("/api/snapshot/download/<path:filename>")
def download_snapshot(filename: str):
    return send_from_directory(SNAPSHOT_DIR, filename, as_attachment=True)


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=5050)
