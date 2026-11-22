import os
import json
import urllib.request
import base64

GRAFANA_URL = "http://worker:3000"
GRAFANA_USER = os.getenv("GRAFANA_USER", "admin")
GRAFANA_PASS = os.getenv("GRAFANA_PASS", "admin")
AUTH = base64.b64encode(f"{GRAFANA_USER}:{GRAFANA_PASS}".encode("utf-8")).decode("utf-8")
HEADERS = {"Content-Type": "application/json", "Authorization": f"Basic {AUTH}"}

req_ds = urllib.request.Request(f"{GRAFANA_URL}/api/datasources", headers=HEADERS)
with urllib.request.urlopen(req_ds) as resp:
    datasources = json.loads(resp.read().decode("utf-8"))

pg_ds = next((d for d in datasources if d.get("type") == "grafana-postgresql-datasource"), None)
if not pg_ds:
    raise RuntimeError("TimescaleDB-EONET datasource not found. Add it in Connections -> Data sources first.")
DS_REF = {"type": "grafana-postgresql-datasource", "uid": pg_ds["uid"]}

def sql_target(raw_sql: str, fmt: str = "table") -> dict:
    return {
        "datasource": DS_REF,
        "editorMode": "code",
        "format": fmt,
        "rawQuery": True,
        "rawSql": raw_sql.strip(),
        "refId": "A"
    }

panels = [
    {"id": 100, "type": "row", "title": "1. Domain KPIs — Hazard Operations & Lifecycle Forecast", "collapsed": False, "gridPos": {"x": 0, "y": 0, "w": 24, "h": 1}},
    {
        "id": 1, "type": "stat", "title": "High-Severity (Tier 2) Open Alerts", "datasource": DS_REF, "gridPos": {"x": 0, "y": 1, "w": 5, "h": 7},
        "targets": [sql_target("SELECT COUNT(*) AS \"Tier 2 Alerts\" FROM eonet_predictions WHERE status = 'open' AND predicted_severity = 2;")],
        "options": {"colorMode": "background", "graphMode": "none", "textMode": "value"},
        "fieldConfig": {"defaults": {"thresholds": {"mode": "absolute", "steps": [{"color": "green", "value": None}, {"color": "orange", "value": 1}, {"color": "red", "value": 10}]}}, "overrides": []}
    },
    {
        "id": 2, "type": "bargauge", "title": "Active Hazards by Category", "datasource": DS_REF, "gridPos": {"x": 5, "y": 1, "w": 7, "h": 7},
        "targets": [sql_target("SELECT category_id AS \"Category\", COUNT(DISTINCT event_id) AS \"Active Events\" FROM eonet_events_stream WHERE status = 'open' GROUP BY category_id ORDER BY \"Active Events\" DESC;")],
        "options": {"orientation": "horizontal", "displayMode": "gradient", "reduceOptions": {"values": True, "calcs": ["lastNotNull"], "fields": ""}},
        "fieldConfig": {"defaults": {"color": {"mode": "palette-classic"}}, "overrides": []}
    },
    {
        "id": 3, "type": "table", "title": "Predicted Remaining Duration & Peak Weather", "datasource": DS_REF, "gridPos": {"x": 12, "y": 1, "w": 12, "h": 7},
        "targets": [sql_target("""
            SELECT p.category_id AS "Category", COUNT(DISTINCT p.event_id) AS "Open",
              ROUND(AVG(GREATEST(1.0, p.predicted_duration_hr - EXTRACT(EPOCH FROM (NOW() - e.first_seen_utc))/3600.0))::numeric, 1) AS "Avg Rem. (hr)",
              ROUND(MAX(e.temp_2m_c)::numeric, 1) AS "Max Temp (°C)",
              ROUND(MAX(e.wind_10m_ms)::numeric, 1) AS "Max Wind (m/s)",
              ROUND(MAX(e.precip_mm_day)::numeric, 1) AS "Max Precip (mm)"
            FROM eonet_predictions p JOIN eonet_events_stream e ON p.event_id = e.event_id
            WHERE p.status = 'open' GROUP BY p.category_id ORDER BY "Open" DESC;
        """)],
        "options": {"showHeader": True, "cellHeight": "sm"}, "fieldConfig": {"defaults": {}, "overrides": []}
    },
    {
        "id": 4, "type": "table", "title": "Event Lifecycle Forecast — Opened, Predicted Close vs. Actual Close", "datasource": DS_REF, "gridPos": {"x": 0, "y": 8, "w": 24, "h": 10},
        "targets": [sql_target("""
            WITH lifecycle AS (
              SELECT event_id, MAX(title) AS title, MAX(category_id) AS category_id,
                (ARRAY_AGG(status ORDER BY ingested_at_utc DESC))[1] AS current_status,
                MIN(first_seen_utc) AS opened_utc, MAX(closed_time_utc) AS actual_close_utc
              FROM eonet_events_stream GROUP BY event_id
            )
            SELECT l.event_id AS "Event ID", l.title AS "Hazard Title", l.category_id AS "Category",
              UPPER(l.current_status) AS "Status", l.opened_utc AS "Opened (UTC)",
              p.predicted_duration_hr AS "Pred. Duration (hr)",
              (l.opened_utc + (p.predicted_duration_hr * INTERVAL '1 hour')) AS "Predicted Close (UTC)",
              l.actual_close_utc AS "Actual Close (UTC)",
              CASE WHEN l.actual_close_utc IS NOT NULL THEN
                ROUND((EXTRACT(EPOCH FROM (l.actual_close_utc - (l.opened_utc + (p.predicted_duration_hr * INTERVAL '1 hour')))) / 3600.0)::numeric, 1)
              ELSE NULL END AS "Close Error (hr)"
            FROM lifecycle l JOIN eonet_predictions p ON l.event_id = p.event_id
            ORDER BY CASE WHEN l.current_status = 'open' THEN 0 ELSE 1 END, l.opened_utc DESC LIMIT 200;
        """)],
        "options": {"showHeader": True, "cellHeight": "sm"},
        "fieldConfig": {
            "defaults": {},
            "overrides": [
                {"matcher": {"id": "byName", "options": "Status"}, "properties": [
                    {"id": "custom.cellOptions", "value": {"type": "color-background"}},
                    {"id": "mappings", "value": [
                        {"type": "value", "options": {"OPEN": {"color": "green", "index": 0}}},
                        {"type": "value", "options": {"CLOSED": {"color": "blue", "index": 1}}}
                    ]}
                ]},
                {"matcher": {"id": "byName", "options": "Actual Close (UTC)"}, "properties": [
                    {"id": "mappings", "value": [{"type": "special", "options": {"match": "null", "result": {"text": "Pending (Still Open)"}}}]}
                ]}
            ]
        }
    },
    {
        "id": 5, "type": "table", "title": "Active Hazards — Geolocation, Severity Tier & Weather Telemetry", "datasource": DS_REF, "gridPos": {"x": 0, "y": 18, "w": 24, "h": 9},
        "targets": [sql_target("""
            SELECT DISTINCT ON (e.event_id)
              e.event_id AS "Event ID", e.title AS "Hazard Title", e.category_id AS "Category",
              p.severity_label AS "Severity", p.predicted_duration_hr AS "Pred. Duration (hr)",
              ROUND(e.latitude::numeric, 3) AS "Latitude", ROUND(e.longitude::numeric, 3) AS "Longitude",
              ROUND(e.temp_2m_c::numeric, 1) AS "Temp (°C)", ROUND(e.wind_10m_ms::numeric, 1) AS "Wind (m/s)"
            FROM eonet_events_stream e JOIN eonet_predictions p ON e.event_id = p.event_id
            WHERE e.status = 'open' ORDER BY e.event_id, e.ingested_at_utc DESC;
        """)],
        "options": {"showHeader": True, "cellHeight": "sm"}, "fieldConfig": {"defaults": {}, "overrides": []}
    },
    {"id": 200, "type": "row", "title": "2. Pipeline Health — Kafka & Spark Structured Streaming", "collapsed": False, "gridPos": {"x": 0, "y": 27, "w": 24, "h": 1}},
    {
        "id": 6, "type": "timeseries", "title": "Kafka Ingestion Rate vs. Spark Processed Rows/sec", "datasource": DS_REF, "gridPos": {"x": 0, "y": 28, "w": 10, "h": 8},
        "targets": [sql_target("SELECT batch_time_utc AS time, input_rows_per_sec AS \"Kafka Input Rows/sec\", processed_rows_per_sec AS \"Spark Processed Rows/sec\" FROM eonet_stream_metrics WHERE $__timeFilter(batch_time_utc) ORDER BY batch_time_utc;", "time_series")],
        "fieldConfig": {"defaults": {}, "overrides": []}
    },
    {
        "id": 7, "type": "timeseries", "title": "Micro-Batch Duration (ms) & Watermark Delay (sec)", "datasource": DS_REF, "gridPos": {"x": 10, "y": 28, "w": 10, "h": 8},
        "targets": [sql_target("SELECT batch_time_utc AS time, batch_duration_ms AS \"Batch Duration (ms)\", watermark_delay_sec AS \"Watermark Delay (sec)\" FROM eonet_stream_metrics WHERE $__timeFilter(batch_time_utc) ORDER BY batch_time_utc;", "time_series")],
        "fieldConfig": {"defaults": {}, "overrides": []}
    },
    {
        "id": 8, "type": "stat", "title": "Deduplicated / Raw Ratio", "datasource": DS_REF, "gridPos": {"x": 20, "y": 28, "w": 4, "h": 8},
        "targets": [sql_target("SELECT ROUND(COUNT(DISTINCT record_id)::numeric / NULLIF(COUNT(*), 0), 4) AS \"Unique Ratio\" FROM eonet_events_stream;")],
        "fieldConfig": {"defaults": {"thresholds": {"mode": "absolute", "steps": [{"color": "red", "value": None}, {"color": "green", "value": 0.99}]}}, "overrides": []}
    },
    {"id": 300, "type": "row", "title": "3. Model Quality — Duration Regression & Severity Classification", "collapsed": False, "gridPos": {"x": 0, "y": 36, "w": 24, "h": 1}},
    {
        "id": 9, "type": "barchart", "title": "Predicted vs. Actual Duration by Category (Closed Events)", "datasource": DS_REF, "gridPos": {"x": 0, "y": 37, "w": 8, "h": 8},
        "targets": [sql_target("""
            SELECT p.category_id AS "Category",
              ROUND(AVG(p.predicted_duration_hr)::numeric, 1) AS "Predicted Duration (hr)",
              ROUND(AVG(EXTRACT(EPOCH FROM (a.closed_utc - a.start_utc)) / 3600.0)::numeric, 1) AS "Actual Duration (hr)"
            FROM eonet_predictions p
            JOIN (SELECT event_id, MIN(first_seen_utc) AS start_utc, MAX(closed_time_utc) AS closed_utc FROM eonet_events_stream WHERE status = 'closed' AND closed_time_utc IS NOT NULL GROUP BY event_id) a
              ON p.event_id = a.event_id
            WHERE EXTRACT(EPOCH FROM (a.closed_utc - a.start_utc)) BETWEEN 1 AND 31536000
            GROUP BY p.category_id ORDER BY "Actual Duration (hr)" DESC;
        """)],
        "fieldConfig": {"defaults": {}, "overrides": []}
    },
    {
        "id": 10, "type": "timeseries", "title": "Rolling 7-Day MAE & RMSE (Hours)", "datasource": DS_REF, "gridPos": {"x": 8, "y": 37, "w": 8, "h": 8},
        "targets": [sql_target("""
            WITH eval AS (
              SELECT date_trunc('day', a.closed_utc) AS day_utc, p.predicted_duration_hr AS pred_hr,
                EXTRACT(EPOCH FROM (a.closed_utc - a.start_utc)) / 3600.0 AS act_hr
              FROM eonet_predictions p
              JOIN (SELECT event_id, MIN(first_seen_utc) AS start_utc, MAX(closed_time_utc) AS closed_utc FROM eonet_events_stream WHERE status = 'closed' AND closed_time_utc IS NOT NULL GROUP BY event_id) a
                ON p.event_id = a.event_id
              WHERE EXTRACT(EPOCH FROM (a.closed_utc - a.start_utc)) BETWEEN 1 AND 31536000
            )
            SELECT d.day_utc AS time,
              ROUND(AVG(ABS(e.pred_hr - e.act_hr))::numeric, 2) AS "Rolling 7d MAE (hr)",
              ROUND(SQRT(AVG(POWER(e.pred_hr - e.act_hr, 2)))::numeric, 2) AS "Rolling 7d RMSE (hr)"
            FROM (SELECT DISTINCT day_utc FROM eval) d
            JOIN eval e ON e.day_utc BETWEEN d.day_utc - INTERVAL '6 days' AND d.day_utc
            GROUP BY d.day_utc ORDER BY d.day_utc;
        """, "time_series")],
        "fieldConfig": {"defaults": {}, "overrides": []}
    },
    {
        "id": 11, "type": "timeseries", "title": "Rolling 7-Day Weighted F1-Score (Severity Classifier)", "datasource": DS_REF, "gridPos": {"x": 16, "y": 37, "w": 8, "h": 8},
        "targets": [sql_target("""
            WITH cls AS (
              SELECT date_trunc('day', a.closed_utc) AS day_utc, p.predicted_severity AS pred_cls,
                CASE WHEN EXTRACT(EPOCH FROM (a.closed_utc - a.start_utc)) / 3600.0 < 48.0 THEN 0
                     WHEN EXTRACT(EPOCH FROM (a.closed_utc - a.start_utc)) / 3600.0 <= 168.0 THEN 1 ELSE 2 END AS act_cls
              FROM eonet_predictions p
              JOIN (SELECT event_id, MIN(first_seen_utc) AS start_utc, MAX(closed_time_utc) AS closed_utc FROM eonet_events_stream WHERE status = 'closed' AND closed_time_utc IS NOT NULL GROUP BY event_id) a
                ON p.event_id = a.event_id
              WHERE EXTRACT(EPOCH FROM (a.closed_utc - a.start_utc)) BETWEEN 1 AND 31536000
            ),
            per_day_class AS (
              SELECT d.day_utc, c.cls_id,
                SUM(CASE WHEN x.act_cls = c.cls_id AND x.pred_cls = c.cls_id THEN 1 ELSE 0 END) AS tp,
                SUM(CASE WHEN x.act_cls <> c.cls_id AND x.pred_cls = c.cls_id THEN 1 ELSE 0 END) AS fp,
                SUM(CASE WHEN x.act_cls = c.cls_id AND x.pred_cls <> c.cls_id THEN 1 ELSE 0 END) AS fn,
                SUM(CASE WHEN x.act_cls = c.cls_id THEN 1 ELSE 0 END) AS support
              FROM (SELECT DISTINCT day_utc FROM cls) d
              CROSS JOIN (VALUES (0), (1), (2)) AS c(cls_id)
              JOIN cls x ON x.day_utc BETWEEN d.day_utc - INTERVAL '6 days' AND d.day_utc
              GROUP BY d.day_utc, c.cls_id
            )
            SELECT day_utc AS time,
              ROUND((SUM(support * COALESCE((2.0 * tp) / NULLIF(2.0 * tp + fp + fn, 0), 0.0)) / NULLIF(SUM(support), 0))::numeric, 4) AS "Rolling 7d Weighted F1"
            FROM per_day_class GROUP BY day_utc ORDER BY day_utc;
        """, "time_series")],
        "fieldConfig": {"defaults": {"min": 0, "max": 1}, "overrides": []}
    }
]

def ann(name: str, color: str, etype: str) -> dict:
    return {
        "datasource": DS_REF, "enable": True, "hide": False, "iconColor": color, "name": name,
        "target": {"datasource": DS_REF, "refId": "Anno", "editorMode": "code", "format": "table", "rawQuery": True, "rawSql": f"SELECT event_time_utc AS time, title, details AS text, tags FROM eonet_lifecycle_events WHERE event_type = '{etype}' AND $__timeFilter(event_time_utc) ORDER BY event_time_utc;"},
        "mappings": {"text": {"source": "field", "value": "text"}, "time": {"source": "field", "value": "time"}, "title": {"source": "field", "value": "title"}, "tags": {"source": "field", "value": "tags"}}
    }

dashboard = {
    "uid": "eonet-ops-ml",
    "title": "NASA EONET Hazard Operations & ML Monitoring",
    "tags": ["nasa-eonet", "spark-streaming", "timescaledb", "ml"],
    "timezone": "utc",
    "schemaVersion": 39,
    "refresh": "30s",
    "time": {"from": "now-30d", "to": "now"},
    "annotations": {"list": [{"builtIn": 1, "datasource": {"type": "grafana", "uid": "-- Grafana --"}, "enable": True, "hide": True, "iconColor": "rgba(0, 211, 255, 1)", "name": "Annotations & Alerts", "type": "dashboard"}, ann("Model Retrain", "#3274D9", "MODEL_RETRAIN"), ann("Service Restart", "#FF9830", "SERVICE_RESTART"), ann("Deployment", "#B877D9", "DEPLOYMENT")]},
    "panels": panels
}

with open("setup/grafana/eonet_dashboard.json", "w", encoding="utf-8") as f:
    json.dump(dashboard, f, indent=2)

req_post = urllib.request.Request(f"{GRAFANA_URL}/api/dashboards/db", data=json.dumps({"dashboard": dashboard, "overwrite": True}).encode("utf-8"), headers=HEADERS, method="POST")
with urllib.request.urlopen(req_post) as resp:
    print("Deployed successfully:", resp.read().decode("utf-8"))
