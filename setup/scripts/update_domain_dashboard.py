import json
import urllib.request

GRAFANA_URL = "http://192.168.56.21:3000"
HEADERS = {"Content-Type": "application/json"}

# 1. Auto-detect TimescaleDB-EONET datasource UID
req_ds = urllib.request.Request(f"{GRAFANA_URL}/api/datasources", headers=HEADERS)
with urllib.request.urlopen(req_ds) as resp:
    datasources = json.loads(resp.read().decode("utf-8"))

pg_ds = next(d for d in datasources if d.get("type") == "grafana-postgresql-datasource")
DS_REF = {"type": "grafana-postgresql-datasource", "uid": pg_ds["uid"]}

# 2. Auto-detect latitude/longitude column names in eonet_events_stream
probe_payload = {
    "queries": [{
        "refId": "A",
        "datasource": DS_REF,
        "format": "table",
        "rawQuery": True,
        "rawSql": "SELECT column_name FROM information_schema.columns WHERE table_name = 'eonet_events_stream';"
    }]
}
req_cols = urllib.request.Request(
    f"{GRAFANA_URL}/api/ds/query",
    data=json.dumps(probe_payload).encode("utf-8"),
    headers=HEADERS,
    method="POST"
)
with urllib.request.urlopen(req_cols) as resp:
    col_res = json.loads(resp.read().decode("utf-8"))

cols = set(col_res["results"]["A"]["frames"][0]["data"]["values"][0])
lat_col = "latitude" if "latitude" in cols else ("lat" if "lat" in cols else "0.0")
lon_col = "longitude" if "longitude" in cols else ("lon" if "lon" in cols else ("lng" if "lng" in cols else "0.0"))

def sql_target(raw_sql: str) -> list:
    return [{
        "datasource": DS_REF,
        "editorMode": "code",
        "format": "table",
        "rawQuery": True,
        "rawSql": raw_sql.strip(),
        "refId": "A"
    }]

dashboard = {
    "id": None,
    "uid": "eonet-domain-kpis",
    "title": "1. NASA EONET — Domain KPIs & Lifecycle Forecast",
    "editable": True,
    "style": "dark",
    "tags": ["nasa-eonet"],
    "timezone": "utc",
    "schemaVersion": 39,
    "refresh": "",
    "time": {"from": "now-7d", "to": "now"},
    "templating": {"list": []},
    "timepicker": {},
    "links": [],
    "annotations": {
        "list": [{
            "builtIn": 1,
            "datasource": {"type": "grafana", "uid": "-- Grafana --"},
            "enable": True,
            "hide": True,
            "iconColor": "rgba(0, 211, 255, 1)",
            "name": "Annotations & Alerts",
            "type": "dashboard"
        }]
    },
    "panels": [
        # ROW 1: KPI Stat (w=4) + Category Donut (w=7) + Active Summary Table (w=13)
        {
            "id": 1,
            "type": "stat",
            "title": "Tier 2 Open Alerts",
            "description": "Active high-severity hazards (predicted duration > 7 days).",
            "datasource": DS_REF,
            "gridPos": {"x": 0, "y": 0, "w": 4, "h": 7},
            "targets": sql_target(
                "SELECT COUNT(*) AS \"Tier 2 Alerts\" FROM eonet_predictions WHERE status = 'open' AND predicted_severity = 2;"
            ),
            "options": {
                "colorMode": "background",
                "graphMode": "none",
                "justifyMode": "center",
                "textMode": "value"
            },
            "fieldConfig": {
                "defaults": {
                    "thresholds": {
                        "mode": "absolute",
                        "steps": [
                            {"color": "green", "value": None},
                            {"color": "orange", "value": 1},
                            {"color": "red", "value": 10}
                        ]
                    }
                },
                "overrides": []
            }
        },
        {
            "id": 4,
            "type": "piechart",
            "title": "Active Hazards by Category",
            "datasource": DS_REF,
            "gridPos": {"x": 4, "y": 0, "w": 7, "h": 7},
            "targets": sql_target("""
                SELECT category_id AS "Category", COUNT(DISTINCT event_id) AS "Active Events"
                FROM eonet_events_stream
                WHERE status = 'open'
                GROUP BY category_id
                ORDER BY "Active Events" DESC;
            """),
            "transformations": [
                {
                    "id": "partitionByValues",
                    "options": {"fields": ["Category"], "keepFields": False}
                }
            ],
            "options": {
                "pieType": "donut",
                "displayLabels": ["percent"],
                "legend": {
                    "displayMode": "list",
                    "placement": "right",
                    "showLegend": True,
                    "values": ["value", "percent"]
                },
                "tooltip": {"mode": "single", "sort": "none"}
            },
            "fieldConfig": {
                "defaults": {},
                "overrides": [
                    {
                        "matcher": {"id": "byName", "options": "wildfires"},
                        "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": "#FF9830"}}]
                    },
                    {
                        "matcher": {"id": "byName", "options": "seaLakeIce"},
                        "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": "#5794F2"}}]
                    },
                    {
                        "matcher": {"id": "byName", "options": "severeStorms"},
                        "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": "#B877D9"}}]
                    },
                    {
                        "matcher": {"id": "byName", "options": "volcanoes"},
                        "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": "#F2495C"}}]
                    },
                    {
                        "matcher": {"id": "byName", "options": "floods"},
                        "properties": [{"id": "color", "value": {"mode": "fixed", "fixedColor": "#37872D"}}]
                    }
                ]
            }
        },
        {
            "id": 2,
            "type": "table",
            "title": "Active Hazards, Remaining Duration & Peak Weather",
            "datasource": DS_REF,
            "gridPos": {"x": 11, "y": 0, "w": 13, "h": 7},
            "targets": sql_target("""
                SELECT p.category_id AS "Category",
                  COUNT(DISTINCT p.event_id) AS "Open",
                  ROUND(AVG(GREATEST(1.0, p.predicted_duration_hr - EXTRACT(EPOCH FROM (NOW() - e.first_seen_utc))/3600.0))::numeric, 1) AS "Avg Rem. (hr)",
                  ROUND(MAX(e.temp_2m_c)::numeric, 1) AS "Max Temp (°C)",
                  ROUND(MAX(e.wind_10m_ms)::numeric, 1) AS "Max Wind (m/s)",
                  ROUND(MAX(e.precip_mm_day)::numeric, 1) AS "Max Precip (mm)"
                FROM eonet_predictions p
                JOIN eonet_events_stream e ON p.event_id = e.event_id
                WHERE p.status = 'open'
                GROUP BY p.category_id
                ORDER BY "Open" DESC;
            """),
            "options": {"showHeader": True, "cellHeight": "sm"},
            "fieldConfig": {
                "defaults": {"custom": {"align": "auto"}},
                "overrides": [
                    {
                        "matcher": {"id": "byName", "options": "Category"},
                        "properties": [
                            {"id": "custom.cellOptions", "value": {"type": "color-text"}},
                            {"id": "mappings", "value": [
                                {"type": "value", "options": {"wildfires": {"color": "#FF9830", "index": 0}}},
                                {"type": "value", "options": {"seaLakeIce": {"color": "#5794F2", "index": 1}}},
                                {"type": "value", "options": {"severeStorms": {"color": "#B877D9", "index": 2}}}
                            ]}
                        ]
                    }
                ]
            }
        },

        # ROW 2: Global Hazard Map with Intensity & Severity (w=24, h=11)
        {
            "id": 5,
            "type": "geomap",
            "title": "Global Hazard Map — Predicted Severity Tier & Weather Intensity",
            "description": "Marker color indicates Predicted Severity (0=Low, 1=Moderate, 2=High); marker size reflects composite weather & duration intensity.",
            "datasource": DS_REF,
            "gridPos": {"x": 0, "y": 7, "w": 24, "h": 11},
            "targets": sql_target(f"""
                WITH latest_pos AS (
                  SELECT DISTINCT ON (event_id)
                    event_id,
                    title,
                    category_id,
                    status,
                    {lat_col}::double precision AS latitude,
                    {lon_col}::double precision AS longitude,
                    COALESCE(temp_2m_c, 0) AS temp_c,
                    COALESCE(wind_10m_ms, 0) AS wind_ms,
                    COALESCE(precip_mm_day, 0) AS precip_mm
                  FROM eonet_events_stream
                  WHERE {lat_col} IS NOT NULL AND {lon_col} IS NOT NULL
                  ORDER BY event_id, ingested_at_utc DESC
                )
                SELECT
                  l.event_id AS "Event ID",
                  l.title AS "Hazard Title",
                  l.category_id AS "Category",
                  UPPER(l.status) AS "Status",
                  l.latitude,
                  l.longitude,
                  p.predicted_severity AS "Severity Tier",
                  ROUND((p.predicted_severity * 10.0 + LEAST(l.wind_ms, 30.0) / 3.0 + GREATEST(l.temp_c, 0.0) / 10.0)::numeric, 1) AS "Intensity Index",
                  ROUND(p.predicted_duration_hr::numeric, 1) AS "Pred. Duration (hr)",
                  ROUND(l.temp_c::numeric, 1) AS "Temp (°C)",
                  ROUND(l.wind_ms::numeric, 1) AS "Wind (m/s)"
                FROM latest_pos l
                JOIN eonet_predictions p ON l.event_id = p.event_id
                WHERE l.status = 'open'
                ORDER BY p.predicted_severity DESC, "Intensity Index" DESC;
            """),
            "options": {
                "view": {"id": "zero", "lat": 15, "lon": 0, "zoom": 2},
                "controls": {
                    "showZoom": True,
                    "mouseWheelZoom": True,
                    "showAttribution": False,
                    "showScale": True,
                    "showMeasure": False,
                    "showDebug": False
                },
                "basemap": {
                    "type": "carto",
                    "name": "Dark Matter",
                    "config": {"theme": "dark", "showLabels": True}
                },
                "layers": [
                    {
                        "type": "markers",
                        "name": "Active Hazard Severity",
                        "location": {
                            "mode": "coords",
                            "latitude": "latitude",
                            "longitude": "longitude"
                        },
                        "config": {
                            "style": {
                                "size": {
                                    "field": "Intensity Index",
                                    "fixed": 8,
                                    "min": 6,
                                    "max": 22
                                },
                                "color": {
                                    "field": "Severity Tier",
                                    "fixed": "#FF9830"
                                },
                                "opacity": 0.85,
                                "strokeWidth": 1.5,
                                "strokeColor": "#FFFFFF",
                                "symbol": {"mode": "fixed", "fixed": "img/icons/marker/circle.svg"}
                            },
                            "showLegend": True
                        },
                        "tooltip": True
                    }
                ],
                "tooltip": {"mode": "details"}
            },
            "fieldConfig": {
                "defaults": {},
                "overrides": [
                    {
                        "matcher": {"id": "byName", "options": "Severity Tier"},
                        "properties": [
                            {
                                "id": "thresholds",
                                "value": {
                                    "mode": "absolute",
                                    "steps": [
                                        {"color": "#73BF69", "value": None},
                                        {"color": "#FF9830", "value": 1},
                                        {"color": "#F2495C", "value": 2}
                                    ]
                                }
                            },
                            {
                                "id": "mappings",
                                "value": [
                                    {"type": "value", "options": {"0": {"text": "0 — Low", "color": "#73BF69", "index": 0}}},
                                    {"type": "value", "options": {"1": {"text": "1 — Moderate", "color": "#FF9830", "index": 1}}},
                                    {"type": "value", "options": {"2": {"text": "2 — High (Tier 2)", "color": "#F2495C", "index": 2}}}
                                ]
                            }
                        ]
                    }
                ]
            }
        },

        # ROW 3: Styled Event Lifecycle Forecast Table (w=24, h=12)
        {
            "id": 3,
            "type": "table",
            "title": "Event Lifecycle Forecast: Open Date, Predicted Close vs. Actual Close",
            "description": "Compares model predicted close timestamp against actual observed close timestamp.",
            "datasource": DS_REF,
            "gridPos": {"x": 0, "y": 18, "w": 24, "h": 12},
            "targets": sql_target("""
                WITH lifecycle AS (
                  SELECT event_id,
                    MAX(title) AS title,
                    MAX(category_id) AS category_id,
                    (ARRAY_AGG(status ORDER BY ingested_at_utc DESC))[1] AS current_status,
                    MIN(first_seen_utc) AS opened_utc,
                    MAX(closed_time_utc) AS actual_close_utc
                  FROM eonet_events_stream
                  GROUP BY event_id
                )
                SELECT
                  l.event_id AS "Event ID",
                  l.title AS "Hazard Title",
                  l.category_id AS "Category",
                  UPPER(l.current_status) AS "Status",
                  l.opened_utc AS "Opened (UTC)",
                  ROUND(p.predicted_duration_hr::numeric, 1) AS "Pred. Duration (hr)",
                  (l.opened_utc + (p.predicted_duration_hr * INTERVAL '1 hour')) AS "Predicted Close (UTC)",
                  l.actual_close_utc AS "Actual Close (UTC)",
                  CASE
                    WHEN l.actual_close_utc IS NOT NULL THEN
                      ROUND((EXTRACT(EPOCH FROM (l.actual_close_utc - (l.opened_utc + (p.predicted_duration_hr * INTERVAL '1 hour')))) / 3600.0)::numeric, 2)
                    ELSE NULL
                  END AS "Error (hr)"
                FROM lifecycle l
                JOIN eonet_predictions p ON l.event_id = p.event_id
                ORDER BY CASE WHEN l.current_status = 'open' THEN 0 ELSE 1 END, l.opened_utc DESC
                LIMIT 100;
            """),
            "options": {
                "showHeader": True,
                "cellHeight": "sm",
                "enablePagination": True,
                "footer": {"show": False, "countRows": False, "reducer": ["sum"], "fields": ""}
            },
            "fieldConfig": {
                "defaults": {
                    "custom": {
                        "align": "auto",
                        "cellOptions": {"type": "auto"},
                        "inspect": False,
                        "filterable": True
                    },
                    "mappings": [
                        {"type": "special", "options": {"match": "null", "result": {"text": "-"}}}
                    ]
                },
                "overrides": [
                    {
                        "matcher": {"id": "byName", "options": "Event ID"},
                        "properties": [{"id": "custom.width", "value": 125}]
                    },
                    {
                        "matcher": {"id": "byName", "options": "Hazard Title"},
                        "properties": [
                            {"id": "custom.width", "value": 240},
                            {"id": "custom.cellOptions", "value": {"type": "auto", "wrapText": True}}
                        ]
                    },
                    {
                        "matcher": {"id": "byName", "options": "Category"},
                        "properties": [
                            {"id": "custom.width", "value": 135},
                            {"id": "custom.cellOptions", "value": {"type": "color-text"}},
                            {"id": "mappings", "value": [
                                {"type": "value", "options": {"wildfires": {"color": "#FF9830", "index": 0}}},
                                {"type": "value", "options": {"severeStorms": {"color": "#E0E6ED", "index": 1}}},
                                {"type": "value", "options": {"seaLakeIce": {"color": "#5794F2", "index": 2}}},
                                {"type": "value", "options": {"volcanoes": {"color": "#F2495C", "index": 3}}},
                                {"type": "value", "options": {"floods": {"color": "#73BF69", "index": 4}}}
                            ]}
                        ]
                    },
                    {
                        "matcher": {"id": "byName", "options": "Status"},
                        "properties": [
                            {"id": "custom.width", "value": 100},
                            {"id": "custom.cellOptions", "value": {"type": "pill"}},
                            {"id": "mappings", "value": [
                                {"type": "value", "options": {"OPEN": {"color": "green", "index": 0}}},
                                {"type": "value", "options": {"CLOSED": {"color": "blue", "index": 1}}}
                            ]}
                        ]
                    },
                    {
                        "matcher": {"id": "byName", "options": "Opened (UTC)"},
                        "properties": [
                            {"id": "custom.width", "value": 165},
                            {"id": "unit", "value": "time:YYYY-MM-DD HH:mm"}
                        ]
                    },
                    {
                        "matcher": {"id": "byName", "options": "Pred. Duration (hr)"},
                        "properties": [
                            {"id": "custom.width", "value": 145},
                            {"id": "custom.align", "value": "right"},
                            {"id": "decimals", "value": 1}
                        ]
                    },
                    {
                        "matcher": {"id": "byName", "options": "Predicted Close (UTC)"},
                        "properties": [
                            {"id": "custom.width", "value": 175},
                            {"id": "unit", "value": "time:YYYY-MM-DD HH:mm"}
                        ]
                    },
                    {
                        "matcher": {"id": "byName", "options": "Actual Close (UTC)"},
                        "properties": [
                            {"id": "custom.width", "value": 165},
                            {"id": "unit", "value": "time:YYYY-MM-DD HH:mm"},
                            {"id": "mappings", "value": [{"type": "special", "options": {"match": "null", "result": {"text": "-"}}}]}
                        ]
                    },
                    {
                        "matcher": {"id": "byName", "options": "Error (hr)"},
                        "properties": [
                            {"id": "custom.width", "value": 110},
                            {"id": "custom.align", "value": "right"},
                            {"id": "decimals", "value": 2},
                            {"id": "custom.cellOptions", "value": {"type": "color-text"}},
                            {"id": "thresholds", "value": {
                                "mode": "absolute",
                                "steps": [
                                    {"color": "green", "value": None},
                                    {"color": "text", "value": 0},
                                    {"color": "red", "value": 0.01}
                                ]
                            }},
                            {"id": "mappings", "value": [{"type": "special", "options": {"match": "null", "result": {"text": "-"}}}]}
                        ]
                    }
                ]
            }
        }
    ]
}

with open("setup/grafana/eonet-domain-kpis.json", "w", encoding="utf-8") as f:
    json.dump(dashboard, f, indent=2)

req_post = urllib.request.Request(
    f"{GRAFANA_URL}/api/dashboards/db",
    data=json.dumps({"dashboard": dashboard, "overwrite": True}).encode("utf-8"),
    headers=HEADERS,
    method="POST"
)
with urllib.request.urlopen(req_post) as resp:
    print("Deployed:", resp.read().decode("utf-8"))
