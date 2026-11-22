#!/home/ubuntu/Bigdata-NASA-Eonet-Pipeline/venv/bin/python
"""
Unified EONET Stream Ingestion & Closure Reconciliation:
1. Fetches OPEN events and recently CLOSED events (last 7 days) from NASA EONET v3
   and publishes new/updated records to Kafka ('nasa-eonet-raw').
2. Reconciles tracked OPEN events and newly closed hazards in TimescaleDB (worker:eonet_db).
3. Reports realized duration vs. v1 (Baseline), v2 (Champion), and v3 (XGBoost Challenger).
"""
import argparse
import json
import os
import re
import subprocess
import urllib.error
import urllib.request
from datetime import datetime, timezone
from kafka import KafkaProducer

KAFKA_BROKER = "master:9092"
KAFKA_TOPIC = "nasa-eonet-raw"
EONET_BASE = "https://eonet.gsfc.nasa.gov/api/v3/events"

SAFE_ID_RE = re.compile(r"^[A-Za-z0-9_-]+$")
SAFE_TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z$")


def fetch_json(url: str, timeout: int = 15) -> dict:
    req = urllib.request.Request(url, headers={"User-Agent": "EONET-Unified-Sync/1.1"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def run_remote_psql(sql: str) -> str:
    env = {**os.environ, "PGPASSWORD": os.environ.get("PGPASSWORD", "eonet_pass")}
    res = subprocess.run(
        ["psql", "-h", "worker", "-U", "eonet_user", "-At", "-F", "|", "-v", "ON_ERROR_STOP=1", "-d", "eonet_db"],
        input=sql,
        text=True,
        capture_output=True,
        env=env,
        check=True,
    )
    return res.stdout.strip()


def publish_events_to_kafka(events: list[dict]) -> int:
    if not events:
        return 0
    producer = KafkaProducer(
        bootstrap_servers=[KAFKA_BROKER],
        value_serializer=lambda v: json.dumps(v).encode("utf-8"),
        key_serializer=lambda k: k.encode("utf-8") if k else None,
    )
    ingested_ts = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    for ev in events:
        ev["ingested_at_utc"] = ingested_ts
        producer.send(KAFKA_TOPIC, key=ev.get("id"), value=ev)
    producer.flush()
    producer.close()
    return len(events)


def ingest_open_events_to_kafka() -> int:
    data = fetch_json(f"{EONET_BASE}?status=open&limit=500")
    return publish_events_to_kafka(data.get("events", []))


def reconcile_closed_events(dry_run: bool = False, publish_new_closed: bool = True) -> tuple[int, list]:
    out_open = run_remote_psql("SELECT DISTINCT event_id FROM eonet_predictions WHERE LOWER(status) = 'open';")
    open_ids = {line.strip() for line in out_open.splitlines() if SAFE_ID_RE.match(line.strip())}

    out_closed = run_remote_psql("SELECT DISTINCT event_id FROM eonet_events_stream WHERE closed_time_utc IS NOT NULL;")
    already_closed_ids = {line.strip() for line in out_closed.splitlines() if SAFE_ID_RE.match(line.strip())}

    closed_map = {}
    new_closed_payloads = []

    # Bulk fetch closed events from the past 7 days + top 300 recently closed upstream
    for query_url in (f"{EONET_BASE}?status=closed&days=7&limit=100", f"{EONET_BASE}?status=closed&limit=300"):
        try:
            bulk = fetch_json(query_url)
            for ev in bulk.get("events", []):
                eid = ev.get("id", "")
                closed_ts = ev.get("closed")
                if not (SAFE_ID_RE.match(eid) and closed_ts and SAFE_TS_RE.match(closed_ts)):
                    continue
                if eid in open_ids:
                    closed_map[eid] = closed_ts
                elif "days=7" in query_url and eid not in already_closed_ids and eid not in closed_map:
                    closed_map[eid] = closed_ts
                    new_closed_payloads.append(ev)
        except Exception as exc:
            print(f"[WARN] Bulk closed fetch failed ({query_url}): {exc}")

    # Individually verify any remaining tracked open events
    for eid in sorted(open_ids - set(closed_map.keys())):
        try:
            ev = fetch_json(f"{EONET_BASE}/{eid}", timeout=10)
            closed_ts = ev.get("closed")
            if closed_ts and SAFE_TS_RE.match(closed_ts):
                closed_map[eid] = closed_ts
        except urllib.error.HTTPError as exc:
            if exc.code != 404:
                print(f"[WARN] HTTP {exc.code} checking {eid}")
        except Exception as exc:
            print(f"[WARN] Error checking {eid}: {exc}")

    if not closed_map:
        return len(open_ids), []

    if not dry_run:
        if publish_new_closed and new_closed_payloads:
            publish_events_to_kafka(new_closed_payloads)

        sql_lines = ["BEGIN;"]
        for ev in new_closed_payloads:
            eid = ev["id"]
            closed_ts = ev["closed"]
            title_sql = (ev.get("title") or eid).replace("'", "''")
            cats = ev.get("categories") or []
            cat_id = (cats[0].get("id") if cats else "unknown").replace("'", "''")
            geoms = ev.get("geometry") or []
            first_seen = geoms[0].get("date") if (geoms and SAFE_TS_RE.match(geoms[0].get("date", ""))) else closed_ts
            coords = geoms[0].get("coordinates") if geoms else None
            lon = float(coords[0]) if (isinstance(coords, list) and len(coords) >= 2) else "NULL"
            lat = float(coords[1]) if (isinstance(coords, list) and len(coords) >= 2) else "NULL"
            mag = geoms[0].get("magnitudeValue") if geoms else None
            mag_sql = float(mag) if mag is not None else "NULL"
            rec_id = f"{eid}_{closed_ts}"
            sql_lines.append(
                f"INSERT INTO eonet_events_stream (record_id, event_id, title, category_id, status, event_time_utc, first_seen_utc, closed_time_utc, latitude, longitude, magnitude_value, ingested_at_utc) "
                f"SELECT '{rec_id}', '{eid}', '{title_sql}', '{cat_id}', 'closed', '{closed_ts}'::timestamptz, '{first_seen}'::timestamptz, '{closed_ts}'::timestamptz, {lat}, {lon}, {mag_sql}, NOW() "
                f"WHERE NOT EXISTS (SELECT 1 FROM eonet_events_stream WHERE event_id = '{eid}' AND status = 'closed');"
            ) "
                f"VALUES ('{eid}', '{title_sql}', '{cat_id}', 'closed', '{first_seen}'::timestamptz, '{closed_ts}'::timestamptz, {lat}, {lon}, {mag_sql}, NOW()) "
                f"ON CONFLICT (event_id) DO UPDATE SET status = 'closed', closed_time_utc = EXCLUDED.closed_time_utc;"
            )

        for eid, closed_ts in closed_map.items():
            sql_lines.append(
                f"UPDATE eonet_predictions SET status = 'closed', scored_at_utc = NOW() "
                f"WHERE event_id = '{eid}' AND LOWER(status) <> 'closed';"
            )
            sql_lines.append(
                f"UPDATE eonet_events_stream SET status = 'closed', "
                f"closed_time_utc = '{closed_ts}'::timestamptz "
                f"WHERE event_id = '{eid}' AND closed_time_utc IS NULL;"
            )
        sql_lines.append("COMMIT;")
        run_remote_psql("\n".join(sql_lines) + "\n")

    return len(open_ids), sorted(closed_map.items())


def print_comparison_report(event_ids: list[str]) -> None:
    if not event_ids:
        return
    in_clause = ", ".join(f"'{eid}'" for eid in event_ids if SAFE_ID_RE.match(eid))
    query = f"""
    WITH ev AS (
      SELECT
        event_id,
        MAX(NULLIF(BTRIM(title), '')) AS title,
        MAX(NULLIF(BTRIM(category_id), '')) AS category_id,
        MIN(first_seen_utc) AS opened_utc,
        MAX(closed_time_utc) AS closed_utc
      FROM eonet_events_stream
      WHERE event_id IN ({in_clause})
      GROUP BY event_id
    )
    SELECT
      e.event_id,
      COALESCE(e.category_id, p.category_id, 'unknown'),
      COALESCE(e.title, e.event_id),
      e.opened_utc,
      e.closed_utc,
      ROUND(
        CASE
          WHEN e.closed_utc < e.opened_utc AND DATE(e.closed_utc) = DATE(e.opened_utc)
            THEN EXTRACT(EPOCH FROM ((e.closed_utc + INTERVAL '1 day') - e.opened_utc)) / 3600.0
          ELSE GREATEST(EXTRACT(EPOCH FROM (e.closed_utc - e.opened_utc)) / 3600.0, 1.0)
        END::numeric, 1
      ) AS actual_hr,
      COALESCE(ROUND(COALESCE(v1.predicted_duration_hr, p.predicted_duration_hr)::numeric, 1)::text, ''),
      COALESCE(ROUND(v2.predicted_duration_hr::numeric, 1)::text, ''),
      COALESCE(ROUND(v3.predicted_duration_hr::numeric, 1)::text, '')
    FROM ev e
    LEFT JOIN eonet_predictions p ON e.event_id = p.event_id
    LEFT JOIN eonet_prediction_history v1 ON e.event_id = v1.event_id AND v1.model_version = 'v1'
    LEFT JOIN eonet_prediction_history v2 ON e.event_id = v2.event_id AND v2.model_version = 'v2'
    LEFT JOIN eonet_prediction_history v3 ON e.event_id = v3.event_id AND v3.model_version = 'v3'
    ORDER BY e.closed_utc DESC;
    """
    rows = run_remote_psql(query)
    if not rows:
        return
    print("\n=== Realized Duration vs. Model Predictions (v1 vs. v2 Champion vs. v3 XGBoost Challenger) ===")
    for line in rows.splitlines():
        eid, cat, title, opened, closed, actual, v1, v2, v3 = line.split("|")
        winner = "Pending ML Score (Step 3)"
        if actual:
            act = float(actual)
            errs = {k: abs(act - float(val)) for k, val in [("v1", v1), ("v2 (Champion)", v2), ("v3 (XGBoost)", v3)] if val}
            if errs:
                winner = f"{min(errs, key=errs.get)} Best"
        print(
            f"  {eid} [{cat}] {title[:42]}\n"
            f"    Opened: {opened} | Closed: {closed} | Actual: {actual}h\n"
            f"    v1: {v1 or 'N/A'}h | v2 (Champ): {v2 or 'N/A'}h | v3 (XGB): {v3 or 'N/A'}h -> {winner}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest open NASA EONET events and reconcile newly closed hazards")
    parser.add_argument("--dry-run", action="store_true", help="Check EONET API without modifying TimescaleDB or Kafka")
    parser.add_argument("--reconcile-only", action="store_true", help="Skip Kafka open-event publish; only sync closures")
    args = parser.parse_args()

    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    sent_count = 0 if (args.dry_run or args.reconcile_only) else ingest_open_events_to_kafka()
    checked_count, synced = reconcile_closed_events(dry_run=args.dry_run, publish_new_closed=not args.reconcile_only)

    prefix = "[DRY-RUN] " if args.dry_run else ""
    print(f"{prefix}[{now}] Published {sent_count} open events to Kafka '{KAFKA_TOPIC}' | Checked {checked_count} tracked open events | Synced {len(synced)} newly closed events.")
    for eid, ts in synced[:15]:
        print(f"  -> {eid} closed at {ts}")
    if len(synced) > 15:
        print(f"  ... and {len(synced) - 15} more closed events.")

    if synced and not args.dry_run:
        print_comparison_report([eid for eid, _ in synced[:15]])


if __name__ == "__main__":
    main()
