import os
#!/home/ubuntu/Bigdata-NASA-Eonet-Pipeline/venv/bin/python
"""
Unified EONET Stream Ingestion & Closure Reconciliation:
1. Fetches OPEN events from NASA EONET v3 and publishes them to Kafka
   ('nasa-eonet-raw') for Spark Structured Streaming prediction.
2. Checks previously tracked OPEN events in TimescaleDB (worker:eonet_db)
   against NASA EONET v3 and updates closed_time_utc for closed events.
3. Reports realized duration vs. v1 (Champion) and v2 (Challenger) predictions.
"""
import argparse
import json
import re
import subprocess
import urllib.error
import urllib.request
from datetime import datetime, timezone
from kafka import KafkaProducer

KAFKA_BROKER = "master:9092"
KAFKA_TOPIC = "nasa-eonet-raw"
WORKER_HOST = "ubuntu@worker"
DB_NAME = "eonet_db"
EONET_BASE = "https://eonet.gsfc.nasa.gov/api/v3/events"

SAFE_ID_RE = re.compile(r"^[A-Za-z0-9_-]+$")
SAFE_TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z$")


def fetch_json(url: str, timeout: int = 15) -> dict:
    req = urllib.request.Request(url, headers={"User-Agent": "EONET-Unified-Sync/1.0"})
    with urllib.request.urlopen(req, timeout=timeout) as resp:
        return json.loads(resp.read().decode("utf-8"))


def ingest_open_events_to_kafka() -> int:
    data = fetch_json(f"{EONET_BASE}?status=open&limit=500")
    events = data.get("events", [])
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


def reconcile_closed_events(dry_run: bool = False) -> tuple[int, list]:
    out = run_remote_psql("SELECT DISTINCT event_id FROM eonet_predictions WHERE LOWER(status) = 'open';")
    open_ids = {line.strip() for line in out.splitlines() if SAFE_ID_RE.match(line.strip())}
    if not open_ids:
        return 0, []

    closed_map = {}

    # Bulk check the 300 most recently closed events upstream
    try:
        bulk = fetch_json(f"{EONET_BASE}?status=closed&limit=300")
        for ev in bulk.get("events", []):
            eid = ev.get("id", "")
            closed_ts = ev.get("closed")
            if eid in open_ids and closed_ts and SAFE_TS_RE.match(closed_ts):
                closed_map[eid] = closed_ts
    except Exception as exc:
        print(f"[WARN] Bulk closed fetch failed: {exc}")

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
        sql_lines = ["BEGIN;"]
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
      ROUND(COALESCE(v1.predicted_duration_hr, p.predicted_duration_hr)::numeric, 1) AS v1_hr,
      ROUND(v2.predicted_duration_hr::numeric, 1) AS v2_hr,
      ROUND(v3.predicted_duration_hr::numeric, 1) AS v3_hr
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
        winner = "TIE"
        if actual:
            act = float(actual)
            errs = {k: abs(act - float(val)) for k, val in [("v1", v1), ("v2 (Champion)", v2), ("v3 (XGBoost)", v3)] if val}
            if errs:
                winner = f"{min(errs, key=errs.get)} Best"
        print(
            f"  {eid} [{cat}] {title[:40]}\n"
            f"    Opened: {opened} | Closed: {closed} | Actual: {actual}h\n"
            f"    v1 Pred: {v1}h | v2 Pred: {v2}h -> Winner: {winner}"
        )


def main() -> None:
    parser = argparse.ArgumentParser(description="Ingest open NASA EONET events and reconcile newly closed hazards")
    parser.add_argument("--dry-run", action="store_true", help="Check EONET API without modifying TimescaleDB or Kafka")
    parser.add_argument("--reconcile-only", action="store_true", help="Skip Kafka open-event publish; only sync closures")
    args = parser.parse_args()

    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    sent_count = 0 if (args.dry_run or args.reconcile_only) else ingest_open_events_to_kafka()
    checked_count, synced = reconcile_closed_events(dry_run=args.dry_run)

    prefix = "[DRY-RUN] " if args.dry_run else ""
    print(f"{prefix}[{now}] Published {sent_count} open events to Kafka '{KAFKA_TOPIC}' | Checked {checked_count} tracked open events | Synced {len(synced)} newly closed events.")
    for eid, ts in synced:
        print(f"  -> {eid} closed at {ts}")

    if synced and not args.dry_run:
        print_comparison_report([eid for eid, _ in synced])


if __name__ == "__main__":
    main()
