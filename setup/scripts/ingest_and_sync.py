#!/home/ubuntu/Bigdata-NASA-Eonet-Pipeline/venv/bin/python
"""
Unified EONET Stream Ingestion & Closure Reconciliation:
1. Fetches OPEN events from NASA EONET v3 and publishes them to Kafka
   ('nasa-eonet-raw') for Spark Structured Streaming prediction.
2. Checks previously tracked OPEN events in TimescaleDB (worker:eonet_db)
   against NASA EONET v3 and updates closed_time_utc for closed events.
"""
import json
import re
import subprocess
import urllib.error
import urllib.request
from datetime import datetime, timezone
from kafka import KafkaProducer

KAFKA_BROKER = "192.168.56.20:9092"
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
    data = fetch_json(f"{EONET_BASE}?status=open&limit=200")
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
    res = subprocess.run(
        ["ssh", "-o", "BatchMode=yes", WORKER_HOST, f"sudo -n -u postgres psql -At -F '|' -v ON_ERROR_STOP=1 -d {DB_NAME}"],
        input=sql.encode("utf-8"),
        capture_output=True,
        check=True,
    )
    return res.stdout.decode("utf-8").strip()


def reconcile_closed_events() -> tuple[int, list]:
    out = run_remote_psql("SELECT DISTINCT event_id FROM eonet_predictions WHERE LOWER(status) = 'open';")
    open_ids = {line.strip() for line in out.splitlines() if SAFE_ID_RE.match(line.strip())}
    if not open_ids:
        return 0, []

    closed_map = {}

    # Bulk check the 200 most recently closed events upstream
    try:
        bulk = fetch_json(f"{EONET_BASE}?status=closed&limit=200")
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

    sql_lines = ["BEGIN;"]
    for eid, closed_ts in closed_map.items():
        sql_lines.append(
            f"UPDATE eonet_predictions SET status = 'closed' "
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


def main() -> None:
    now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
    sent_count = ingest_open_events_to_kafka()
    checked_count, synced = reconcile_closed_events()
    print(f"[{now}] Published {sent_count} open events to Kafka '{KAFKA_TOPIC}' | Checked {checked_count} tracked open events | Synced {len(synced)} newly closed events.")
    for eid, ts in synced:
        print(f"  -> {eid} closed at {ts}")


if __name__ == "__main__":
    main()
