seen_record_ids: set[str] = set()
_seen_loaded = False
#!/home/ubuntu/Bigdata-NASA-Eonet-Pipeline/venv/bin/python
import argparse
import os
import re
import subprocess
import time
import json
import logging
from datetime import datetime, timezone
import requests
from dotenv import load_dotenv
from kafka import KafkaProducer

load_dotenv()

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(message)s",
    datefmt="%Y-%m-%dT%H:%M:%SZ",
)
logger = logging.getLogger("eonet-producer")

BOOTSTRAP_SERVERS = os.getenv("KAFKA_BOOTSTRAP_SERVERS", "master:9092")
TOPIC = os.getenv("KAFKA_TOPIC", "nasa-eonet-raw")
POLL_INTERVAL = int(os.getenv("POLL_INTERVAL_SECONDS", "60"))
REPLAY_DAYS = int(os.getenv("REPLAY_HISTORICAL_DAYS", "30"))
RECONCILE_EVERY_N_CYCLES = int(os.getenv("RECONCILE_EVERY_N_CYCLES", "5"))

TS_HOST = os.getenv("TIMESCALE_HOST", "worker")
TS_DB = os.getenv("TIMESCALE_DB", "eonet_db")
TS_USER = os.getenv("TIMESCALE_USER", "eonet_user")
TS_PASS = os.getenv("PGPASSWORD", os.getenv("TIMESCALE_PASSWORD", "eonet_pass"))

EONET_URL = "https://eonet.gsfc.nasa.gov/api/v3/events"
POWER_URL = "https://power.larc.nasa.gov/api/temporal/daily/point"

SAFE_ID_RE = re.compile(r"^[A-Za-z0-9_-]+$")
SAFE_TS_RE = re.compile(r"^\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}(?:\.\d+)?Z$")

# Caches to prevent duplicate messages and respect API rate limits

def load_existing_record_ids() -> set:
    """Pre-populate seen_record_ids from TimescaleDB so CLI --once and restarts never re-publish unchanged rows."""
    try:
        out = run_psql("SELECT record_id FROM eonet_events_stream WHERE record_id IS NOT NULL;")
        ids = {line.strip() for line in out.splitlines() if line.strip()}
        logger.info("Pre-loaded %d existing record_ids from TimescaleDB for idempotent deduplication.", len(ids))
        return ids
    except Exception as exc:
        logger.warning("Could not pre-load record_ids from TimescaleDB (%s); falling back to empty set.", exc)
        return set()

    seen_record_ids = load_existing_record_ids()
weather_cache = {}


def normalize_utc(iso_str: str | None) -> str | None:
    if not iso_str:
        return None
    dt = datetime.fromisoformat(iso_str.replace("Z", "+00:00")).astimezone(timezone.utc)
    return dt.strftime("%Y-%m-%dT%H:%M:%SZ")


def run_remote_psql(sql: str) -> str:
    env = {**os.environ, "PGPASSWORD": TS_PASS}
    res = subprocess.run(
        ["psql", "-h", TS_HOST, "-U", TS_USER, "-At", "-F", "|", "-v", "ON_ERROR_STOP=1", "-d", TS_DB],
        input=sql,
        text=True,
        capture_output=True,
        env=env,
    )
    if res.returncode != 0:
        raise RuntimeError(f"psql failed (rc={res.returncode}): {res.stderr.strip()}")
    return res.stdout.strip()


def fetch_nasa_power(lat: float, lon: float, event_time_utc: str) -> dict:
    """Query NASA POWER daily point weather with 0.5-degree spatial + date caching."""
    date_key = event_time_utc[:10].replace("-", "")  # YYYYMMDD
    cache_key = (round(lat * 2) / 2, round(lon * 2) / 2, date_key)
    if cache_key in weather_cache:
        return weather_cache[cache_key]

    default_weather = {
        "temp_2m_c": None,
        "humidity_2m_pct": None,
        "wind_10m_ms": None,
        "precip_mm_day": None,
    }
    params = {
        "parameters": "T2M,RH2M,WS10M,PRECTOTCORR",
        "community": "AG",
        "longitude": round(lon, 4),
        "latitude": round(lat, 4),
        "start": date_key,
        "end": date_key,
        "format": "JSON",
        "time-standard": "UTC",
    }
    try:
        resp = requests.get(POWER_URL, params=params, timeout=12)
        if resp.status_code == 200:
            p = resp.json().get("properties", {}).get("parameter", {})

            def clean(val):
                return None if val is None or val <= -900 else float(val)

            result = {
                "temp_2m_c": clean(p.get("T2M", {}).get(date_key)),
                "humidity_2m_pct": clean(p.get("RH2M", {}).get(date_key)),
                "wind_10m_ms": clean(p.get("WS10M", {}).get(date_key)),
                "precip_mm_day": clean(p.get("PRECTOTCORR", {}).get(date_key)),
            }
            weather_cache[cache_key] = result
            return result
    except Exception as exc:
        logger.warning(f"NASA POWER lookup skipped for {cache_key}: {exc}")

    weather_cache[cache_key] = default_weather
    return default_weather


def create_producer() -> KafkaProducer:
    while True:
        try:
            producer = KafkaProducer(
                bootstrap_servers=BOOTSTRAP_SERVERS.split(","),
                key_serializer=lambda k: k.encode("utf-8"),
                value_serializer=lambda v: json.dumps(v).encode("utf-8"),
                acks="all",
                retries=5,
            )
            logger.info(f"Connected to Kafka at {BOOTSTRAP_SERVERS}")
            return producer
        except Exception as exc:
            logger.error(f"Kafka unavailable ({exc}); retrying in 5s...")
            time.sleep(5)


def build_event_payloads(ev: dict, deduplicate: bool = True) -> list[dict]:
    event_id = ev.get("id")
    title = ev.get("title", "Unknown")
    categories = ev.get("categories", [])
    category_id = categories[0]["id"] if categories else "unknown"
    sources = ev.get("sources", [])
    source_id = sources[0]["id"] if sources else None
    closed_utc = normalize_utc(ev.get("closed"))
    ev_status = "closed" if closed_utc else "open"

    geometries = ev.get("geometry", [])
    if not event_id or not geometries:
        return []

    # Sort geometries chronologically to find first_seen_utc
    valid_geos = [g for g in geometries if g.get("date") and g.get("coordinates")]
    if not valid_geos:
        return []
    valid_geos.sort(key=lambda g: g["date"])
    first_seen_utc = normalize_utc(valid_geos[0]["date"])

    payloads = []
    for geo in valid_geos:
        event_time_utc = normalize_utc(geo["date"])
        record_id = f"{event_id}_{event_time_utc}"
        if deduplicate and record_id in seen_record_ids:
            continue

        coords = geo["coordinates"]
        # Handle Point [lon, lat] or Polygon [[ [lon, lat], ... ]]
        if isinstance(coords[0], (int, float)):
            lon, lat = float(coords[0]), float(coords[1])
        else:
            lon, lat = float(coords[0][0][0]), float(coords[0][0][1])

        weather = fetch_nasa_power(lat, lon, event_time_utc)
        ingested_at_utc = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")

        payload = {
            "schema_version": "1.0",
            "record_id": record_id,
            "event_id": event_id,
            "title": title,
            "category_id": category_id,
            "source_id": source_id,
            "status": ev_status,
            "event_time_utc": event_time_utc,
            "first_seen_utc": first_seen_utc,
            "closed_time_utc": closed_utc,
            "ingested_at_utc": ingested_at_utc,
            "longitude": lon,
            "latitude": lat,
            "magnitude_value": float(geo["magnitudeValue"]) if geo.get("magnitudeValue") is not None else None,
            "magnitude_unit": geo.get("magnitudeUnit"),
            **weather,
        }
        payloads.append(payload)

    return payloads


def _ensure_seen_record_ids_loaded() -> None:
    global _seen_loaded
    if _seen_loaded:
        return
    _seen_loaded = True

    host = os.getenv("PGHOST") or os.getenv("TIMESCALE_HOST") or "worker"
    port = int(os.getenv("PGPORT") or os.getenv("TIMESCALE_PORT") or "5432")
    dbname = os.getenv("PGDATABASE") or os.getenv("TIMESCALE_DB") or "eonet_db"
    user = os.getenv("PGUSER") or os.getenv("TIMESCALE_USER") or "eonet_user"
    password = os.getenv("PGPASSWORD") or os.getenv("TIMESCALE_PASSWORD") or "eonet_pass"

    try:
        import psycopg2
        conn = psycopg2.connect(host=host, port=port, dbname=dbname, user=user, password=password, connect_timeout=5)
        try:
            with conn.cursor() as cur:
                cur.execute("SELECT record_id FROM eonet_events_stream WHERE record_id IS NOT NULL;")
                ids = {str(row[0]).strip() for row in cur.fetchall() if row and row[0]}
        finally:
            conn.close()
        seen_record_ids.update(ids)
        logger.info("Pre-loaded %d existing record_ids from TimescaleDB for idempotent deduplication.", len(ids))
    except Exception as exc:
        logger.warning("Could not pre-load record_ids from TimescaleDB (%s); using in-memory set.", exc)


def poll_and_publish(
    producer: KafkaProducer | None,
    status: str = "open",
    days: int | None = None,
    limit: int = 200,
    dry_run: bool = False,
) -> int:
    _ensure_seen_record_ids_loaded()
    params = {"status": status, "limit": limit}
    if days:
        params["days"] = days

    resp = requests.get(EONET_URL, params=params, timeout=20)
    resp.raise_for_status()
    events = resp.json().get("events", [])
    sent_count = 0

    for ev in events:
        payloads = build_event_payloads(ev, deduplicate=not dry_run)
        for payload in payloads:
            if not dry_run and producer is not None:
                producer.send(TOPIC, key=payload["event_id"], value=payload)
                seen_record_ids.add(payload["record_id"])
            sent_count += 1

    if not dry_run and producer is not None:
        producer.flush()
    logger.info(f"Poll status={status}: published {sent_count} new records to '{TOPIC}'.")
    return sent_count


def reconcile_closed_events(
    producer: KafkaProducer | None,
    dry_run: bool = False,
    publish_new_closed: bool = True,
) -> tuple[int, list[tuple[str, str]]]:
    out_open = run_remote_psql("SELECT DISTINCT event_id FROM eonet_predictions WHERE LOWER(status) = 'open';")
    open_ids = {line.strip() for line in out_open.splitlines() if SAFE_ID_RE.match(line.strip())}

    out_closed = run_remote_psql("SELECT DISTINCT event_id FROM eonet_events_stream WHERE closed_time_utc IS NOT NULL;")
    already_closed_ids = {line.strip() for line in out_closed.splitlines() if SAFE_ID_RE.match(line.strip())}

    closed_map = {}
    new_closed_events = []

    for query_params in ({"status": "closed", "days": 7, "limit": 100}, {"status": "closed", "limit": 300}):
        try:
            resp = requests.get(EONET_URL, params=query_params, timeout=20)
            resp.raise_for_status()
            for ev in resp.json().get("events", []):
                eid = ev.get("id", "")
                closed_ts = normalize_utc(ev.get("closed"))
                if not (SAFE_ID_RE.match(eid) and closed_ts and SAFE_TS_RE.match(closed_ts)):
                    continue
                if eid in open_ids:
                    closed_map[eid] = closed_ts
                elif query_params.get("days") == 7 and eid not in already_closed_ids and eid not in closed_map:
                    closed_map[eid] = closed_ts
                    new_closed_events.append(ev)
        except Exception as exc:
            logger.warning(f"Bulk closed fetch warning ({query_params}): {exc}")

    for eid in sorted(open_ids - set(closed_map.keys())):
        try:
            resp = requests.get(f"{EONET_URL}/{eid}", timeout=10)
            if resp.status_code == 404:
                continue
            resp.raise_for_status()
            closed_ts = normalize_utc(resp.json().get("closed"))
            if closed_ts and SAFE_TS_RE.match(closed_ts):
                closed_map[eid] = closed_ts
        except Exception as exc:
            logger.warning(f"Error checking {eid}: {exc}")

    if not closed_map or dry_run:
        return len(open_ids), sorted(closed_map.items())

    new_closed_payloads = []
    for ev in new_closed_events:
        new_closed_payloads.extend(build_event_payloads(ev, deduplicate=False))

    if publish_new_closed and producer is not None and new_closed_payloads:
        for payload in new_closed_payloads:
            producer.send(TOPIC, key=payload["event_id"], value=payload)
            seen_record_ids.add(payload["record_id"])
        producer.flush()

    sql_lines = ["BEGIN;"]
    for p in new_closed_payloads:
        eid = p["event_id"]
        closed_ts = p["closed_time_utc"]
        rec_id = p["record_id"]
        title_sql = (p["title"] or eid).replace("'", "''")
        cat_sql = (p["category_id"] or "unknown").replace("'", "''")
        first_seen = p["first_seen_utc"] or closed_ts
        ev_time = p["event_time_utc"] or closed_ts
        lat = p["latitude"] if p["latitude"] is not None else "NULL"
        lon = p["longitude"] if p["longitude"] is not None else "NULL"
        mag = p["magnitude_value"] if p["magnitude_value"] is not None else "NULL"
        t2m = p["temp_2m_c"] if p["temp_2m_c"] is not None else "NULL"
        rh2m = p["humidity_2m_pct"] if p["humidity_2m_pct"] is not None else "NULL"
        ws10 = p["wind_10m_ms"] if p["wind_10m_ms"] is not None else "NULL"
        prec = p["precip_mm_day"] if p["precip_mm_day"] is not None else "NULL"

        sql_lines.append(
            f"INSERT INTO eonet_events_stream "
            f"(record_id, event_id, title, category_id, status, event_time_utc, first_seen_utc, closed_time_utc, "
            f"latitude, longitude, magnitude_value, temp_2m_c, humidity_2m_pct, wind_10m_ms, precip_mm_day, ingested_at_utc) "
            f"SELECT '{rec_id}', '{eid}', '{title_sql}', '{cat_sql}', 'closed', '{ev_time}'::timestamptz, "
            f"'{first_seen}'::timestamptz, '{closed_ts}'::timestamptz, {lat}, {lon}, {mag}, {t2m}, {rh2m}, {ws10}, {prec}, NOW() "
            f"WHERE NOT EXISTS (SELECT 1 FROM eonet_events_stream WHERE record_id = '{rec_id}');"
        )

    for eid, closed_ts in closed_map.items():
        sql_lines.append(
            f"UPDATE eonet_predictions SET status = 'closed', scored_at_utc = NOW() "
            f"WHERE event_id = '{eid}' AND LOWER(status) <> 'closed';"
        )
        sql_lines.append(
            f"UPDATE eonet_events_stream SET status = 'closed', closed_time_utc = '{closed_ts}'::timestamptz "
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
    print("\n=== Realized Duration vs. Model Predictions (v1 Champion vs. v2 Shadow vs. v3 XGBoost) ===")
    for line in rows.splitlines():
        eid, cat, title, opened, closed, actual, v1, v2, v3 = line.split("|")
        winner = "Pending ML Score (Step 3)"
        if actual:
            act = float(actual)
            errs = {
                k: abs(act - float(val))
                for k, val in [("v1 (Champion)", v1), ("v2 (Shadow)", v2), ("v3 (XGBoost)", v3)]
                if val
            }
            if errs:
                winner = f"{min(errs, key=errs.get)} Best"
        print(
            f"  {eid} [{cat}] {title[:42]}\n"
            f"    Opened: {opened} | Closed: {closed} | Actual: {actual}h\n"
            f"    v1 (Champ): {v1 or 'N/A'}h | v2: {v2 or 'N/A'}h | v3 (XGB): {v3 or 'N/A'}h -> {winner}"
        )


def main():
    parser = argparse.ArgumentParser(description="Unified NASA EONET + NASA POWER Kafka Producer & Closure Reconciler")
    parser.add_argument("--once", action="store_true", help="Run a single poll + closure reconciliation cycle and exit")
    parser.add_argument("--dry-run", action="store_true", help="Check EONET API without writing to Kafka or TimescaleDB")
    parser.add_argument("--reconcile-only", action="store_true", help="Skip open-event Kafka publish; only sync closures")
    parser.add_argument("--no-replay", action="store_true", help="Skip initial historical closed replay in daemon mode")
    args = parser.parse_args()

    producer = None if args.dry_run else create_producer()

    if args.once or args.dry_run or args.reconcile_only:
        now = datetime.now(timezone.utc).strftime("%Y-%m-%dT%H:%M:%SZ")
        sent_count = 0 if args.reconcile_only else poll_and_publish(producer, status="open", limit=200, dry_run=args.dry_run)
        checked_count, synced = reconcile_closed_events(
            producer, dry_run=args.dry_run, publish_new_closed=not args.reconcile_only
        )
        prefix = "[DRY-RUN] " if args.dry_run else ""
        print(
            f"{prefix}[{now}] Published {sent_count} enriched open records to Kafka '{TOPIC}' | "
            f"Checked {checked_count} tracked open events | Synced {len(synced)} newly closed events."
        )
        for eid, ts in synced[:15]:
            print(f"  -> {eid} closed at {ts}")
        if len(synced) > 15:
            print(f"  ... and {len(synced) - 15} more closed events.")
        if synced and not args.dry_run:
            print_comparison_report([eid for eid, _ in synced[:15]])
        if producer:
            producer.close()
        return

    backoff = 5
    cycle = 0

    # One-time historical replay on startup so Kafka & HDFS immediately have rich training data
    if not args.no_replay:
        try:
            logger.info(f"Running initial historical replay (last {REPLAY_DAYS} days closed events)...")
            poll_and_publish(producer, status="closed", days=REPLAY_DAYS, limit=300)
        except Exception as exc:
            logger.warning(f"Initial historical replay warning: {exc}")

    # Continuous live polling + periodic closure reconciliation loop
    while True:
        try:
            poll_and_publish(producer, status="open", limit=200)
            if cycle % RECONCILE_EVERY_N_CYCLES == 0:
                checked, synced = reconcile_closed_events(producer, dry_run=False, publish_new_closed=True)
                logger.info(f"Closure reconcile: checked {checked} tracked open events | synced {len(synced)} closures.")
            cycle += 1
            backoff = 5
            time.sleep(POLL_INTERVAL)
        except Exception as exc:
            logger.error(f"Polling error: {exc}. Backing off for {backoff}s...")
            time.sleep(backoff)
            backoff = min(backoff * 2, 300)


if __name__ == "__main__":
    main()
