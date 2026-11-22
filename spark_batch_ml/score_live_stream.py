import argparse
import os
import subprocess
from datetime import datetime, timezone
import psycopg2
from psycopg2.extras import execute_values
from dotenv import load_dotenv
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import PipelineModel

load_dotenv()

TS_HOST = os.getenv("TIMESCALE_HOST", "worker")
TS_PORT = int(os.getenv("TIMESCALE_PORT", "5432"))
TS_DB = os.getenv("TIMESCALE_DB", "eonet_db")
TS_USER = os.getenv("TIMESCALE_USER", "eonet_user")
TS_PASSWORD = os.getenv("TIMESCALE_PASSWORD", "eonet_pass")


def upsert_predictions(rows: list, model_version: str, update_live_table: bool = True) -> None:
    if not rows:
        return
    # Deduplicate by event_id within the batch
    rows = list({r[0]: r for r in rows}.values())

    sql_live = """
        INSERT INTO eonet_predictions (
            event_id, category_id, status,
            predicted_duration_hr, predicted_severity, severity_label, scored_at_utc
        ) VALUES %s
        ON CONFLICT (event_id) DO UPDATE SET
            category_id = EXCLUDED.category_id,
            status = EXCLUDED.status,
            predicted_duration_hr = EXCLUDED.predicted_duration_hr,
            predicted_severity = EXCLUDED.predicted_severity,
            severity_label = EXCLUDED.severity_label,
            scored_at_utc = EXCLUDED.scored_at_utc;
    """
    history_rows = [(r[0], model_version, r[3], r[4], r[6]) for r in rows]
    sql_history = """
        INSERT INTO eonet_prediction_history (
            event_id, model_version, predicted_duration_hr, predicted_severity, scored_at_utc
        ) VALUES %s
        ON CONFLICT (event_id, model_version) DO UPDATE SET
            predicted_duration_hr = EXCLUDED.predicted_duration_hr,
            predicted_severity = EXCLUDED.predicted_severity,
            scored_at_utc = EXCLUDED.scored_at_utc;
    """
    conn = psycopg2.connect(
        host=TS_HOST, port=TS_PORT, dbname=TS_DB, user=TS_USER, password=TS_PASSWORD
    )
    try:
        with conn.cursor() as cur:
            if update_live_table:
                execute_values(cur, sql_live, rows, page_size=1000)
            execute_values(cur, sql_history, history_rows, page_size=1000)
        conn.commit()
        print(f"Upserted {len(rows)} rows into eonet_prediction_history (version={model_version}, live={update_live_table}).")
    finally:
        conn.close()


def _list_gz_parquet_files(hdfs_dir: str) -> list[str]:
    proc = subprocess.run(
        ["hdfs", "dfs", "-ls", "-R", hdfs_dir],
        capture_output=True,
        text=True,
        check=False,
    )
    files = []
    for line in proc.stdout.splitlines():
        parts = line.split()
        if parts and parts[-1].endswith(".gz.parquet"):
            p = parts[-1]
            if not p.startswith("hdfs://"):
                p = f"hdfs://master:9000{p}"
            files.append(p)
    return files


def _load_timescaledb_stream_df(spark, target_schema):
    conn = psycopg2.connect(
        host=TS_HOST, port=TS_PORT, dbname=TS_DB, user=TS_USER, password=TS_PASSWORD
    )
    try:
        with conn.cursor() as cur:
            cur.execute("""
                SELECT
                    event_id,
                    MAX(NULLIF(BTRIM(category_id), '')) AS category_id,
                    COALESCE(MAX(LOWER(status)) FILTER (WHERE LOWER(status) = 'closed'), MAX(LOWER(status)), 'open') AS status,
                    MIN(first_seen_utc) AS first_seen_utc,
                    AVG(latitude) AS latitude,
                    AVG(longitude) AS longitude,
                    MAX(magnitude_value) AS magnitude_value,
                    AVG(temp_2m_c) AS temp_2m_c,
                    AVG(humidity_2m_pct) AS humidity_2m_pct,
                    AVG(wind_10m_ms) AS wind_10m_ms,
                    AVG(precip_mm_day) AS precip_mm_day
                FROM eonet_events_stream
                GROUP BY event_id
            """)
            rows = cur.fetchall()
            cols = [d[0] for d in cur.description]
    finally:
        conn.close()
    if not rows:
        return None
    ts_df = spark.createDataFrame(rows, schema=cols)
    for col_name, field in [(f.name, f.dataType) for f in target_schema.fields]:
        if col_name in ts_df.columns and str(ts_df.schema[col_name].dataType) != str(field):
            ts_df = ts_df.withColumn(col_name, F.col(col_name).cast(field))
    return ts_df


def _score_with_model(model_path: str, events_df, now_utc):
    model = PipelineModel.load(model_path)
    scored = (
        model.transform(events_df)
        .withColumn("predicted_duration_hr", F.greatest(F.lit(1.0), F.round(F.col("prediction"), 2)))
        .withColumn(
            "predicted_severity",
            F.when(F.col("predicted_duration_hr") < 48.0, F.lit(0))
            .when(F.col("predicted_duration_hr") <= 168.0, F.lit(1))
            .otherwise(F.lit(2)),
        )
        .withColumn(
            "severity_label",
            F.when(F.col("predicted_severity") == 0, F.lit("Low"))
            .when(F.col("predicted_severity") == 1, F.lit("Moderate"))
            .otherwise(F.lit("High")),
        )
        .withColumn("scored_at_utc", F.lit(now_utc))
    )
    rows = [
        (
            r.event_id, r.category_id, r.status,
            float(r.predicted_duration_hr), int(r.predicted_severity),
            r.severity_label, r.scored_at_utc
        )
        for r in scored.select(
            "event_id", "category_id", "status",
            "predicted_duration_hr", "predicted_severity", "severity_label", "scored_at_utc"
        ).collect()
    ]
    return scored, rows


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--champion", type=str, default="v2", choices=["v1", "v2", "v3"], help="Active model written to eonet_predictions")
    parser.add_argument("--log-deploy", action="store_true", help="Log DEPLOYMENT annotation to Grafana")
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("NASA-EONET-Shadow-Scoring-v1-v2")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    df_hist = spark.read.parquet("hdfs://master:9000/datalake/silver/eonet")
    gz_files = _list_gz_parquet_files("/datalake/cleaned/eonet")
    if gz_files:
        df_live = spark.read.option("mergeSchema", "true").parquet(*gz_files)
        for col_name, field in [(f.name, f.dataType) for f in df_hist.schema.fields]:
            if col_name in df_live.columns and str(df_live.schema[col_name].dataType) != str(field):
                df_live = df_live.withColumn(col_name, F.col(col_name).cast(field))
        df = df_hist.unionByName(df_live, allowMissingColumns=True)
    else:
        df = df_hist

    ts_df = _load_timescaledb_stream_df(spark, df.schema)
    if ts_df is not None:
        df = df.unionByName(ts_df, allowMissingColumns=True)

    events = (
        df.withColumn("category_id", F.nullif(F.trim(F.col("category_id")), F.lit("")))
        .groupBy("event_id")
        .agg(
            F.coalesce(F.max("category_id"), F.lit("wildfires")).alias("category_id"),
            F.last("status", ignorenulls=True).alias("status"),
            F.min("first_seen_utc").alias("start_utc"),
            F.avg("latitude").alias("latitude"),
            F.avg("longitude").alias("longitude"),
            F.max("magnitude_value").alias("magnitude_value"),
            F.avg("temp_2m_c").alias("temp_2m_c"),
            F.avg("humidity_2m_pct").alias("humidity_2m_pct"),
            F.avg("wind_10m_ms").alias("wind_10m_ms"),
            F.avg("precip_mm_day").alias("precip_mm_day"),
        )
        .withColumn("start_month", F.month("start_utc").cast("double"))
        .withColumn("abs_latitude", F.abs(F.col("latitude")))
        .withColumn("has_magnitude", F.when(F.col("magnitude_value").isNotNull(), 1.0).otherwise(0.0))
        .fillna({
            "latitude": 0.0,
            "longitude": 0.0,
            "abs_latitude": 0.0,
            "start_month": 6.0,
            "magnitude_value": 0.0,
            "temp_2m_c": 15.0,
            "humidity_2m_pct": 65.0,
            "wind_10m_ms": 5.0,
            "precip_mm_day": 0.0,
        })
        .cache()
    )

    now_utc = datetime.now(timezone.utc)

    # Shadow-score every event with BOTH v1 and v2 so all future events have full comparison history
    scored_v1, rows_v1 = _score_with_model("hdfs://master:9000/models/eonet/duration_pipeline_v1", events, now_utc)
    scored_v2, rows_v2 = _score_with_model("hdfs://master:9000/models/eonet/duration_pipeline_v2", events, now_utc)
    scored_v3, rows_v3 = _score_with_model("hdfs://master:9000/models/eonet/duration_pipeline_v3", events, now_utc)

    upsert_predictions(rows_v1, "v1", update_live_table=(args.champion == "v1"))
    upsert_predictions(rows_v2, "v2", update_live_table=(args.champion == "v2"))
    upsert_predictions(rows_v3, "v3", update_live_table=(args.champion == "v3"))

    champion_df = {"v1": scored_v1, "v2": scored_v2, "v3": scored_v3}[args.champion]
    champion_df.write.mode("overwrite").parquet("hdfs://master:9000/datalake/curated/eonet_features")

    if args.log_deploy:
        subprocess.run([
            "/home/ubuntu/Bigdata-NASA-Eonet-Pipeline/venv/bin/python",
            "/home/ubuntu/Bigdata-NASA-Eonet-Pipeline/setup/scripts/log_lifecycle_event.py",
            "--type", "DEPLOYMENT",
            "--component", f"Champion-{args.champion}",
            "--title", f"Active Champion: {args.champion} (Shadow Scoring v1+v2+v3)",
            "--details", f"Shadow-scored {len(rows_v1)} events across v1, v2 & v3; production={args.champion}",
            "--tags", f"deployment,{args.champion},champion"
        ], check=False)


if __name__ == "__main__":
    main()
