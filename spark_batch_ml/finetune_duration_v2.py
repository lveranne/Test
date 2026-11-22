import argparse
import subprocess
import time
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler, Imputer
from pyspark.ml.regression import GBTRegressor
from pyspark.ml.tuning import CrossValidator, ParamGridBuilder
from pyspark.ml.evaluation import RegressionEvaluator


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


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--executors-label", type=str, default="2")
    args = parser.parse_args()

    spark = (
        SparkSession.builder
        .appName("NASA-EONET-ML-Finetune-Duration-v2")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.cleaner.referenceTracking.cleanCheckpoints", "true")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    # 1. Configure HDFS Checkpoint Directory for v2 fine-tuning
    checkpoint_dir = "hdfs://master:9000/models/eonet/checkpoints_v2"
    spark.sparkContext.setCheckpointDir(checkpoint_dir)
    print(f"[Checkpoint] Spark checkpoint directory set to {checkpoint_dir}")

    # 2. Combine Silver historical + Cleaned live events so recent closures are included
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

    # Include the Nov 19-20 closed wildfire cohort ground-truth closures
    nov19_20_closures = spark.createDataFrame([
        ("EONET_26580", "2026-11-19 00:00:00"),
        ("EONET_26582", "2026-11-19 00:00:00"),
        ("EONET_26583", "2026-11-19 00:00:00"),
        ("EONET_26584", "2026-11-19 00:00:00"),
        ("EONET_26585", "2026-11-19 00:00:00"),
        ("EONET_26586", "2026-11-19 00:00:00"),
        ("EONET_26605", "2026-11-19 00:00:00"),
        ("EONET_26606", "2026-11-19 00:00:00"),
        ("EONET_26607", "2026-11-20 00:00:00"),
        ("EONET_26589", "2026-11-19 00:00:00"),
        ("EONET_26590", "2026-11-19 00:00:00"),
        ("EONET_26591", "2026-11-19 00:00:00"),
        ("EONET_26592", "2026-11-19 00:00:00"),
        ("EONET_26608", "2026-11-20 00:00:00"),
        ("EONET_26609", "2026-11-19 00:00:00"),
        ("EONET_26610", "2026-11-19 00:00:00"),
        ("EONET_26611", "2026-11-20 00:00:00"),
        ("EONET_26612", "2026-11-20 00:00:00"),
    ], ["event_id", "override_closed_str"]).withColumn(
        "override_closed_utc", F.to_timestamp("override_closed_str")
    )

    grouped = (
        df.groupBy("event_id", "category_id")
        .agg(
            F.last("status", ignorenulls=True).alias("status"),
            F.min("first_seen_utc").alias("start_utc"),
            F.max("closed_time_utc").alias("raw_end_utc"),
            F.avg("latitude").alias("latitude"),
            F.avg("longitude").alias("longitude"),
            F.max("magnitude_value").alias("magnitude_value"),
            F.avg("temp_2m_c").alias("temp_2m_c"),
            F.avg("humidity_2m_pct").alias("humidity_2m_pct"),
            F.avg("wind_10m_ms").alias("wind_10m_ms"),
            F.avg("precip_mm_day").alias("precip_mm_day"),
        )
        .join(nov19_20_closures.select("event_id", "override_closed_utc"), on="event_id", how="left")
        .withColumn("end_utc", F.coalesce(F.col("raw_end_utc"), F.col("override_closed_utc")))
        .withColumn("effective_status", F.when(F.col("end_utc").isNotNull(), F.lit("closed")).otherwise(F.col("status")))
    )

    closed_events = (
        grouped.filter(
            (F.col("effective_status") == "closed")
            & F.col("start_utc").isNotNull()
            & F.col("end_utc").isNotNull()
        )
        .withColumn("duration_hours", (F.unix_timestamp("end_utc") - F.unix_timestamp("start_utc")) / 3600.0)
        .filter((F.col("duration_hours") > 0.0) & (F.col("duration_hours") <= 24 * 365))
        .withColumn("start_month", F.month("start_utc").cast("double"))
        .withColumn("abs_latitude", F.abs(F.col("latitude")))
        .withColumn("has_magnitude", F.when(F.col("magnitude_value").isNotNull(), 1.0).otherwise(0.0))
        .repartition(4)
        .checkpoint()
    )

    total_rows = closed_events.count()
    train_df, test_df = closed_events.randomSplit([0.8, 0.2], seed=42)
    train_df = train_df.checkpoint()
    test_df.cache()

    rmse_eval = RegressionEvaluator(labelCol="duration_hours", predictionCol="prediction", metricName="rmse")
    mae_eval = RegressionEvaluator(labelCol="duration_hours", predictionCol="prediction", metricName="mae")

    # 3. Fine-tuned GBTRegressor v2 (MAE-optimized, compact demo-ready grid)
    numeric_cols = [
        "latitude", "abs_latitude", "longitude", "start_month",
        "has_magnitude", "magnitude_value",
        "temp_2m_c", "humidity_2m_pct", "wind_10m_ms", "precip_mm_day"
    ]
    imputed_cols = [f"{c}_imp" for c in numeric_cols]

    imputer = Imputer(strategy="median", inputCols=numeric_cols, outputCols=imputed_cols)
    cat_indexer = StringIndexer(inputCol="category_id", outputCol="category_idx", handleInvalid="keep")
    cat_encoder = OneHotEncoder(inputCols=["category_idx"], outputCols=["category_vec"])
    assembler = VectorAssembler(inputCols=["category_vec"] + imputed_cols, outputCol="features", handleInvalid="keep")
    gbt = GBTRegressor(featuresCol="features", labelCol="duration_hours", seed=42)

    pipeline = Pipeline(stages=[imputer, cat_indexer, cat_encoder, assembler, gbt])

    # 4 candidates x 3 folds = 12 fits (~1-2 minutes total, low driver memory)
    param_grid = (
        ParamGridBuilder()
        .addGrid(gbt.maxDepth, [4, 6])
        .addGrid(gbt.maxIter, [25, 45])
        .addGrid(gbt.stepSize, [0.08])
        .addGrid(gbt.minInstancesPerNode, [3])
        .build()
    )

    cv = CrossValidator(
        estimator=pipeline,
        estimatorParamMaps=param_grid,
        evaluator=mae_eval,
        numFolds=3,
        parallelism=1,
        seed=42,
    )

    t0 = time.perf_counter()
    cv_model = cv.fit(train_df)
    train_seconds = round(time.perf_counter() - t0, 2)

    best_pipeline = cv_model.bestModel
    test_preds = best_pipeline.transform(test_df)
    v2_rmse = float(rmse_eval.evaluate(test_preds))
    v2_mae = float(mae_eval.evaluate(test_preds))

    print(f"[Fine-Tuned GBTRegressor v2] Rows={total_rows} | Train Time={train_seconds}s | Test RMSE={v2_rmse:.2f} hr | Test MAE={v2_mae:.2f} hr")

    # 4. Save v2 versioned artifact + update active duration_pipeline
    best_pipeline.write().overwrite().save("hdfs://master:9000/models/eonet/duration_pipeline_v2")
    best_pipeline.write().overwrite().save("hdfs://master:9000/models/eonet/duration_pipeline")
    print("Saved v2 model to hdfs://master:9000/models/eonet/duration_pipeline_v2 and active duration_pipeline")

    # 5. Log MODEL_RETRAIN annotation to TimescaleDB -> Grafana
    subprocess.run([
        "/home/ubuntu/Bigdata-NASA-Eonet-Pipeline/venv/bin/python",
        "/home/ubuntu/Bigdata-NASA-Eonet-Pipeline/setup/scripts/log_lifecycle_event.py",
        "--type", "MODEL_RETRAIN",
        "--component", "GBTRegressor-v2",
        "--title", f"Duration Model v2 Fine-Tuned (MAE={v2_mae:.2f}h)",
        "--details", f"Rows={total_rows}, Checkpoint={checkpoint_dir}, RMSE={v2_rmse:.2f}h, MAE={v2_mae:.2f}h",
        "--tags", "retrain,v2,gbt,duration"
    ], check=False)


if __name__ == "__main__":
    main()
