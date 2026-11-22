#!/home/ubuntu/Bigdata-NASA-Eonet-Pipeline/venv/bin/python
import json
import os
import time
import numpy as np
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler, Imputer
from pyspark.ml.regression import GBTRegressor
from pyspark.ml.classification import RandomForestClassifier
from pyspark.ml.evaluation import RegressionEvaluator, MulticlassClassificationEvaluator
from xgboost.spark import SparkXGBRegressor, SparkXGBClassifier

HDFS_TRAINING_PATH = os.getenv("HDFS_TRAINING_PATH", "hdfs://master:9000/datalake/silver/eonet")
OUTPUT_REPORT_PATH = os.getenv(
    "BENCHMARK_REPORT_PATH",
    "/home/ubuntu/Bigdata-NASA-Eonet-Pipeline/spark_batch_ml/mllib_vs_xgboost_benchmark.json"
)
SEEDS = [42, 123, 2026]
NUM_WORKERS = int(os.getenv("XGB_NUM_WORKERS", "1"))


def build_feature_pipeline():
    cat_indexer = StringIndexer(inputCol="category_id", outputCol="category_idx", handleInvalid="keep")
    cat_encoder = OneHotEncoder(inputCols=["category_idx"], outputCols=["category_ohe"])

    num_raw = [
        "latitude", "longitude", "magnitude_value",
        "temp_2m_c", "humidity_2m_pct", "wind_10m_ms", "precip_mm_day"
    ]
    num_imp = [f"{c}_imp" for c in num_raw]
    imputer = Imputer(inputCols=num_raw, outputCols=num_imp, strategy="median")

    assembler = VectorAssembler(
        inputCols=["category_ohe", "start_month", "abs_latitude", "has_magnitude"] + num_imp,
        outputCol="features",
        handleInvalid="keep"
    )
    return Pipeline(stages=[cat_indexer, cat_encoder, imputer, assembler])


def prepare_dataset(spark: SparkSession):
    df = spark.read.parquet(HDFS_TRAINING_PATH)

    closed_events = (
        df.withColumn("category_id", F.coalesce(F.nullif(F.trim(F.col("category_id")), F.lit("")), F.lit("unknown")))
          .filter(
              (F.lower(F.col("status")) == "closed")
              & F.col("first_seen_utc").isNotNull()
              & F.col("closed_time_utc").isNotNull()
          )
          .groupBy("event_id", "category_id")
          .agg(
              F.min("first_seen_utc").alias("start_utc"),
              F.max("closed_time_utc").alias("end_utc"),
              F.avg("latitude").alias("latitude"),
              F.avg("longitude").alias("longitude"),
              F.max("magnitude_value").alias("magnitude_value"),
              F.avg("temp_2m_c").alias("temp_2m_c"),
              F.avg("humidity_2m_pct").alias("humidity_2m_pct"),
              F.avg("wind_10m_ms").alias("wind_10m_ms"),
              F.avg("precip_mm_day").alias("precip_mm_day"),
          )
          .withColumn("duration_hours", (F.unix_timestamp("end_utc") - F.unix_timestamp("start_utc")) / 3600.0)
          .filter((F.col("duration_hours") > 0.0) & (F.col("duration_hours") <= 24 * 365))
          .withColumn("start_month", F.month("start_utc").cast("double"))
          .withColumn("abs_latitude", F.abs(F.col("latitude")))
          .withColumn("has_magnitude", F.when(F.col("magnitude_value").isNotNull(), 1.0).otherwise(0.0))
          .withColumn(
              "severity_label",
              F.when(F.col("duration_hours") >= 168.0, F.lit(2.0))
               .when(F.col("duration_hours") >= 48.0, F.lit(1.0))
               .otherwise(F.lit(0.0))
          )
    )

    train_raw, test_raw = closed_events.randomSplit([0.8, 0.2], seed=42)

    feat_model = build_feature_pipeline().fit(train_raw)
    train_df = feat_model.transform(train_raw).select("features", "duration_hours", "severity_label").repartition(4).cache()
    test_df = feat_model.transform(test_raw).select("features", "duration_hours", "severity_label").repartition(4).cache()

    train_count = train_df.count()
    test_count = test_df.count()
    print(f"[Dataset] Unique closed events -> Train: {train_count} | Test: {test_count}")
    return train_df, test_df, train_count, test_count


def summarize(values: list[float]) -> dict:
    arr = np.array(values, dtype=float)
    return {
        "mean": round(float(np.mean(arr)), 4),
        "std": round(float(np.std(arr)), 4),
        "runs": [round(float(x), 4) for x in values],
    }


def run_benchmark():
    spark = (
        SparkSession.builder
        .appName("EONET-MLlib-vs-XGBoostSpark-Benchmark")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    train_df, test_df, train_count, test_count = prepare_dataset(spark)

    rmse_eval = RegressionEvaluator(labelCol="duration_hours", predictionCol="prediction", metricName="rmse")
    mae_eval = RegressionEvaluator(labelCol="duration_hours", predictionCol="prediction", metricName="mae")
    f1_eval = MulticlassClassificationEvaluator(labelCol="severity_label", predictionCol="prediction", metricName="f1")
    acc_eval = MulticlassClassificationEvaluator(labelCol="severity_label", predictionCol="prediction", metricName="accuracy")

    results = {
        "cluster_config": {
            "num_workers": NUM_WORKERS,
            "train_rows": train_count,
            "test_rows": test_count,
            "seeds": SEEDS,
        },
        "regression": {
            "mllib_gbt": {"train_time_sec": [], "rmse_hr": [], "mae_hr": []},
            "xgboost_spark": {"train_time_sec": [], "rmse_hr": [], "mae_hr": []},
        },
        "classification": {
            "mllib_rf": {"train_time_sec": [], "weighted_f1": [], "accuracy": []},
            "xgboost_spark": {"train_time_sec": [], "weighted_f1": [], "accuracy": []},
        },
    }

    for seed in SEEDS:
        print(f"\n--- Running Seed {seed} ---")

        # 1A. Regression: Spark MLlib GBTRegressor
        gbt = GBTRegressor(
            featuresCol="features",
            labelCol="duration_hours",
            maxIter=80,
            maxDepth=6,
            stepSize=0.08,
            seed=seed,
        )
        t0 = time.perf_counter()
        gbt_model = gbt.fit(train_df)
        t_gbt = time.perf_counter() - t0
        gbt_preds = gbt_model.transform(test_df)
        results["regression"]["mllib_gbt"]["train_time_sec"].append(t_gbt)
        results["regression"]["mllib_gbt"]["rmse_hr"].append(rmse_eval.evaluate(gbt_preds))
        results["regression"]["mllib_gbt"]["mae_hr"].append(mae_eval.evaluate(gbt_preds))

        # 1B. Regression: SparkXGBRegressor (xgboost.spark)
        xgb_reg = SparkXGBRegressor(
            features_col="features",
            label_col="duration_hours",
            num_workers=NUM_WORKERS,
            n_estimators=80,
            max_depth=6,
            learning_rate=0.08,
            subsample=0.8,
            colsample_bytree=0.8,
            tree_method="hist",
            device="cpu",
            random_state=seed,
        )
        t0 = time.perf_counter()
        xgb_reg_model = xgb_reg.fit(train_df)
        t_xgb_reg = time.perf_counter() - t0
        xgb_reg_preds = xgb_reg_model.transform(test_df)
        results["regression"]["xgboost_spark"]["train_time_sec"].append(t_xgb_reg)
        results["regression"]["xgboost_spark"]["rmse_hr"].append(rmse_eval.evaluate(xgb_reg_preds))
        results["regression"]["xgboost_spark"]["mae_hr"].append(mae_eval.evaluate(xgb_reg_preds))

        # 2A. Classification: Spark MLlib RandomForestClassifier
        rf = RandomForestClassifier(
            featuresCol="features",
            labelCol="severity_label",
            numTrees=100,
            maxDepth=8,
            seed=seed,
        )
        t0 = time.perf_counter()
        rf_model = rf.fit(train_df)
        t_rf = time.perf_counter() - t0
        rf_preds = rf_model.transform(test_df)
        results["classification"]["mllib_rf"]["train_time_sec"].append(t_rf)
        results["classification"]["mllib_rf"]["weighted_f1"].append(f1_eval.evaluate(rf_preds))
        results["classification"]["mllib_rf"]["accuracy"].append(acc_eval.evaluate(rf_preds))

        # 2B. Classification: SparkXGBClassifier (xgboost.spark)
        xgb_clf = SparkXGBClassifier(
            features_col="features",
            label_col="severity_label",
            num_workers=NUM_WORKERS,
            n_estimators=100,
            max_depth=6,
            learning_rate=0.08,
            subsample=0.8,
            colsample_bytree=0.8,
            tree_method="hist",
            device="cpu",
            random_state=seed,
        )
        t0 = time.perf_counter()
        xgb_clf_model = xgb_clf.fit(train_df)
        t_xgb_clf = time.perf_counter() - t0
        xgb_clf_preds = xgb_clf_model.transform(test_df)
        results["classification"]["xgboost_spark"]["train_time_sec"].append(t_xgb_clf)
        results["classification"]["xgboost_spark"]["weighted_f1"].append(f1_eval.evaluate(xgb_clf_preds))
        results["classification"]["xgboost_spark"]["accuracy"].append(acc_eval.evaluate(xgb_clf_preds))

    summary = {
        "cluster_config": results["cluster_config"],
        "regression": {
            model: {m: summarize(vals) for m, vals in metrics.items()}
            for model, metrics in results["regression"].items()
        },
        "classification": {
            model: {m: summarize(vals) for m, vals in metrics.items()}
            for model, metrics in results["classification"].items()
        },
    }

    with open(OUTPUT_REPORT_PATH, "w", encoding="utf-8") as f:
        json.dump(summary, f, indent=2)

    print("\n================ BENCHMARK SUMMARY (Mean ± Std across 3 seeds) ================")
    print(json.dumps(summary, indent=2))
    spark.stop()


if __name__ == "__main__":
    run_benchmark()
