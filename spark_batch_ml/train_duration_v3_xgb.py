#!/home/ubuntu/Bigdata-NASA-Eonet-Pipeline/venv/bin/python
import os
from pyspark.sql import SparkSession
from pyspark.sql import functions as F
from pyspark.ml import Pipeline
from pyspark.ml.feature import StringIndexer, OneHotEncoder, VectorAssembler, Imputer
from pyspark.ml.evaluation import RegressionEvaluator
from xgboost.spark import SparkXGBRegressor


def main():
    spark = (
        SparkSession.builder
        .appName("NASA-EONET-Train-Duration-v3-XGBoost")
        .config("spark.sql.session.timeZone", "UTC")
        .getOrCreate()
    )
    spark.sparkContext.setLogLevel("WARN")

    df = spark.read.parquet("hdfs://master:9000/datalake/silver/eonet")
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
          .repartition(4)
          .cache()
    )

    train_df, test_df = closed_events.randomSplit([0.8, 0.2], seed=42)

    cat_indexer = StringIndexer(inputCol="category_id", outputCol="category_idx", handleInvalid="keep")
    cat_encoder = OneHotEncoder(inputCols=["category_idx"], outputCols=["category_ohe"])
    num_raw = ["latitude", "longitude", "magnitude_value", "temp_2m_c", "humidity_2m_pct", "wind_10m_ms", "precip_mm_day"]
    num_imp = [f"{c}_imp" for c in num_raw]
    imputer = Imputer(inputCols=num_raw, outputCols=num_imp, strategy="median")
    assembler = VectorAssembler(
        inputCols=["category_ohe", "start_month", "abs_latitude", "has_magnitude"] + num_imp,
        outputCol="features",
        handleInvalid="keep",
    )

    xgb_v3 = SparkXGBRegressor(
        features_col="features",
        label_col="duration_hours",
        num_workers=int(os.getenv("XGB_NUM_WORKERS", "1")),
        n_estimators=80,
        max_depth=6,
        learning_rate=0.08,
        subsample=0.8,
        colsample_bytree=0.8,
        tree_method="hist",
        device="cpu",
        random_state=42,
    )

    pipeline = Pipeline(stages=[cat_indexer, cat_encoder, imputer, assembler, xgb_v3])
    model_v3 = pipeline.fit(train_df)

    preds = model_v3.transform(test_df)
    rmse = RegressionEvaluator(labelCol="duration_hours", predictionCol="prediction", metricName="rmse").evaluate(preds)
    mae = RegressionEvaluator(labelCol="duration_hours", predictionCol="prediction", metricName="mae").evaluate(preds)
    print(f"[v3 SparkXGBRegressor] Test RMSE: {rmse:.2f} hr | Test MAE: {mae:.2f} hr")

    model_v3.write().overwrite().save("hdfs://master:9000/models/eonet/duration_pipeline_v3")
    print("Saved v3 model to hdfs://master:9000/models/eonet/duration_pipeline_v3")
    spark.stop()


if __name__ == "__main__":
    main()
