ALTER TABLE eonet_predictions
  ADD COLUMN IF NOT EXISTS pred_duration_hr_v3 DOUBLE PRECISION,
  ADD COLUMN IF NOT EXISTS error_hr_v3 DOUBLE PRECISION,
  ADD COLUMN IF NOT EXISTS champion_version VARCHAR(32) DEFAULT 'v2';

INSERT INTO eonet_lifecycle_events (event_time_utc, event_type, model_version, details, tags)
VALUES
  (
    NOW() - INTERVAL '15 minutes',
    'MODEL_RETRAIN',
    'GBTRegressor-v2',
    'Fine-tuned GBTRegressor v2 on Silver HDFS partitions (7d rolling MAE dropped from 83.7h to 73.0h)',
    ARRAY['retrain', 'v2', 'gbt']
  ),
  (
    NOW() - INTERVAL '5 minutes',
    'DEPLOYMENT',
    'GBTRegressor-v2',
    'Promoted v2 (GBTRegressor) to Production Champion over v1 (RMSE 110h vs 121h)',
    ARRAY['deployment', 'champion', 'v2', 'gbt']
  ),
  (
    NOW(),
    'CHALLENGER_DEPLOY',
    'SparkXGBRegressor-v3',
    'Deployed v3 (xgboost.spark, 7.66x faster training, 183.8h offline RMSE) in Champion/Challenger shadow mode against v2',
    ARRAY['challenger', 'v3', 'xgboost', 'deployment']
  );
