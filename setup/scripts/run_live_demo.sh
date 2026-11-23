#!/usr/bin/env bash
set -euo pipefail

REPO_DIR="/home/ubuntu/Bigdata-NASA-Eonet-Pipeline"
VENV_PY="$REPO_DIR/venv/bin/python"

BOLD='\033[1m'
GREEN='\033[0;32m'
CYAN='\033[0;36m'
YELLOW='\033[1;33m'
NC='\033[0m'

banner() {
  echo -e "\n${CYAN}========================================================================${NC}"
  echo -e "${BOLD}$1${NC}"
  echo -e "${CYAN}========================================================================${NC}"
}

banner "STEP 1/5: Cluster & Distributed Storage Health Check (HDFS + Spark + Kafka)"
echo -e "${YELLOW}>> Active HDFS Model Artifacts (v1 Champion, v2 Shadow, v3 XGBoost Challenger):${NC}"
hdfs dfs -ls /models/eonet/ | awk '{print "   " $8 " (" $6 " " $7 ")"}'

echo -e "\n${YELLOW}>> Active Services on Master:${NC}"
for svc in eonet-producer spark-master grafana-server; do
  if systemctl is-active --quiet "$svc" 2>/dev/null; then
    echo -e "   [OK] $svc is running"
  fi
done
pgrep -af "eonet_stream.py" >/dev/null && echo -e "   [OK] Spark Structured Streaming (eonet_stream.py) is active" || echo -e "   [INFO] Spark Structured Streaming ready for batch/micro-batch trigger"

banner "STEP 2/5: Live NASA EONET v3 Ingestion & Closed-Event Reconciliation"
"$VENV_PY" "$REPO_DIR/setup/scripts/ingest_and_sync.py"

banner "STEP 3/5: Distributed Champion (v1 GBT) vs. Shadow (v2 GBT) & Challenger (v3 XGBoost) Shadow Scoring"
PYSPARK_DRIVER_PYTHON="$VENV_PY" \
PYSPARK_PYTHON=/home/ubuntu/Bigdata-NASA-Eonet-Pipeline/venv/bin/python \
spark-submit \
  --master yarn \
  --deploy-mode client \
  --num-executors 2 \
  --executor-cores 1 \
  --driver-memory 1G \
  --executor-memory 1G \
  --conf spark.executor.memoryOverhead=384M \
  "$REPO_DIR/spark_batch_ml/score_live_stream.py" --champion v1

banner "STEP 4/5: TimescaleDB Multi-Model Shadow Registry & MLOps Lifecycle Audit"
echo -e "${YELLOW}>> Prediction Coverage Across Model Versions (eonet_prediction_history):${NC}"
PGPASSWORD=eonet_pass PAGER=cat psql -h worker -U eonet_user -d eonet_db -c "
SELECT
  model_version AS \"Model Version\",
  CASE model_version
    WHEN 'v1' THEN 'GBTRegressor (Active Champion)'
    WHEN 'v2' THEN 'GBTRegressor (Shadow Candidate)'
    WHEN 'v3' THEN 'SparkXGBRegressor (Shadow Challenger)'
  END AS \"Role\",
  COUNT(*) AS \"Tracked Events\",
  ROUND(AVG(predicted_duration_hr)::numeric, 1) AS \"Avg Pred Dur (hr)\",
  MAX(scored_at_utc) AS \"Last Scored (UTC)\"
FROM eonet_prediction_history
GROUP BY model_version
ORDER BY model_version;
"

echo -e "${YELLOW}>> Recent MLOps Lifecycle & Deployment Annotations (eonet_lifecycle_events):${NC}"
PGPASSWORD=eonet_pass PAGER=cat psql -h worker -U eonet_user -d eonet_db -c "
SELECT
  event_time_utc AS \"Timestamp (UTC)\",
  event_type AS \"Event Type\",
  component AS \"Component\",
  LEFT(title, 58) AS \"Title\"
FROM eonet_lifecycle_events
ORDER BY event_time_utc DESC
LIMIT 5;
"

banner "STEP 5/5: Live Demo Ready — Open Observability Dashboards"
echo -e "${GREEN}✔ Pipeline execution complete! Refresh your Grafana dashboards to show live updates:${NC}"
echo -e "  • Grafana UI:        http://worker:3000"
echo -e "  • Spark Master UI:   http://master:8080"
echo -e "  • Hadoop HDFS UI:    http://master:9870\n"
