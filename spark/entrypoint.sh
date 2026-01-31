#!/usr/bin/env bash
set -eo pipefail

echo "[entrypoint] starting spark-app"
APP_FILE=${APP_FILE:-/app/app.py}
SPARK_PACKAGES=${SPARK_PACKAGES:-"org.apache.spark:spark-sql-kafka-0-10_2.12:3.5.1,org.postgresql:postgresql:42.7.3"}

ls -la /app
/opt/spark/bin/spark-submit \
  --packages "$SPARK_PACKAGES" \
  --conf spark.sql.shuffle.partitions=4 \
  "$APP_FILE" || echo "Spark job exited with error"

# Keep container alive
echo "[entrypoint] keeping container alive"
sleep infinity
