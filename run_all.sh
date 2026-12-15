#!/usr/bin/env bash
# AirScope batch layer: runs every PySpark step in order and stops at the first error.
# Data: data/city_hour.csv, or data/station_hour.csv + data/stations.csv (Kaggle: rohanrao/air-quality-data-in-india)
# Options via environment: FORECAST_ARGS="--sample 0.3" (faster GBT), AIRSCOPE_BENCH_RUNS=1, AIRSCOPE_DRIVER_MEM=6g
set -euo pipefail
cd "$(dirname "$0")"
PY="${PYTHON:-$(command -v python3 || command -v python)}"
step() { echo; echo "=== [$1/7] $2"; }
step 1 "Clean CSV -> Parquet + core analyses        (src/spark_pipeline.py)"; "$PY" src/spark_pipeline.py
step 2 "Serving file output/insights.json           (src/insights.py)";       "$PY" src/insights.py
step 3 "24-h PM2.5 forecast, Spark MLlib GBT        (src/ml_forecast.py)";    "$PY" src/ml_forecast.py ${FORECAST_ARGS:-}
step 4 "City clusters, Spark MLlib K-means          (src/clusters.py)";       "$PY" src/clusters.py
step 5 "PySpark vs Pandas benchmark                 (src/benchmark.py)";      "$PY" src/benchmark.py
step 6 "Charts -> output/charts/                    (src/visualize.py)";      "$PY" src/visualize.py
step 7 "Space complexity: CSV vs Parquet, Pandas vs Spark memory (src/complexity.py)"; "$PY" src/complexity.py
echo
echo "Done. Outputs are in output/. In app.html, load output/insights.json (and forecast_metrics.json) to see them."
