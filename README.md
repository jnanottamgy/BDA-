# Scalable Analysis of Hourly Indian Air Quality Data with PySpark
CSE557 Big Data Analytics, RIT · Harshavardha Satish Kumar (1MS24CS065) · Guide: Uzma Sultana

## ⭐ Quick start: one HTML file, no installs
Open **`app.html`** in Chrome or Edge, go to **1 · Load Data**, select `city_hour.csv` (or `station_hour.csv` + `stations.csv`) and click **Run analysis**.
All the analysis runs in the browser (DuckDB-WASM SQL engine plus Chart.js), and the charts and insights fill in automatically.
The **🤖 Ask AI** tab answers questions about *your results* using a free model: OpenRouter, Groq or Gemini (paste a free API key).
It needs internet the first time to load the libraries.

## Full PySpark version: the batch layer (for the course submission)

AirScope uses a **Lambda architecture**:

| Layer | Runs | Output |
|---|---|---|
| **Batch** | PySpark over the CPCB hourly history (this folder's `src/`) | `output/insights.json`, `output/forecast_metrics.json`, CSV tables, charts |
| **Speed** | Live CAMS air-quality forecast (Open-Meteo API), called from the web app | Live AQI, clean-air windows, weekly action plans |
| **Serving** | `app.html` | Loads `insights.json`, or builds the same object in the browser from the CSV |

The JSON contract shared by Spark and the web app is documented in [`docs/INSIGHTS_SCHEMA.md`](docs/INSIGHTS_SCHEMA.md).

### Run it
1. Install **Java 17+** and **Python 3.10+**, then `pip install -r requirements.txt`.
   On Debian/Ubuntu system Python, if pyspark fails with `AttributeError: install_layout`, use `pip install --use-pep517 pyspark==4.0.1`.
2. From the Kaggle dataset **rohanrao/air-quality-data-in-india**, copy `city_hour.csv` (about 0.7M rows),
   or `station_hour.csv` + `stations.csv` (about 2.6M rows), into `data/`. If both are present, the station file is used
   (set `AIRSCOPE_INPUT=city` to force the city file).
3. Run `./run_all.sh`. On a slower laptop, use `FORECAST_ARGS="--sample 0.3" ./run_all.sh` to train the forecast on 30% of the training rows.
   On Windows, run the six `python src/...` commands listed in `run_all.sh` one by one.
4. Open `app.html` and load `output/insights.json` (and `output/forecast_metrics.json`) to see the results in the dashboard.

### Modules
| File | What it does | Big Data technique |
|---|---|---|
| `src/common.py` | Spark session, input detection (station or city file), cleaning rules, CSV → Parquet ("silver" layer) | Explicit schema, broadcast join, columnar Parquet partitioned by year |
| `src/spark_pipeline.py` | Step 1: cleans the CSV, writes `clean_parquet/` and `data_quality.json`, and the core tables (monthly, hourly, season, city, station, AQI bucket, lockdown) | Spark SQL aggregations |
| `src/insights.py` | Step 2: `insights.json` for the web app: quality, trends, cities, lockdown, city×month×hour profiles, daily AQI-band counts, **Diwali effect**, **sensor health** (flatlines, spikes, gaps) | Window functions: `lag`, running-sum run-lengths, 24-h range windows |
| `src/ml_forecast.py` | Step 3: **24-h-ahead PM2.5 forecast** with MLlib `GBTRegressor`, against persistence and climatology baselines; MAE/RMSE/R², AQI-band accuracy, "Very Poor" alert precision/recall, feature importance | Distributed self-join for the target, exact-time range windows for lags, MLlib Pipeline (Imputer → VectorAssembler → GBT), time-based split with no leakage |
| `src/clusters.py` | Step 4: **city "pollution personalities"** with MLlib `KMeans` on seasonal shape, level, PM2.5/PM10 ratio and diurnal amplitude; k chosen by silhouette | Pivot, StandardScaler, ClusteringEvaluator |
| `src/benchmark.py` | Step 5: Pandas vs PySpark, 3 queries × 3 runs × 25/50/100% of the data, speedup and a correctness check | Spark vs single-node comparison |
| `src/visualize.py` | Step 6: 12 charts in `output/charts/` (each skipped if its input is missing) | – |
| `tests/smoke_test.py` | Runs every module on a small **synthetic** dataset in a temp folder and checks the outputs | – |

### Outputs (`output/`)
`insights.json` · `forecast_metrics.json` · `forecast_sample.csv` · `clusters.csv` / `clusters.json` · `data_quality.json` ·
`monthly/hourly/season/city/station/aqi_bucket/lockdown.csv` · `lockdown_summary.csv` · `benchmark.csv` / `benchmark_env.json` ·
`charts/01…12_*.png` · `models/gbt_pm25_24h/` (the fitted Spark pipeline) · `clean_parquet/` (cleaned data)

### Test that it runs
```bash
python tests/smoke_test.py
```
This generates a small synthetic file with planted defects (duplicates, bad timestamps, a flatline, a spike, a gap),
runs all six steps on it in a temporary folder, and checks the results (about 2–4 minutes). Its numbers are not real results;
it never writes to `data/` or `output/`.

**Google Colab:** upload the repo, run `!pip install pyspark==4.0.1`, put the CSV in `data/`, then `!bash run_all.sh`.
