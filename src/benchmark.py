"""PySpark vs Pandas: 3 queries x RUNS runs x {25, 50, 100}% of the data, plus a correctness check.

Works on whichever input common.find_input() picks (station_hour.csv or city_hour.csv).
Run:  python src/benchmark.py      (AIRSCOPE_BENCH_RUNS=1 for a quick run)
"""
import json
import os
import platform
import time

import pandas as pd
from pyspark.sql import functions as F

from common import find_input, spark_session, typed_schema
from config import OUT

RUNS, FRACS = int(os.environ.get("AIRSCOPE_BENCH_RUNS", 3)), [0.25, 0.5, 1.0]


def pandas_queries(pdf, key):
    pdf = pdf.copy()
    pdf["ts"] = pd.to_datetime(pdf["Datetime"], errors="coerce")
    pdf["month"], pdf["hour"] = pdf.ts.dt.month, pdf.ts.dt.hour
    return {"q1_key_avg": pdf.groupby(key)["PM2.5"].mean(),
            "q2_month_avg": pdf.groupby("month")["PM2.5"].mean(),
            "q3_hour_bucket": pdf.groupby(["hour", "AQI_Bucket"]).size()}


def spark_queries(sdf, key):
    sdf = (sdf.withColumn("ts", F.to_timestamp("Datetime", "yyyy-MM-dd HH:mm:ss"))
              .withColumn("month", F.month("ts")).withColumn("hour", F.hour("ts")))
    return {"q1_key_avg": sdf.groupBy(key).agg(F.avg("`PM2.5`").alias("v")).toPandas(),
            "q2_month_avg": sdf.groupBy("month").agg(F.avg("`PM2.5`").alias("v")).toPandas(),
            "q3_hour_bucket": sdf.groupBy("hour", "AQI_Bucket").count().toPandas()}


def main():
    src = find_input()
    csv, key = str(src["file"]), src["keyCol"]
    spark = spark_session("AirScope-Benchmark")
    full_pd = pd.read_csv(csv)
    full_pd["PM2.5"] = pd.to_numeric(full_pd["PM2.5"], errors="coerce")
    full_sp = spark.read.csv(csv, header=True, schema=typed_schema(csv)).cache()
    full_sp.count()
    rows = []
    for frac in FRACS:
        pdf = full_pd.sample(frac=frac, random_state=42) if frac < 1 else full_pd
        sdf = (full_sp.sample(fraction=frac, seed=42) if frac < 1 else full_sp).cache()
        sdf.count()
        for r in range(RUNS):
            t = time.perf_counter(); pandas_queries(pdf, key); tp = time.perf_counter() - t
            t = time.perf_counter(); spark_queries(sdf, key); ts = time.perf_counter() - t
            rows.append({"fraction": frac, "run": r + 1, "rows": len(pdf), "pandas_s": tp, "spark_s": ts})
        sdf.unpersist()
    # Correctness on the full data: monthly means must agree (rows whose timestamp fails to parse are left out by both)
    p = pandas_queries(full_pd, key)["q2_month_avg"].sort_index()
    s = spark_queries(full_sp, key)["q2_month_avg"].dropna(subset=["month"]).sort_values("month")
    diff = float((p.values - s["v"].values).__abs__().max())
    df = pd.DataFrame(rows)
    summ = (df.groupby("fraction").agg(rows=("rows", "first"), pandas_s=("pandas_s", "mean"), spark_s=("spark_s", "mean"))
              .reset_index())
    summ["speedup"] = summ.pandas_s / summ.spark_s
    OUT.mkdir(parents=True, exist_ok=True)
    summ.to_csv(OUT / "benchmark.csv", index=False)
    env = {"input": src["file"].name, "runs": RUNS, "cpu": platform.processor() or platform.machine(),
           "cores": os.cpu_count(), "os": platform.platform(), "python": platform.python_version(),
           "spark": spark.version, "pandas": pd.__version__, "q2_max_abs_diff": diff}
    (OUT / "benchmark_env.json").write_text(json.dumps(env, indent=2))
    print(summ.to_string(index=False))
    print(f"monthly-mean max |Pandas - Spark| = {diff:.2e}")
    spark.stop()


if __name__ == "__main__":
    main()
