"""Space-complexity measurements for the report: storage (CSV vs Parquet) and memory (Pandas vs Spark cache).

For 25 %, 50 % and 100 % of the input rows it records:
  * Pandas  - DataFrame.memory_usage(deep=True) after pd.read_csv (row-oriented, all in driver RAM)
  * Spark   - size of the same rows cached in memory (columnar, compressed in-memory cache), read from
              SparkContext.getRDDStorageInfo()
plus the on-disk size of the raw CSV and of the cleaned Parquet copy written by spark_pipeline.py.

Run after spark_pipeline.py:  python src/complexity.py      ->  output/complexity.json
"""
import json
import time

import pandas as pd
from pyspark import StorageLevel

from common import find_input, spark_session, typed_schema
from config import OUT

FRACS = [0.25, 0.5, 1.0]
MB = 1024 * 1024


def dir_size(p):
    return sum(f.stat().st_size for f in p.rglob("*") if f.is_file())


def spark_cached_bytes(sc):
    infos = sc._jsc.sc().getRDDStorageInfo()
    return sum(int(i.memSize()) for i in infos)


def main():
    src = find_input()
    csv = src["file"]
    t0 = time.time()
    full = pd.read_csv(csv, low_memory=False)
    n_all = len(full)
    spark = spark_session("AirScope-Complexity")
    sc = spark.sparkContext
    sdf_all = spark.read.csv(str(csv), header=True, schema=typed_schema(csv))
    rows = []
    for f in FRACS:
        n = int(n_all * f)
        pdf = full.iloc[:n]
        pandas_bytes = int(pdf.memory_usage(deep=True).sum())
        sdf = sdf_all.limit(n).persist(StorageLevel.MEMORY_ONLY)
        sdf.count()
        spark_bytes = spark_cached_bytes(sc)
        sdf.unpersist(blocking=True)
        rows.append({"fraction": f, "rows": n, "pandas_mb": round(pandas_bytes / MB, 1),
                     "spark_cache_mb": round(spark_bytes / MB, 1),
                     "pandas_bytes_per_row": round(pandas_bytes / n, 1),
                     "spark_bytes_per_row": round(spark_bytes / n, 1)})
        print(rows[-1], flush=True)
    parquet = OUT / "clean_parquet"
    out = {"input": csv.name, "rows": n_all,
           "csv_mb": round(csv.stat().st_size / MB, 1),
           "parquet_mb": round(dir_size(parquet) / MB, 1) if parquet.exists() else None,
           "memory": rows, "seconds": round(time.time() - t0, 1)}
    if out["parquet_mb"]:
        out["parquet_vs_csv"] = round(out["parquet_mb"] / out["csv_mb"], 3)
    (OUT / "complexity.json").write_text(json.dumps(out, indent=2))
    print(json.dumps(out, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
