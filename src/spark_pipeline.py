"""Step 1 of the batch layer: ingest -> clean -> Parquet ("silver" layer) -> core analyses.

Run:  python src/spark_pipeline.py
Writes output/clean_parquet/, output/data_quality.json and the CSV tables used by visualize.py.
"""
import json
import time

from pyspark.sql import functions as F

from common import get_clean, season_expr, spark_session
from config import OUT


def analyse(df, spark):
    """Core tables. Column names match the CSVs that visualize.py reads."""
    df.createOrReplaceTempView("aq")
    q = {}
    q["monthly"] = spark.sql("""SELECT yr AS year, mo AS month, AVG(pm25) pm25, AVG(pm10) pm10
                                FROM aq GROUP BY yr, mo ORDER BY yr, mo""")
    q["hourly"] = spark.sql("SELECT hr AS hour, AVG(pm25) pm25, AVG(pm10) pm10 FROM aq GROUP BY hr ORDER BY hr")
    q["season"] = (df.withColumn("season", season_expr(F.col("mo"))).groupBy("season")
                     .agg(F.avg("pm25").alias("pm25"), F.avg("pm10").alias("pm10")))
    q["city"] = spark.sql("""SELECT city AS City, AVG(pm25) pm25, AVG(pm10) pm10, COUNT(*) n FROM aq
                             WHERE city IS NOT NULL GROUP BY city
                             HAVING COUNT(*) > 1000 AND AVG(pm25) IS NOT NULL ORDER BY pm25 DESC""")
    q["station"] = spark.sql("""SELECT station AS StationName, city AS City, AVG(pm25) pm25, COUNT(*) n FROM aq
                                WHERE station IS NOT NULL GROUP BY station, city
                                HAVING COUNT(*) > 1000 AND AVG(pm25) IS NOT NULL ORDER BY pm25 DESC LIMIT 15""")
    q["aqi_bucket"] = spark.sql("""SELECT city AS City, yr AS year, bucket AS AQI_Bucket, COUNT(*) AS count FROM aq
                                   WHERE bucket IS NOT NULL AND city IS NOT NULL GROUP BY city, yr, bucket""")
    q["lockdown"] = spark.sql("""SELECT city AS City, CASE WHEN yr = 2020 THEN '2020' ELSE '2017-2019' END AS period,
                                 AVG(pm25) pm25, AVG(pm10) pm10, AVG(no2) no2, AVG(co) co, AVG(o3) o3
                                 FROM aq WHERE mo IN (3, 4, 5) AND yr BETWEEN 2017 AND 2020 AND city IS NOT NULL
                                 GROUP BY city, CASE WHEN yr = 2020 THEN '2020' ELSE '2017-2019' END""")
    return {k: v.toPandas() for k, v in q.items()}


def main():
    spark = spark_session("AirScope-Pipeline")
    t0 = time.time()
    df, meta = get_clean(spark, refresh=True)          # always rebuild the Parquet copy from the CSV
    df = df.cache()
    clean_n = df.count()
    results = analyse(df, spark)
    OUT.mkdir(parents=True, exist_ok=True)
    for k, v in results.items():
        v.to_csv(OUT / f"{k}.csv", index=False)
    dq = {"file": meta["file"], "key": meta["keyCol"], "raw_records": meta["rawN"],
          "duplicates_removed": meta["rawN"] - meta["dedupN"], "invalid_dropped": meta["dedupN"] - clean_n,
          "clean_records": clean_n, "completeness_pct_raw": {k: round(v, 2) for k, v in meta["completeness"].items()},
          "pipeline_seconds": round(time.time() - t0, 1)}
    (OUT / "data_quality.json").write_text(json.dumps(dq, indent=2))
    print(json.dumps(dq, indent=2))
    spark.stop()


if __name__ == "__main__":
    main()
