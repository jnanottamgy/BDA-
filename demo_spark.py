"""Live Spark demo: runs real Spark jobs on the CPCB data and keeps the Spark UI (http://localhost:4040) open.

Run:  python demo_spark.py            (press Enter to stop)
      python demo_spark.py --hold     (keeps running until killed; for servers)
"""
import sys
import time

from pyspark.sql import SparkSession, functions as F
from pyspark.sql.window import Window

spark = (SparkSession.builder.appName("AirScope-Live-Demo").master("local[*]")
         .config("spark.ui.port", "4040").config("spark.sql.shuffle.partitions", "8").getOrCreate())
print("Spark", spark.version, "| UI:", spark.sparkContext.uiWebUrl, flush=True)

df = spark.read.csv("data/station_hour.csv", header=True, inferSchema=True)
st = spark.read.csv("data/stations.csv", header=True)
st = st.toDF(*[c.lstrip("﻿") for c in st.columns])                     # the Kaggle file starts with a BOM
df = (df.join(F.broadcast(st.select("StationId", "City")), "StationId")      # broadcast join
        .withColumn("ts", F.to_timestamp("Datetime"))
        .withColumn("month", F.month("ts")).withColumn("hour", F.hour("ts"))
        .cache())                                                           # appears in the Storage tab
print("Rows:", df.count(), flush=True)

df.createOrReplaceTempView("aq")
print("\nMost polluted cities (Spark SQL):", flush=True)
spark.sql("SELECT City, ROUND(AVG(`PM2.5`),1) AS pm25, COUNT(*) AS readings FROM aq "
          "GROUP BY City ORDER BY pm25 DESC").show(10)

print("Mean PM2.5 by hour of day:", flush=True)
df.groupBy("hour").agg(F.round(F.avg("`PM2.5`"), 1).alias("pm25")).orderBy("hour").show(24)

print("Window function: previous hour's reading per station (LAG):", flush=True)
w = Window.partitionBy("StationId").orderBy("ts")
(df.withColumn("prev_pm25", F.lag("`PM2.5`").over(w))
   .withColumn("stuck", (F.col("`PM2.5`") == F.col("prev_pm25")).cast("int"))
   .groupBy("StationId").agg(F.sum("stuck").alias("repeated_readings"))
   .orderBy(F.desc("repeated_readings")).show(5))

if "--hold" in sys.argv:
    print("Spark is running; open the Spark UI. Ctrl+C to stop.", flush=True)
    while True:
        time.sleep(60)
else:
    input("Spark is running. Open http://localhost:4040, then press Enter to stop...")
spark.stop()
