"""AirScope - LIVE Apache Spark demo on the real CPCB data (2.6 million rows).

Starts Spark, opens Spark's web dashboard (http://localhost:4040) in the browser, and gives a menu:
every choice runs a new Spark job that appears live in the dashboard.

Run:   python demo_spark.py           (Windows: just double-click run_demo.bat)
       python demo_spark.py --auto    (runs every query once and exits; for testing)
"""
import os
import sys
import time
import webbrowser
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T
from pyspark.sql.window import Window

HERE = Path(__file__).resolve().parent
DATA = HERE / "data"
POLS = ["PM2.5", "PM10", "NO", "NO2", "NOx", "NH3", "CO", "SO2", "O3", "Benzene", "Toluene", "Xylene"]

if not (DATA / "station_hour.csv").exists() or not (DATA / "stations.csv").exists():
    sys.exit(f"Data not found. Put station_hour.csv and stations.csv in {DATA} (run_demo.bat downloads them).")

os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)

print("\nStarting Apache Spark ...", flush=True)
try:
    spark = (SparkSession.builder.appName("AirScope - Live Big Data Demo").master("local[*]")
             .config("spark.driver.memory", "2g").config("spark.sql.shuffle.partitions", "8")
             .config("spark.driver.host", "127.0.0.1").config("spark.driver.bindAddress", "127.0.0.1")
             .config("spark.ui.port", "4040").config("spark.sql.session.timeZone", "UTC").getOrCreate())
except Exception as e:
    msg = str(e)
    print("\n" + "!" * 70 + "\nSPARK COULD NOT START:\n" + msg[:1500] + "\n" + "!" * 70)
    if "getSubject" in msg or "security manager" in msg:
        print("Cause: your Java is too NEW. Spark needs Java 17 or 21. run_demo.bat installs Java 17 for you.")
    elif "UnsupportedClassVersion" in msg or "class file version" in msg:
        print("Cause: your Java is too OLD. Spark needs Java 17 or 21. run_demo.bat installs Java 17 for you.")
    elif "JAVA_GATEWAY" in msg or "Java gateway" in msg or "JAVA_HOME" in msg:
        print("Cause: Java was not found or crashed. Run run_demo.bat (it sets up Java 17), not this file directly.")
    print("JAVA_HOME =", os.environ.get("JAVA_HOME"))
    sys.exit(1)
spark.sparkContext.setLogLevel("ERROR")
ui = spark.sparkContext.uiWebUrl or "http://localhost:4040"
ui = ui.split("://")[0] + "://localhost:" + ui.rsplit(":", 1)[-1]
print("\n" + "=" * 70 + f"\n  SPARK {spark.version} IS RUNNING on {spark.sparkContext.defaultParallelism} cores"
      f"\n  OPEN THIS IN CHROME:  {ui}\n  Keep this window open - closing it stops Spark.\n" + "=" * 70, flush=True)
if "--auto" not in sys.argv:
    webbrowser.open(ui)

# 1. Ingest with an explicit schema (faster and safer than guessing types)
schema = T.StructType([T.StructField("StationId", T.StringType()), T.StructField("Datetime", T.StringType())]
                      + [T.StructField(p, T.DoubleType()) for p in POLS]
                      + [T.StructField("AQI", T.DoubleType()), T.StructField("AQI_Bucket", T.StringType())])
raw = spark.read.csv((DATA / "station_hour.csv").as_posix(), header=True, schema=schema)
st = spark.read.csv((DATA / "stations.csv").as_posix(), header=True)
st = st.toDF(*[c.lstrip("﻿").strip() for c in st.columns])          # the Kaggle file starts with a BOM

# 2. Clean + broadcast join + time features, cached in memory (see the Storage tab)
df = (raw.dropDuplicates(["StationId", "Datetime"])
         .withColumn("ts", F.to_timestamp("Datetime", "yyyy-MM-dd HH:mm:ss"))
         .filter(F.col("ts").isNotNull() & (F.col("`PM2.5`").isNotNull() | F.col("PM10").isNotNull()))
         .join(F.broadcast(st.select("StationId", "City")), "StationId")
         .withColumn("year", F.year("ts")).withColumn("month", F.month("ts")).withColumn("hour", F.hour("ts"))
         .cache())
t = time.time()
print(f"\nRaw rows: {raw.count():,}   Clean rows: {df.count():,}   ({time.time() - t:.1f} s)", flush=True)
df.createOrReplaceTempView("aq")


def top_cities():
    print("\n[Spark SQL] Most polluted cities by mean PM2.5")
    spark.sql("SELECT City, ROUND(AVG(`PM2.5`),1) AS mean_pm25, COUNT(*) AS readings FROM aq "
              "GROUP BY City ORDER BY mean_pm25 DESC").show(10)


def by_hour():
    print("\n[DataFrame API] Mean PM2.5 by hour of day")
    df.groupBy("hour").agg(F.round(F.avg("`PM2.5`"), 1).alias("mean_pm25")).orderBy("hour").show(24)


def lockdown():
    print("\n[Spark SQL] COVID lockdown: Mar-May 2020 vs Mar-May 2017-2019")
    spark.sql("""SELECT CASE WHEN year = 2020 THEN '2020 LOCKDOWN' ELSE '2017-2019 normal' END AS period,
                        ROUND(AVG(`PM2.5`),1) AS pm25, ROUND(AVG(PM10),1) AS pm10, ROUND(AVG(NO2),1) AS no2
                 FROM aq WHERE month IN (3,4,5) AND year BETWEEN 2017 AND 2020 GROUP BY 1 ORDER BY 1""").show()


def stuck_sensors():
    print("\n[Window functions] Stuck sensors: same PM2.5 value hour after hour (LAG + running sum)")
    w = Window.partitionBy("StationId").orderBy("ts")
    s = (df.filter(F.col("`PM2.5`").isNotNull()).select("StationId", "City", "ts", F.col("`PM2.5`").alias("v"))
           .withColumn("same", ((F.col("v") == F.lag("v").over(w)) &
                                (F.col("ts").cast("long") - F.lag("ts").over(w).cast("long") == 3600)).cast("int"))
           .withColumn("run", F.sum(1 - F.col("same")).over(w.rowsBetween(Window.unboundedPreceding, 0))))
    runs = s.groupBy("StationId", "City", "run").agg(F.count("*").alias("len"))
    (runs.filter("len >= 6").groupBy("StationId", "City").agg(F.sum("len").alias("stuck_hours"))
         .orderBy(F.desc("stuck_hours")).show(10))


def seasons():
    print("\n[DataFrame API] Mean PM2.5 by season")
    season = (F.when(F.col("month").isin(12, 1, 2), "Winter").when(F.col("month").isin(3, 4, 5), "Summer")
               .when(F.col("month").between(6, 9), "Monsoon").otherwise("Post-monsoon"))
    df.groupBy(season.alias("season")).agg(F.round(F.avg("`PM2.5`"), 1).alias("mean_pm25")).orderBy(F.desc("mean_pm25")).show()


MENU = {"1": ("Most polluted cities (Spark SQL)", top_cities), "2": ("Pollution by hour of day", by_hour),
        "3": ("Pollution by season", seasons), "4": ("COVID lockdown effect", lockdown),
        "5": ("Find stuck sensors (window functions)", stuck_sensors)}

if "--auto" in sys.argv:
    for _, fn in MENU.values():
        fn()
    spark.stop()
    sys.exit(0)

top_cities()
while True:
    print(f"\nSpark dashboard: {ui}   (each query below appears there as a new job)")
    for k, (label, _) in MENU.items():
        print(f"  {k}. {label}")
    choice = input("Choose 1-5, or q to quit: ").strip().lower()
    if choice == "q":
        break
    if choice in MENU:
        t = time.time()
        MENU[choice][1]()
        print(f"(done in {time.time() - t:.1f} s)")
spark.stop()
