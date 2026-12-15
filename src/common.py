"""Shared Spark helpers: session, input detection, cleaning (bronze CSV -> silver Parquet).

Every batch-layer module gets its clean data through get_clean(), so all of them
apply exactly the same rules (see docs/INSIGHTS_SCHEMA.md, "Shared definitions").
"""
import json
import math
import os
from pathlib import Path

from pyspark.sql import SparkSession, functions as F, types as T

from config import (CLEAN_META, DATA, OUT, PARQUET, POL_COL, POLLUTANTS, VALID_RANGE)


def spark_session(app="AirScope"):
    """Local Spark session. ANSI mode is switched off so that a bad number or date becomes null
    (the same behaviour as TRY_CAST in the browser) on both Spark 3.5 and Spark 4."""
    spark = (SparkSession.builder.appName(app).master(os.environ.get("AIRSCOPE_MASTER", "local[*]"))
             .config("spark.driver.memory", os.environ.get("AIRSCOPE_DRIVER_MEM", "4g"))
             .config("spark.sql.shuffle.partitions", os.environ.get("AIRSCOPE_SHUFFLE", "16"))
             .config("spark.sql.session.timeZone", "UTC")          # timestamps are local clock times; no DST shifts
             .config("spark.sql.ansi.enabled", "false")
             .config("spark.sql.legacy.timeParserPolicy", "CORRECTED")
             .config("spark.ui.enabled", "false")
             .getOrCreate())
    spark.sparkContext.setLogLevel("WARN")
    return spark


def find_input(data_dir=None):
    """station_hour.csv (+ stations.csv) is preferred over city_hour.csv; AIRSCOPE_INPUT=city|station forces one."""
    d = Path(data_dir or DATA)
    station, city, stations = d / "station_hour.csv", d / "city_hour.csv", d / "stations.csv"
    want = os.environ.get("AIRSCOPE_INPUT", "").lower()
    if station.exists() and want != "city":
        if not stations.exists():
            raise FileNotFoundError(f"{station.name} needs stations.csv (for city names) in {d}")
        return {"mode": "station", "file": station, "stations": stations, "keyCol": "StationId"}
    if city.exists() and want != "station":
        return {"mode": "city", "file": city, "stations": None, "keyCol": "City"}
    raise FileNotFoundError(f"Put city_hour.csv, or station_hour.csv + stations.csv, in {d}")


def _signature(src):
    parts = []
    for p in (src["file"], src["stations"]):
        if p:
            st = Path(p).stat()
            parts.append(f"{Path(p).name}:{st.st_size}:{int(st.st_mtime)}")
    return "|".join(parts)


def load_and_clean(spark, src):
    """Read the raw CSV as text, measure it, then clean it. Returns (clean_df, meta)."""
    raw = spark.read.csv(str(src["file"]), header=True)            # every column as a string, blanks -> null
    for c in raw.columns:
        if c != c.strip():
            raw = raw.withColumnRenamed(c, c.strip())
    key = src["keyCol"]
    if key not in raw.columns or "Datetime" not in raw.columns:
        raise ValueError(f"{src['file'].name} must have '{key}' and 'Datetime' columns")
    pols = [p for p in POLLUTANTS if p in raw.columns]
    raw = raw.cache()
    raw_n = raw.count()

    # Completeness on the raw file: values that parse as numbers / rows
    comp_row = raw.select([F.count(F.col(f"`{p}`").cast("double")).alias(p) for p in pols]).first()
    completeness = {p: (100.0 * comp_row[p] / raw_n if raw_n else 0.0) for p in pols}

    dedup = raw.dropDuplicates([key, "Datetime"])
    dedup_n = dedup.count()

    cols = [F.col(f"`{key}`").alias("key"),
            F.to_timestamp("Datetime", "yyyy-MM-dd HH:mm:ss").alias("ts")]
    for p in POLLUTANTS:
        if p in pols:
            lo, hi = VALID_RANGE[p]
            v = F.col(f"`{p}`").cast("double")
            cols.append(F.when(v.between(lo, hi), v).alias(POL_COL[p]))
        else:
            cols.append(F.lit(None).cast("double").alias(POL_COL[p]))
    cols.append((F.col("AQI").cast("double") if "AQI" in raw.columns else F.lit(None).cast("double")).alias("aqi"))
    if "AQI_Bucket" in raw.columns:
        b = F.trim(F.col("AQI_Bucket"))
        cols.append(F.when(b != "", b).alias("bucket"))
    else:
        cols.append(F.lit(None).cast("string").alias("bucket"))
    df = dedup.select(*cols)

    if src["mode"] == "station":
        st = spark.read.csv(str(src["stations"]), header=True)
        st = st.toDF(*[c.lstrip("\ufeff").strip() for c in st.columns])   # the Kaggle stations.csv starts with a UTF-8 BOM
        st = st.select(F.col("StationId").alias("key"), F.col("City").alias("city"), F.col("StationName").alias("station"))
        df = df.join(F.broadcast(st), "key", "left")
    else:
        df = df.withColumn("city", F.col("key")).withColumn("station", F.lit(None).cast("string"))

    df = (df.filter(F.col("ts").isNotNull() & (F.col("pm25").isNotNull() | F.col("pm10").isNotNull()))
            .withColumn("yr", F.year("ts")).withColumn("mo", F.month("ts")).withColumn("hr", F.hour("ts")))
    order = ["key", "city", "station", "ts"] + [POL_COL[p] for p in POLLUTANTS] + ["aqi", "bucket", "yr", "mo", "hr"]
    meta = {"file": src["file"].name, "mode": src["mode"], "keyCol": key, "pols": pols,
            "rawN": raw_n, "dedupN": dedup_n, "completeness": completeness, "signature": _signature(src)}
    return df.select(*order), meta


def get_clean(spark, refresh=False):
    """Clean data from the Parquet copy when it matches the current input file, else rebuild it."""
    src = find_input()
    if not refresh and PARQUET.exists() and CLEAN_META.exists():
        meta = json.loads(CLEAN_META.read_text())
        if meta.get("signature") == _signature(src):
            return spark.read.parquet(str(PARQUET)), meta
    df, meta = load_and_clean(spark, src)
    OUT.mkdir(parents=True, exist_ok=True)
    df.write.mode("overwrite").partitionBy("yr").parquet(str(PARQUET))
    CLEAN_META.write_text(json.dumps(meta, indent=2))
    return spark.read.parquet(str(PARQUET)), meta


def clean_value(x, nd=3):
    """JSON-safe number: NaN/inf -> None, floats rounded."""
    if isinstance(x, float):
        if math.isnan(x) or math.isinf(x):
            return None
        return round(x, nd)
    return x


def rows(df, nd=3):
    """Collect a small DataFrame as a list of JSON-ready dicts (column order kept)."""
    return [{k: clean_value(v, nd) for k, v in r.asDict().items()} for r in df.collect()]


def band_expr(c):
    """CPCB PM2.5 band index 0..5 (Good .. Severe) for a numeric column."""
    return (F.when(c <= 30, 0).when(c <= 60, 1).when(c <= 90, 2).when(c <= 120, 3)
             .when(c <= 250, 4).otherwise(5))


def season_expr(mo):
    return (F.when(mo.isin(12, 1, 2), "Winter").when(mo.isin(3, 4, 5), "Summer")
             .when(mo.between(6, 9), "Monsoon").otherwise("Post-monsoon"))


def typed_schema(csv_path):
    """Explicit schema built from the CSV header: key and Datetime as text, pollutants and AQI as doubles."""
    with open(csv_path, encoding="utf-8") as f:
        header = [h.strip() for h in f.readline().strip().split(",")]
    numeric = set(POLLUTANTS) | {"AQI"}
    return T.StructType([T.StructField(h, T.DoubleType() if h in numeric else T.StringType()) for h in header])
