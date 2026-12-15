"""Batch layer -> serving layer: builds output/insights.json (contract v2, docs/INSIGHTS_SCHEMA.md).

The web app (app.html) can load this file directly instead of the raw CSV.
Run:  python src/insights.py   (after src/spark_pipeline.py, or on its own)
"""
import datetime as dt
import json
import time

from pyspark.sql import Window, functions as F

from common import get_clean, rows, season_expr, spark_session
from config import DIWALI, LOCKDOWN_POLLUTANTS, OUT, POL_COL

C = F.col


def quality(df, meta):
    clean_n = df.count()
    span = df.agg(F.date_format(F.min("ts"), "yyyy-MM-dd HH:mm:ss").alias("a"),
                  F.date_format(F.max("ts"), "yyyy-MM-dd HH:mm:ss").alias("b"),
                  F.countDistinct("city").alias("c"), F.countDistinct("key").alias("k")).first().asDict()
    return {"rawN": meta["rawN"], "dupRemoved": meta["rawN"] - meta["dedupN"],
            "invalidDropped": meta["dedupN"] - clean_n, "cleanN": clean_n, "span": span,
            "completeness": {k: round(v, 3) for k, v in meta["completeness"].items()}, "keyCol": meta["keyCol"]}


def core(df, meta):
    out = {}
    o = df.agg(F.avg("pm25").alias("pm25"), F.avg("pm10").alias("pm10"))
    out["overall"] = rows(o)[0]
    out["monthly"] = rows(df.groupBy("yr", "mo").agg(F.avg("pm25").alias("pm25"), F.avg("pm10").alias("pm10"))
                            .orderBy("yr", "mo"))
    out["yearly"] = rows(df.groupBy("yr").agg(F.avg("pm25").alias("pm25"), F.avg("pm10").alias("pm10")).orderBy("yr"))
    out["hourly"] = rows(df.groupBy("hr").agg(F.avg("pm25").alias("pm25"), F.avg("pm10").alias("pm10")).orderBy("hr"))
    out["season"] = rows(df.withColumn("season", season_expr(C("mo"))).groupBy("season")
                           .agg(F.avg("pm25").alias("pm25"), F.avg("pm10").alias("pm10")).orderBy("season"))

    ratio = F.when((C("pm25") > 0) & (C("pm25") <= C("pm10")), C("pm25") / C("pm10"))
    city = (df.filter(C("city").isNotNull()).groupBy("city")
              .agg(F.avg("pm25").alias("pm25"), F.avg("pm10").alias("pm10"), F.avg("no2").alias("no2"),
                   F.avg(ratio).alias("ratio"), F.count(F.lit(1)).alias("n"))
              .filter((C("n") > 1000) & C("pm25").isNotNull()).orderBy(F.desc("pm25"))
              .select("city", "pm25", "pm10", "no2", "ratio", "n"))
    out["city"] = rows(city)

    if meta["keyCol"] == "StationId":
        st = (df.groupBy("station", "city").agg(F.avg("pm25").alias("pm25"), F.count(F.lit(1)).alias("n"))
                .filter((C("n") > 1000) & C("pm25").isNotNull()).orderBy(F.desc("pm25")).limit(10))
        out["station"] = rows(st)
    else:
        out["station"] = []

    out["aqi"] = rows(df.filter(C("bucket").isNotNull() & C("city").isNotNull())
                        .groupBy("city", "bucket").agg(F.count(F.lit(1)).alias("n")).orderBy("city", "bucket"))

    lp = [p for p in LOCKDOWN_POLLUTANTS if p in meta["pols"]]
    spring = df.filter(C("mo").isin(3, 4, 5) & C("yr").between(2017, 2020))
    ld = (spring.withColumn("period", F.when(C("yr") == 2020, "2020").otherwise("2017-2019")).groupBy("period")
                .agg(*[F.avg(POL_COL[p]).alias(p) for p in lp]).orderBy("period"))
    out["lockdown"] = rows(ld)
    out["lockPols"] = lp
    lc = (spring.filter(C("city").isNotNull()).groupBy("city")
                .agg((100 * (F.avg(F.when(C("yr") == 2020, C("pm25"))) /
                             F.avg(F.when(C("yr") < 2020, C("pm25"))) - 1)).alias("chg"),
                     F.count(F.when(C("yr") == 2020, 1)).alias("n20"),
                     F.count(F.when(C("yr") < 2020, 1)).alias("nb"))
                .filter((C("n20") > 200) & (C("nb") > 200)).orderBy(F.asc_nulls_last("chg")).select("city", "chg"))
    out["lockCity"] = rows(lc)
    return out


def profiles(df):
    out = {}
    cd = df.filter(C("city").isNotNull())
    out["cityMonth"] = rows(cd.groupBy("city", "mo").agg(F.avg("pm25").alias("pm25"), F.avg("pm10").alias("pm10"))
                              .orderBy("city", "mo"))
    out["profile"] = rows(cd.groupBy("city", "mo", "hr").agg(F.avg("pm25").alias("pm25")).orderBy("city", "mo", "hr"))

    # Daily means per city and calendar date; a day counts only with >= 16 distinct valid hours (CPCB 24-h rule)
    day = (cd.filter(C("pm25").isNotNull()).withColumn("d", F.to_date("ts"))
             .groupBy("city", "d").agg(F.avg("pm25").alias("m"), F.countDistinct("hr").alias("h"))
             .filter(C("h") >= 16).withColumn("yr", F.year("d")))
    m = C("m")
    cnt = lambda cond: F.sum(F.when(cond, 1).otherwise(0))
    daily = (day.groupBy("city", "yr")
                .agg(F.count(F.lit(1)).alias("days"), cnt(m <= 30).alias("good"), cnt((m > 30) & (m <= 60)).alias("sat"),
                     cnt((m > 60) & (m <= 90)).alias("mod"), cnt((m > 90) & (m <= 120)).alias("poor"),
                     cnt((m > 120) & (m <= 250)).alias("vpoor"), cnt(m > 250).alias("sev"))
                .orderBy("city", "yr"))
    out["daily"] = rows(daily)
    return out


def diwali(df, spark):
    dv = spark.createDataFrame([(y, dt.date.fromisoformat(d)) for y, d in DIWALI.items()], "dyr INT, dday DATE")
    autumn = df.filter(C("mo").isin(9, 10, 11, 12) & C("pm25").isNotNull())

    # City-level: D and D+1 vs D-7..D-3 and D+3..D+7
    x = (autumn.filter(C("city").isNotNull()).withColumn("day", F.to_date("ts"))
               .join(F.broadcast(dv), F.datediff(C("day"), C("dday")).between(-7, 7))
               .withColumn("dd", F.datediff(C("day"), C("dday"))))
    ev, bs = C("dd").isin(0, 1), (C("dd").between(-7, -3) | C("dd").between(3, 7))
    city = (x.groupBy("dyr", "dday", "city")
              .agg(F.avg(F.when(ev, C("pm25"))).alias("event"), F.avg(F.when(bs, C("pm25"))).alias("base"),
                   F.countDistinct(F.when(ev, C("ts"))).alias("eh"), F.countDistinct(F.when(bs, C("ts"))).alias("bh"))
              .filter((C("eh") >= 24) & (C("bh") >= 72))
              .select(C("dyr").alias("yr"), F.date_format("dday", "yyyy-MM-dd").alias("date"), "city", "event", "base",
                      (100 * (C("event") / C("base") - 1)).alias("chg"))
              .orderBy("yr", "city"))

    # Hourly shape around Diwali night: hours since 00:00 on Diwali day, -72 .. +71
    h = (autumn.join(F.broadcast(dv), F.year("ts") == C("dyr"))
               .withColumn("off", F.floor((F.unix_timestamp("ts") - F.unix_timestamp(C("dday").cast("timestamp"))) / 3600)
                           .cast("int"))
               .filter(C("off").between(-72, 71))
               .groupBy("off").agg(F.avg("pm25").alias("pm25")).orderBy("off"))
    return {"diwali": rows(city), "diwaliHourly": rows(h)}


def sensors(df):
    """Sensor health per series: gaps, flatlines (window run-lengths) and spikes (trailing 24-h range window)."""
    s = df.filter(C("pm25").isNotNull()).select("key", "city", "station", "pm25", F.unix_timestamp("ts").alias("ut"))
    w = Window.partitionBy("key").orderBy("ut")
    s = (s.withColumn("pv", F.lag("pm25").over(w)).withColumn("pu", F.lag("ut").over(w))
          .withColumn("nr", F.when(C("pv").isNull() | (C("pm25") != C("pv")) | ((C("ut") - C("pu")) != 3600), 1)
                       .otherwise(0))
          .withColumn("run", F.sum("nr").over(w.rowsBetween(Window.unboundedPreceding, Window.currentRow))))
    s = s.withColumn("rl", F.count(F.lit(1)).over(Window.partitionBy("key", "run")))
    prev24 = w.rangeBetween(-24 * 3600, -1)                         # previous 24 h, current reading excluded
    s = (s.withColumn("tm", F.avg("pm25").over(prev24)).withColumn("tc", F.count("pm25").over(prev24))
          .withColumn("spike", F.when((C("tc") >= 12) & (C("pm25") > 3 * C("tm")) & ((C("pm25") - C("tm")) > 150), 1)
                       .otherwise(0)))
    per = (s.groupBy("key")
             .agg(F.first("city", ignorenulls=True).alias("city"), F.first("station", ignorenulls=True).alias("station"),
                  F.count(F.lit(1)).alias("present"),
                  ((F.max("ut") - F.min("ut")) / 3600 + 1).cast("long").alias("expected"),
                  F.sum(F.when(C("rl") >= 6, 1).otherwise(0)).alias("flatHours"), F.sum("spike").alias("spikes")))
    per = per.withColumn("missingPct", 100 * (1 - C("present") / C("expected")))
    flat_pct, sp1000 = 100 * C("flatHours") / C("present"), 1000 * C("spikes") / C("present")
    score = (F.lit(100) - F.least(F.lit(40.0), 0.4 * C("missingPct")) - F.least(F.lit(40.0), 2 * flat_pct)
             - F.least(F.lit(20.0), 10 * sp1000))
    per = (per.withColumn("score", F.greatest(F.lit(0), F.least(F.lit(100), F.round(score, 0).cast("int"))))
              .select("key", "city", "station", "present", "expected", F.round("missingPct", 2).alias("missingPct"),
                      "flatHours", "spikes", "score")
              .orderBy("score", "key").cache())
    summ = per.agg(F.count(F.lit(1)).alias("series"), F.sum("flatHours").alias("flatHours"),
                   F.sum("spikes").alias("spikes"), F.round(F.avg("score"), 1).alias("avgScore")).first().asDict()
    return {"sensors": rows(per), "sensorSummary": {k: (v if v is not None else 0) for k, v in summ.items()}}


def main():
    t0 = time.time()
    spark = spark_session("AirScope-Insights")
    df, meta = get_clean(spark)
    df = df.cache()
    ins = {"meta": {"version": 2, "source": "spark",
                    "generated": dt.datetime.now(dt.timezone.utc).isoformat(timespec="seconds"),
                    "file": meta["file"], "keyCol": meta["keyCol"]}}
    ins["quality"] = quality(df, meta)
    ins.update(core(df, meta))
    ins.update(profiles(df))
    ins.update(diwali(df, spark))
    ins.update(sensors(df))
    OUT.mkdir(parents=True, exist_ok=True)
    path = OUT / "insights.json"
    path.write_text(json.dumps(ins, ensure_ascii=False, allow_nan=False, separators=(",", ":")))
    print(f"insights.json: {path.stat().st_size / 1024:.0f} KB, {len(ins)} keys, "
          f"{len(ins['city'])} cities, {len(ins['sensors'])} series, {len(ins['diwali'])} Diwali city-years "
          f"({time.time() - t0:.1f}s)")
    spark.stop()


if __name__ == "__main__":
    main()
