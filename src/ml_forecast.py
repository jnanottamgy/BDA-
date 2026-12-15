"""24-hour-ahead PM2.5 forecast with Spark MLlib (GBTRegressor), evaluated against two baselines.

Target  : PM2.5 exactly 24 h after time t in the same series (distributed self-join on key, t + 24 h).
Features: PM2.5 now, 24-h and 7-day trailing means, PM10/NO2/CO now, PM2.5 1 h and 24 h earlier
          (exact-time range windows), hour/month as sin-cos pairs, day of week, and the
          city x month x hour climatology computed from the training years only (no leakage).
Split   : time-based. Train = t in <= 2018 (and target before 2019), test = t in >= 2019.
Drift   : "adaptive" = the GBT forecast x (sum of actuals / sum of forecasts) over targets already observed
          in the previous 7 days (window t-192 h .. t-24 h on the feature time), clamped to 0.5-2.
          This online bias correction is the speed-layer fix for concept drift (e.g. the 2020 lockdown).
Output  : output/forecast_metrics.json (shape in docs/INSIGHTS_SCHEMA.md), output/forecast_sample.csv,
          and the fitted pipeline in output/models/gbt_pm25_24h/.

Run:  python src/ml_forecast.py [--sample 0.3] [--max-iter 40] [--max-depth 5] [--no-save]
"""
import argparse
import datetime as dt
import json
import math
import time

from pyspark.ml import Pipeline
from pyspark.ml.feature import Imputer, VectorAssembler
from pyspark.ml.regression import GBTRegressor
from pyspark.sql import Window, functions as F

from common import band_expr, clean_value, get_clean, spark_session
from config import ALERT_PM25, HORIZON_H, MODELS, OUT, TRAIN_LAST_YEAR

C = F.col
FEATURES = ["pm25_now", "pm25_mean24", "pm25_mean168", "pm10_now", "no2_now", "co_now", "pm25_lag1",
            "pm25_lag24", "hour_sin", "hour_cos", "month_sin", "month_cos", "dow", "clim"]
IMPUTE = ["pm25_mean168", "pm10_now", "no2_now", "co_now", "pm25_lag1", "pm25_lag24"]


def build_dataset(df):
    base = (df.filter(C("pm25").isNotNull())
              .select("key", "city", "ts", "pm25", "pm10", "no2", "co", "yr", "mo", "hr",
                      F.unix_timestamp("ts").alias("ut")))
    w = Window.partitionBy("key").orderBy("ut")
    exact = lambda secs: w.rangeBetween(secs, secs)                    # the reading exactly `secs` away, if any
    feat = (base
            .withColumn("pm25_now", C("pm25"))
            .withColumn("pm25_mean24", F.avg("pm25").over(w.rangeBetween(-23 * 3600, 0)))
            .withColumn("pm25_mean168", F.avg("pm25").over(w.rangeBetween(-167 * 3600, 0)))
            .withColumn("pm25_lag1", F.avg("pm25").over(exact(-3600)))
            .withColumn("pm25_lag24", F.avg("pm25").over(exact(-24 * 3600)))
            .withColumn("pm10_now", C("pm10")).withColumn("no2_now", C("no2")).withColumn("co_now", C("co"))
            .withColumn("hour_sin", F.sin(2 * math.pi * C("hr") / 24)).withColumn("hour_cos", F.cos(2 * math.pi * C("hr") / 24))
            .withColumn("month_sin", F.sin(2 * math.pi * (C("mo") - 1) / 12))
            .withColumn("month_cos", F.cos(2 * math.pi * (C("mo") - 1) / 12))
            .withColumn("dow", F.dayofweek("ts").cast("double")))
    # Target: the same series 24 h later (distributed equi-join on key and time)
    tgt = base.select(C("key").alias("t_key"), (C("ut") - HORIZON_H * 3600).alias("t_ut"), C("pm25").alias("y"),
                      C("mo").alias("t_mo"), C("hr").alias("t_hr"), C("ts").alias("t_ts"))
    data = feat.join(tgt, (feat.key == tgt.t_key) & (feat.ut == tgt.t_ut), "inner").drop("t_key", "t_ut")
    return base, data


def add_climatology(base, data, cutoff_ut):
    """City x month x hour mean PM2.5 from training rows only; falls back to city, then global, training means."""
    train = base.filter(C("ut") < cutoff_ut)
    clim = train.groupBy(C("city").alias("c_city"), C("mo").alias("c_mo"), C("hr").alias("c_hr")).agg(F.avg("pm25").alias("clim_cmh"))
    clim_city = train.groupBy(C("city").alias("cc_city")).agg(F.avg("pm25").alias("clim_c"))
    glob = train.agg(F.avg("pm25")).first()[0]
    if glob is None:
        raise SystemExit(f"No training rows before {TRAIN_LAST_YEAR + 1}: the forecast needs data up to {TRAIN_LAST_YEAR}.")
    data = (data.join(F.broadcast(clim), (C("city") == C("c_city")) & (C("t_mo") == C("c_mo")) & (C("t_hr") == C("c_hr")), "left")
                .join(F.broadcast(clim_city), C("city") == C("cc_city"), "left")
                .withColumn("clim", F.coalesce(C("clim_cmh"), C("clim_c"), F.lit(float(glob))))
                .drop("c_city", "c_mo", "c_hr", "clim_cmh", "cc_city", "clim_c"))
    return data


def metric_block(pred, col, ybar):
    err = C("y") - C(col)
    r = pred.agg(F.avg(F.abs(err)).alias("mae"), F.avg(err * err).alias("mse"), F.sum(err * err).alias("sse"),
                 F.sum((C("y") - F.lit(ybar)) ** 2).alias("sst"),
                 F.avg(F.when(band_expr(C(col)) == band_expr(C("y")), 1.0).otherwise(0.0)).alias("band_acc")).first()
    r2 = 1 - r["sse"] / r["sst"] if r["sst"] else None
    return {"mae": clean_value(r["mae"], 3), "rmse": clean_value(math.sqrt(r["mse"]), 3),
            "r2": clean_value(r2, 4), "band_acc": clean_value(r["band_acc"], 4)}


def alert_block(pred, col="adaptive"):
    yp, pp = C("y") > ALERT_PM25, C(col) > ALERT_PM25
    r = pred.agg(F.sum(F.when(yp & pp, 1).otherwise(0)).alias("tp"), F.sum(F.when(~yp & pp, 1).otherwise(0)).alias("fp"),
                 F.sum(F.when(yp & ~pp, 1).otherwise(0)).alias("fn")).first()
    tp, fp, fn = r["tp"] or 0, r["fp"] or 0, r["fn"] or 0
    precision = tp / (tp + fp) if tp + fp else 0.0
    recall = tp / (tp + fn) if tp + fn else 0.0
    f1 = 2 * precision * recall / (precision + recall) if precision + recall else 0.0
    return {"threshold": ALERT_PM25, "precision": round(precision, 4), "recall": round(recall, 4),
            "f1": round(f1, 4), "support": int(tp + fn)}


def main():
    ap = argparse.ArgumentParser(description=__doc__.splitlines()[0])
    ap.add_argument("--sample", type=float, default=1.0, help="fraction of training rows to use (speed)")
    ap.add_argument("--max-iter", type=int, default=40)
    ap.add_argument("--max-depth", type=int, default=5)
    ap.add_argument("--no-save", action="store_true", help="do not save the fitted model")
    args = ap.parse_args()

    t0 = time.time()
    spark = spark_session("AirScope-Forecast")
    df, _ = get_clean(spark)
    cutoff_ut = int(dt.datetime(TRAIN_LAST_YEAR + 1, 1, 1, tzinfo=dt.timezone.utc).timestamp())
    base, data = build_dataset(df)
    data = add_climatology(base, data, cutoff_ut).cache()

    train = data.filter((C("yr") <= TRAIN_LAST_YEAR) & (C("ut") + HORIZON_H * 3600 < cutoff_ut))
    test = data.filter(C("yr") > TRAIN_LAST_YEAR)
    if args.sample < 1:
        train = train.sample(fraction=args.sample, seed=42)
    train, test = train.cache(), test.cache()
    n_train, n_test = train.count(), test.count()
    if not n_train or not n_test:
        raise SystemExit(f"Need data on both sides of {TRAIN_LAST_YEAR}/{TRAIN_LAST_YEAR + 1} (train {n_train}, test {n_test}).")

    # Drop features that are completely empty in the training data (e.g. a file without CO)
    nn = train.agg(*[F.count(c).alias(c) for c in FEATURES]).first()
    feats = [c for c in FEATURES if nn[c] > 0]
    imp_in = [c for c in IMPUTE if c in feats]
    imp_out = [f"{c}_i" for c in imp_in]
    assembled = [f"{c}_i" if c in imp_in else c for c in feats]
    stages = [Imputer(inputCols=imp_in, outputCols=imp_out, strategy="mean")] if imp_in else []
    stages += [VectorAssembler(inputCols=assembled, outputCol="features"),
               GBTRegressor(labelCol="y", featuresCol="features", maxIter=args.max_iter, maxDepth=args.max_depth,
                            stepSize=0.1, subsamplingRate=0.8, seed=42)]
    pipe = Pipeline(stages=stages)
    print(f"Training GBT on {n_train:,} rows, testing on {n_test:,} rows, {len(feats)} features …", flush=True)
    model = pipe.fit(train)

    pred = model.transform(test).select("key", "city", "yr", "ut", "t_ts", "y", "prediction", "pm25_now", "clim")
    # Online bias correction using only targets already observed at time t (speed-layer drift fix)
    wb = Window.partitionBy("key").orderBy("ut").rangeBetween(-192 * 3600, -24 * 3600)
    ratio = F.sum("y").over(wb) / F.sum("prediction").over(wb)
    pred = pred.withColumn("adaptive", C("prediction") * F.least(F.lit(2.0), F.greatest(F.lit(0.5), F.coalesce(ratio, F.lit(1.0))))).cache()
    ybar = pred.agg(F.avg("y")).first()[0]
    metrics = {"model": metric_block(pred, "prediction", ybar), "adaptive": metric_block(pred, "adaptive", ybar),
               "persistence": metric_block(pred, "pm25_now", ybar), "climatology": metric_block(pred, "clim", ybar)}
    by_year = [{"yr": r["yr"], "n": r["n"], "model": clean_value(r["m"], 3), "adaptive": clean_value(r["a"], 3),
                "persistence": clean_value(r["p"], 3), "climatology": clean_value(r["c"], 3)}
               for r in pred.groupBy("yr").agg(F.count(F.lit(1)).alias("n"), F.avg(F.abs(C("y") - C("prediction"))).alias("m"),
                                                F.avg(F.abs(C("y") - C("adaptive"))).alias("a"), F.avg(F.abs(C("y") - C("pm25_now"))).alias("p"),
                                                F.avg(F.abs(C("y") - C("clim"))).alias("c")).orderBy("yr").collect()]
    imp = model.stages[-1].featureImportances.toArray()
    importance = sorted(({"feature": f, "value": round(float(v), 4)} for f, v in zip(feats, imp)),
                        key=lambda d: -d["value"])
    per_city = [{"city": r["city"], "n": r["n"], "mae_model": clean_value(r["mae_model"], 3),
                 "mae_persistence": clean_value(r["mae_persistence"], 3)}
                for r in pred.groupBy("city").agg(F.count(F.lit(1)).alias("n"),
                                                  F.avg(F.abs(C("y") - C("adaptive"))).alias("mae_model"),
                                                  F.avg(F.abs(C("y") - C("pm25_now"))).alias("mae_persistence"))
                             .orderBy("city").collect()]
    yrs = lambda d: "{}-{}".format(*d.agg(F.min("yr"), F.max("yr")).first())
    out = {"model": "GBTRegressor (Spark MLlib)", "horizon_h": HORIZON_H, "train_years": yrs(train),
           "test_years": yrs(test), "n_train": n_train, "n_test": n_test, "metrics": metrics,
           "alert": alert_block(pred), "by_year": by_year, "importance": importance, "per_city": per_city}
    OUT.mkdir(parents=True, exist_ok=True)
    (OUT / "forecast_metrics.json").write_text(json.dumps(out, indent=2, allow_nan=False))

    # A short actual-vs-forecast sample (last 14 days of the test period, busiest city) for the charts
    top = pred.groupBy("city").count().orderBy(F.desc("count")).first()["city"]
    last = pred.filter(C("city") == top).agg(F.max("ut")).first()[0]
    (pred.filter((C("city") == top) & (C("ut") > last - 14 * 86400))
         .select("city", F.date_format("t_ts", "yyyy-MM-dd HH:mm").alias("ts"), "y", "prediction", "adaptive",
                 C("pm25_now").alias("persistence"), C("clim").alias("climatology"))
         .orderBy("ts").toPandas().round(2).to_csv(OUT / "forecast_sample.csv", index=False))
    if not args.no_save:
        model.write().overwrite().save(str(MODELS / "gbt_pm25_24h"))

    m = metrics
    print(f"MAE model {m['model']['mae']} | adaptive {m['adaptive']['mae']} | persistence {m['persistence']['mae']} | climatology "
          f"{m['climatology']['mae']} | alert recall {out['alert']['recall']} ({time.time() - t0:.0f}s)")
    spark.stop()


if __name__ == "__main__":
    main()
