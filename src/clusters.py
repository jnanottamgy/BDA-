"""City "pollution personalities": Spark MLlib K-means on each city's pollution profile.

Profile per city (cities with > 1000 rows): the 12 calendar-month mean PM2.5 values divided by the
city's overall mean (the seasonal *shape*), log of the mean PM2.5 (the *level*), the PM2.5/PM10 ratio
(fine vs coarse dust) and the diurnal amplitude (max / min hour-of-day mean). Standardized, then
k = 2..6 is chosen by the silhouette score (ClusteringEvaluator).

Run:  python src/clusters.py      -> output/clusters.csv, output/clusters.json
"""
import json

from pyspark.ml import Pipeline
from pyspark.ml.clustering import KMeans
from pyspark.ml.evaluation import ClusteringEvaluator
from pyspark.ml.feature import StandardScaler, VectorAssembler
from pyspark.sql import functions as F

from common import clean_value, get_clean, spark_session
from config import OUT

C = F.col
MONTHS = [f"m{m:02d}" for m in range(1, 13)]
FEATURES = MONTHS + ["log_mean", "ratio", "diurnal_amp"]


def city_profiles(df):
    d = df.filter(C("city").isNotNull() & C("pm25").isNotNull())
    ratio = F.when((C("pm25") > 0) & (C("pm25") <= C("pm10")), C("pm25") / C("pm10"))
    overall = (d.groupBy("city").agg(F.avg("pm25").alias("mean_pm25"), F.avg(ratio).alias("ratio"),
                                     F.count(F.lit(1)).alias("n"))
                .filter(C("n") > 1000))
    months = d.groupBy("city").pivot("mo", list(range(1, 13))).agg(F.avg("pm25"))
    months = months.select("city", *[C(str(m)).alias(MONTHS[m - 1]) for m in range(1, 13)])
    hourly = (d.groupBy("city", "hr").agg(F.avg("pm25").alias("h"))
               .groupBy("city").agg((F.max("h") / F.min("h")).alias("diurnal_amp")))
    p = overall.join(months, "city").join(hourly, "city")
    gratio = p.agg(F.avg("ratio")).first()[0] or 0.5
    for m in MONTHS:                                        # seasonal shape: month mean / overall mean (1.0 if missing)
        p = p.withColumn(m, F.coalesce(C(m) / C("mean_pm25"), F.lit(1.0)))
    return (p.withColumn("log_mean", F.log(C("mean_pm25")))
             .withColumn("ratio", F.coalesce(C("ratio"), F.lit(float(gratio))))
             .withColumn("diurnal_amp", F.coalesce(C("diurnal_amp"), F.lit(1.0))))


def main():
    spark = spark_session("AirScope-Clusters")
    df, _ = get_clean(spark)
    prof = city_profiles(df).cache()
    n = prof.count()
    OUT.mkdir(parents=True, exist_ok=True)
    if n < 3:
        (OUT / "clusters.json").write_text(json.dumps({"k": None, "silhouette_by_k": {}, "assignments": [],
                                                       "note": f"only {n} cities: need 3 or more"}, indent=2))
        print(f"Only {n} cities with enough data; clustering skipped.")
        spark.stop()
        return

    prep = Pipeline(stages=[VectorAssembler(inputCols=FEATURES, outputCol="raw"),
                            StandardScaler(inputCol="raw", outputCol="features", withMean=True, withStd=True)]).fit(prof)
    data = prep.transform(prof).cache()
    evaluator = ClusteringEvaluator(featuresCol="features", predictionCol="cluster")
    sil, models = {}, {}
    for k in range(2, min(6, n - 1) + 1):
        model = KMeans(featuresCol="features", predictionCol="cluster", k=k, seed=42, maxIter=50).fit(data)
        s = evaluator.evaluate(model.transform(data))
        sil[str(k)], models[k] = round(s, 4), model
    best = max(models, key=lambda k: (sil[str(k)], -k))          # highest silhouette; smaller k on a tie
    res = models[best].transform(data)

    # Number clusters by level (0 = cleanest) so the labels are stable and easy to read
    order = (res.groupBy("cluster").agg(F.avg("mean_pm25").alias("lvl")).orderBy("lvl").collect())
    relabel = {r["cluster"]: i for i, r in enumerate(order)}
    rows = res.select("city", "cluster", "mean_pm25", "ratio", "diurnal_amp", *MONTHS).orderBy("mean_pm25").collect()
    table = [{**{k: clean_value(v, 4) for k, v in r.asDict().items()}, "cluster": relabel[r["cluster"]]} for r in rows]

    import pandas as pd
    pd.DataFrame(table).to_csv(OUT / "clusters.csv", index=False)
    summary = []
    for c in sorted(set(t["cluster"] for t in table)):
        members = [t for t in table if t["cluster"] == c]
        summary.append({"cluster": c, "cities": [t["city"] for t in members],
                        "mean_pm25": round(sum(t["mean_pm25"] for t in members) / len(members), 2),
                        "ratio": round(sum(t["ratio"] for t in members) / len(members), 3),
                        "diurnal_amp": round(sum(t["diurnal_amp"] for t in members) / len(members), 3),
                        "winter_vs_monsoon": round(sum((t["m01"] + t["m12"]) / max(1e-9, t["m07"] + t["m08"])
                                                       for t in members) / len(members), 2)})
    out = {"k": best, "silhouette_by_k": sil, "features": FEATURES,
           "assignments": [{"city": t["city"], "cluster": t["cluster"]} for t in table], "summary": summary}
    (OUT / "clusters.json").write_text(json.dumps(out, indent=2))
    print(f"k = {best} (silhouette {sil[str(best)]}); " +
          "; ".join(f"C{s['cluster']}: {', '.join(s['cities'])}" for s in summary))
    spark.stop()


if __name__ == "__main__":
    main()
