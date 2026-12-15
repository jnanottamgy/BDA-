"""Draw the report charts from the batch-layer outputs into output/charts/.

Each chart is skipped (with a message) when its input file is missing, so this can run after any subset
of the pipeline.  Run: python src/visualize.py
"""
import json

import matplotlib

matplotlib.use("Agg")
import matplotlib.pyplot as plt
import pandas as pd
import seaborn as sns

from config import AQI_ORDER, CHARTS, OUT

sns.set_theme(style="whitegrid")
AQI_COLORS = ["#16a34a", "#84cc16", "#eab308", "#f97316", "#dc2626", "#7f1d1d"]
made, skipped = [], []


def chart(name, *needs):
    """Decorator: run the drawing function only when all input files exist, then save the figure."""
    def wrap(fn):
        missing = [n for n in needs if not (OUT / n).exists()]
        if missing:
            skipped.append(f"{name} (missing {', '.join(missing)})")
            return fn
        try:
            fn()
            plt.tight_layout()
            plt.savefig(CHARTS / f"{name}.png", dpi=160)
            made.append(name)
        except Exception as e:                                   # one bad chart must not stop the others
            skipped.append(f"{name} ({type(e).__name__}: {e})")
        finally:
            plt.close("all")
        return fn
    return wrap


def insights():
    return json.loads((OUT / "insights.json").read_text())


CHARTS.mkdir(parents=True, exist_ok=True)


@chart("01_monthly_trend", "monthly.csv")
def _():
    m = pd.read_csv(OUT / "monthly.csv")
    m["date"] = pd.to_datetime({"year": m.year, "month": m.month, "day": 1})
    plt.figure(figsize=(11, 4))
    plt.plot(m.date, m.pm25, label="PM2.5")
    plt.plot(m.date, m.pm10, label="PM10", alpha=.7)
    plt.axvspan(pd.Timestamp("2020-03-25"), pd.Timestamp("2020-05-31"), color="red", alpha=.12, label="Lockdown")
    plt.ylabel("µg/m³"); plt.title("Monthly average particulate matter"); plt.legend()


@chart("02_hour_of_day", "hourly.csv")
def _():
    h = pd.read_csv(OUT / "hourly.csv")
    plt.figure(figsize=(9, 4))
    sns.lineplot(data=h, x="hour", y="pm25", marker="o", label="PM2.5")
    sns.lineplot(data=h, x="hour", y="pm10", marker="o", label="PM10")
    plt.xticks(range(0, 24, 2)); plt.ylabel("µg/m³"); plt.title("Average pollution by hour of day")


@chart("03_season", "season.csv")
def _():
    s = pd.read_csv(OUT / "season.csv").set_index("season")
    s = s.reindex([x for x in ["Winter", "Summer", "Monsoon", "Post-monsoon"] if x in s.index])
    s.plot.bar(figsize=(7, 4), rot=0); plt.ylabel("µg/m³"); plt.title("Seasonal averages")


@chart("04_cities", "city.csv")
def _():
    c = pd.read_csv(OUT / "city.csv").dropna(subset=["pm25"])
    top = c.head(min(8, (len(c) + 1) // 2))
    tb = pd.concat([top.assign(g="Most polluted"), c.iloc[len(top):].tail(8).assign(g="Least polluted")])
    plt.figure(figsize=(9, 6))
    sns.barplot(data=tb, y="City", x="pm25", hue="g", dodge=False,
                palette={"Most polluted": "#c0392b", "Least polluted": "#27ae60"})
    plt.xlabel("Mean PM2.5 (µg/m³)"); plt.title("Top & bottom cities"); plt.legend(title="")


@chart("05_aqi_distribution", "aqi_bucket.csv")
def _():
    a = pd.read_csv(OUT / "aqi_bucket.csv")
    a = a.groupby(["City", "AQI_Bucket"])["count"].sum().unstack().reindex(columns=AQI_ORDER).fillna(0)
    a = a.div(a.sum(axis=1), axis=0).sort_values("Good")
    a.plot.barh(stacked=True, figsize=(10, 8), color=AQI_COLORS, width=.85)
    plt.xlabel("Share of hours"); plt.title("AQI category distribution by city"); plt.legend(bbox_to_anchor=(1, 1))


@chart("06_lockdown", "lockdown.csv")
def _():
    l = pd.read_csv(OUT / "lockdown.csv")
    avg = l.groupby("period")[["pm25", "pm10", "no2", "co", "o3"]].mean().T
    avg["change_%"] = (avg["2020"] / avg["2017-2019"] - 1) * 100
    avg.to_csv(OUT / "lockdown_summary.csv")
    avg[["2017-2019", "2020"]].plot.bar(figsize=(8, 4), rot=0, color=["#7f8c8d", "#2980b9"])
    for i, v in enumerate(avg["change_%"]):
        plt.text(i, max(avg.iloc[i, :2]) * 1.02, f"{v:+.0f}%", ha="center", fontweight="bold")
    plt.title("Mar–May: 2020 lockdown vs 2017–2019")


@chart("07_benchmark", "benchmark.csv")
def _():
    b = pd.read_csv(OUT / "benchmark.csv")
    fig, ax = plt.subplots(1, 2, figsize=(11, 4))
    ax[0].plot(b.rows, b.pandas_s, "o-", label="Pandas"); ax[0].plot(b.rows, b.spark_s, "o-", label="PySpark")
    ax[0].set(xlabel="Rows", ylabel="Seconds (mean of runs)", title="Runtime vs data size"); ax[0].legend()
    ax[1].bar([f"{int(f * 100)}%" for f in b.fraction], b.speedup, color="#8e44ad"); ax[1].axhline(1, ls="--", c="k")
    ax[1].set(title="Speedup = Pandas ÷ PySpark")


@chart("08_diwali", "insights.json")
def _():
    d = pd.DataFrame(insights()["diwaliHourly"])
    if d.empty:
        raise ValueError("no Diwali data in the file's date range")
    plt.figure(figsize=(11, 4))
    plt.plot(d.off, d.pm25, color="#7c3aed")
    plt.axvspan(0, 48, color="#f97316", alpha=.12, label="Diwali day and the day after")
    plt.xticks(range(-72, 73, 12), [f"{x:+d}h" for x in range(-72, 73, 12)])
    plt.xlabel("Hours from 00:00 on Diwali day"); plt.ylabel("Mean PM2.5 (µg/m³)")
    plt.title("Diwali effect: hourly PM2.5 around Diwali (all cities and years)"); plt.legend()


@chart("09_sensor_health", "insights.json")
def _():
    s = pd.DataFrame(insights()["sensors"]).head(15)
    if s.empty:
        raise ValueError("no sensor rows")
    label = s.apply(lambda r: f"{r['station']} ({r['city']})" if pd.notna(r["station"]) and r["station"] else str(r["key"]),
                    axis=1)
    colors = ["#dc2626" if v < 60 else "#f97316" if v < 80 else "#eab308" if v < 90 else "#16a34a" for v in s.score]
    plt.figure(figsize=(10, max(3, .45 * len(s) + 1)))
    plt.barh(label[::-1], s.score[::-1], color=colors[::-1])
    for i, (sc, fl, sp, mp) in enumerate(zip(s.score[::-1], s.flatHours[::-1], s.spikes[::-1], s.missingPct[::-1])):
        plt.text(sc + 1, i, f"{mp:.0f}% missing · {fl} flat h · {sp} spikes", va="center", fontsize=8)
    plt.xlim(0, 135); plt.xlabel("Sensor health score (0–100)"); plt.title("Least healthy sensor series")


@chart("10_forecast", "forecast_metrics.json")
def _():
    fm = json.loads((OUT / "forecast_metrics.json").read_text())
    names = {"model": "GBT", "adaptive": "GBT + online\ncorrection", "persistence": "Persistence", "climatology": "Climatology"}
    fig, ax = plt.subplots(1, 2, figsize=(12, 4.5))
    keys = [k for k in names if k in fm["metrics"]]
    maes = [fm["metrics"][k]["mae"] for k in keys]
    palette = {"model": "#93c5fd", "adaptive": "#2563eb", "persistence": "#94a3b8", "climatology": "#cbd5e1"}
    bars = ax[0].bar([names[k] for k in keys], maes, color=[palette[k] for k in keys])
    for b, k in zip(bars, keys):
        ax[0].text(b.get_x() + b.get_width() / 2, b.get_height() * 1.01,
                   f"MAE {fm['metrics'][k]['mae']:.1f}\nband acc {fm['metrics'][k]['band_acc'] * 100:.0f}%",
                   ha="center", va="bottom", fontsize=9)
    ax[0].set(ylabel="Mean absolute error (µg/m³)", title=f"{fm['horizon_h']}-h-ahead PM2.5 forecast (test {fm['test_years']})")
    ax[0].set_ylim(0, max(maes) * 1.3)
    imp = pd.DataFrame(fm["importance"]).head(10)[::-1]
    ax[1].barh(imp.feature, imp.value, color="#2563eb"); ax[1].set(title="GBT feature importance", xlabel="importance")


@chart("11_clusters", "clusters.csv")
def _():
    c = pd.read_csv(OUT / "clusters.csv")
    c["winter_vs_monsoon"] = (c.m01 + c.m12) / (c.m07 + c.m08)
    palette = ["#16a34a", "#eab308", "#f97316", "#dc2626", "#7c3aed", "#0ea5e9"]
    plt.figure(figsize=(10, 6))
    for k, g in c.groupby("cluster"):
        plt.scatter(g.mean_pm25, g.winter_vs_monsoon, s=90, color=palette[int(k) % len(palette)], label=f"Cluster {k}")
        for _, r in g.iterrows():
            plt.annotate(r.city, (r.mean_pm25, r.winter_vs_monsoon), xytext=(5, 4), textcoords="offset points", fontsize=8)
    plt.xlabel("Mean PM2.5 (µg/m³)"); plt.ylabel("Winter ÷ monsoon PM2.5 (seasonality)")
    plt.title("City pollution personalities (Spark MLlib K-means)"); plt.legend()


@chart("12_forecast_sample", "forecast_sample.csv")
def _():
    f = pd.read_csv(OUT / "forecast_sample.csv", parse_dates=["ts"])
    plt.figure(figsize=(11, 4))
    plt.plot(f.ts, f.y, color="#0f172a", lw=1.6, label="Actual")
    plt.plot(f.ts, f.prediction, color="#93c5fd", lw=1.2, label="Spark GBT (static)")
    if "adaptive" in f:
        plt.plot(f.ts, f.adaptive, color="#2563eb", lw=1.6, label="GBT + online correction (24 h ahead)")
    plt.plot(f.ts, f.persistence, color="#94a3b8", lw=1, ls="--", label="Persistence")
    plt.ylabel("PM2.5 (µg/m³)"); plt.title(f"Forecast vs actual: {f.city.iloc[0]}, last 14 days of the test period")
    plt.legend()


print(f"Charts written to {CHARTS}: {len(made)} made" + (f"; skipped: {'; '.join(skipped)}" if skipped else ""))
