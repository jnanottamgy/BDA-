"""Builds the IEEE paper's figures (vector PDF, column-sized) and results.tex (number macros)
from the real pipeline outputs in ../output/.   Run:  python paper/make_assets.py
"""
import csv, json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt

ROOT = Path(__file__).resolve().parents[1]
OUT, FIG = ROOT / "output", Path(__file__).resolve().parent / "fig"
FIG.mkdir(exist_ok=True)
J = lambda f: json.loads((OUT / f).read_text())
ins, fm, cx, cl, env, dq = J("insights.json"), J("forecast_metrics.json"), J("complexity.json"), J("clusters.json"), J("benchmark_env.json"), J("data_quality.json")
bench = [{k: float(v) for k, v in r.items()} for r in csv.DictReader(open(OUT / "benchmark.csv"))]

plt.rcParams.update({"font.family": "serif", "font.serif": ["Liberation Serif", "Nimbus Roman", "Times New Roman"],
                     "font.size": 7, "axes.titlesize": 7.5, "axes.labelsize": 7, "legend.fontsize": 6.2,
                     "xtick.labelsize": 6.3, "ytick.labelsize": 6.3, "pdf.fonttype": 42, "ps.fonttype": 42,
                     "axes.linewidth": 0.6, "mathtext.fontset": "stix", "lines.linewidth": 1.0, "savefig.bbox": "tight", "savefig.pad_inches": 0.02})
BANDS = [(30, "#16a34a"), (60, "#84cc16"), (90, "#eab308"), (120, "#f97316"), (250, "#dc2626"), (1e9, "#7f1d1d")]
band_c = lambda v: next(c for m, c in BANDS if v <= m)
MON = ["Jan", "Feb", "Mar", "Apr", "May", "Jun", "Jul", "Aug", "Sep", "Oct", "Nov", "Dec"]

# Fig: monthly trend (single column)
m = [r for r in ins["monthly"] if r["pm25"] is not None]
x = [r["yr"] + (r["mo"] - 0.5) / 12 for r in m]
fig, ax = plt.subplots(figsize=(3.45, 1.55))
ax.axvspan(2020 + 2.8 / 12, 2020 + 5 / 12, color="#dc2626", alpha=0.12, lw=0, label="Lockdown (Mar–May 2020)")
ax.plot(x, [r["pm10"] for r in m], color="#f97316", lw=0.9, ls="--", label="PM10")
ax.plot(x, [r["pm25"] for r in m], color="#1d4ed8", lw=1.1, label="PM2.5")
ax.set_ylabel("µg/m³"); ax.set_xlim(2015, 2020.55); ax.grid(alpha=0.3, lw=0.4); ax.legend(ncol=3, loc="upper right", frameon=False)
ax.set_ylim(0, max(r["pm10"] or 0 for r in m) * 1.18)
fig.savefig(FIG / "monthly.pdf"); plt.close(fig)

# Fig: hour of day + season (single column, two panels)
h = ins["hourly"]; seas = {s["season"]: s for s in ins["season"]}; order = ["Winter", "Summer", "Monsoon", "Post-monsoon"]
fig, ax = plt.subplots(1, 2, figsize=(3.45, 1.45), gridspec_kw={"width_ratios": [1.5, 1]})
ax[0].plot([r["hr"] for r in h], [r["pm25"] for r in h], color="#1d4ed8", marker="o", ms=2)
ax[0].set_xticks(range(0, 24, 4)); ax[0].set_xlabel("Hour of day"); ax[0].set_ylabel("PM2.5 (µg/m³)"); ax[0].grid(alpha=0.3, lw=0.4); ax[0].set_title("(a) Diurnal cycle")
vals = [seas[s]["pm25"] for s in order]
ax[1].bar(["Win", "Sum", "Mon", "Post"], vals, color=[band_c(v) for v in vals], width=0.65)
for i, v in enumerate(vals): ax[1].text(i, v + 2, f"{v:.0f}", ha="center", fontsize=6)
ax[1].set_ylim(0, max(vals) * 1.18); ax[1].set_title("(b) Season"); ax[1].grid(axis="y", alpha=0.3, lw=0.4)
fig.tight_layout(w_pad=0.6); fig.savefig(FIG / "hour_season.pdf"); plt.close(fig)

# Fig: city ranking (single column)
c = sorted(ins["city"], key=lambda r: r["pm25"])
fig, ax = plt.subplots(figsize=(3.45, 3.15))
ax.barh([r["city"] for r in c], [r["pm25"] for r in c], color=[band_c(r["pm25"]) for r in c], height=0.72)
ax.axvline(40, color="k", ls=":", lw=0.8); ax.text(41, 0.2, "NAAQS annual (40)", fontsize=5.8)
ax.set_xlabel("Mean PM2.5 (µg/m³), 2015–2020"); ax.grid(axis="x", alpha=0.3, lw=0.4); ax.tick_params(axis="y", labelsize=5.9); ax.margins(y=0.01)
fig.savefig(FIG / "cities.pdf"); plt.close(fig)

# Fig: lockdown (double column)
LA = next(r for r in ins["lockdown"] if r["period"] == "2017-2019"); LB = next(r for r in ins["lockdown"] if r["period"] == "2020"); P = ins["lockPols"]
fig, ax = plt.subplots(1, 2, figsize=(7.05, 1.95), gridspec_kw={"width_ratios": [1, 1.25]})
w = 0.38
ax[0].bar([i - w / 2 for i in range(len(P))], [LA[p] for p in P], w, color="#94a3b8", label="Mar–May 2017–2019")
ax[0].bar([i + w / 2 for i in range(len(P))], [LB[p] for p in P], w, color="#1d4ed8", label="Mar–May 2020")
for i, p in enumerate(P): ax[0].text(i, max(LA[p], LB[p]) + 4, f"{100 * (LB[p] / LA[p] - 1):+.1f}%", ha="center", fontsize=6, fontweight="bold")
ax[0].set_xticks(range(len(P))); ax[0].set_xticklabels(P); ax[0].set_ylabel("Mean (µg/m³; CO mg/m³)"); ax[0].legend(frameon=False, loc="upper right")
ax[0].set_ylim(0, max(LA[p] for p in P) * 1.2); ax[0].set_title("(a) All station-hours"); ax[0].grid(axis="y", alpha=0.3, lw=0.4)
lc = ins["lockCity"]
ax[1].bar([r["city"] for r in lc], [r["chg"] for r in lc], color=["#16a34a" if r["chg"] < 0 else "#dc2626" for r in lc])
ax[1].axhline(0, color="k", lw=0.6); ax[1].set_ylabel("Change in PM2.5 (%)"); ax[1].tick_params(axis="x", rotation=60, labelsize=5.6)
ax[1].set_title("(b) Per city (>200 readings in each period)"); ax[1].grid(axis="y", alpha=0.3, lw=0.4)
fig.tight_layout(w_pad=1.0); fig.savefig(FIG / "lockdown.pdf"); plt.close(fig)

# Fig: Diwali (single column)
dh = ins["diwaliHourly"]
fig, ax = plt.subplots(figsize=(3.45, 1.45))
ax.axvspan(0, 48, color="#f97316", alpha=0.13, lw=0, label="Diwali day and next day")
ax.plot([r["off"] for r in dh], [r["pm25"] for r in dh], color="#7c3aed", lw=1)
ax.set_xticks(range(-72, 73, 24)); ax.set_xticklabels(["D−3", "D−2", "D−1", "D", "D+1", "D+2", "D+3"])
ax.set_ylabel("PM2.5 (µg/m³)"); ax.set_xlabel("Hours relative to 00:00 on Diwali day"); ax.grid(alpha=0.3, lw=0.4); ax.legend(frameon=False, loc="upper left")
fig.savefig(FIG / "diwali.pdf"); plt.close(fig)

# Fig: forecast (single column, two panels)
M = fm["metrics"]; names = [("model", "GBT"), ("adaptive", "GBT+OC"), ("persistence", "Persist."), ("climatology", "Clim.")]
cols = {"model": "#93c5fd", "adaptive": "#1d4ed8", "persistence": "#94a3b8", "climatology": "#cbd5e1"}
fig, ax = plt.subplots(1, 2, figsize=(3.45, 1.6), gridspec_kw={"width_ratios": [1.15, 1]})
xs = range(len(names)); w = 0.4
ax[0].bar([i - w / 2 for i in xs], [M[k]["mae"] for k, _ in names], w, color=[cols[k] for k, _ in names], edgecolor="k", lw=0.3, label="MAE")
ax[0].bar([i + w / 2 for i in xs], [M[k]["rmse"] for k, _ in names], w, color=[cols[k] for k, _ in names], edgecolor="k", lw=0.3, hatch="////", label="RMSE")
ax[0].set_xticks(list(xs)); ax[0].set_xticklabels([n for _, n in names], fontsize=5.8); ax[0].set_ylabel("Error (µg/m³)"); ax[0].set_title("(a) Test 2019–2020")
ax[0].legend(frameon=False, fontsize=5.8, loc="upper left"); ax[0].set_ylim(0, max(M[k]["rmse"] for k, _ in names) * 1.25); ax[0].grid(axis="y", alpha=0.3, lw=0.4)
by = fm["by_year"]; yrs = [str(r["yr"]) for r in by]; w = 0.26
for j, (k, n) in enumerate([("model", "GBT"), ("adaptive", "GBT+OC"), ("persistence", "Persist.")]):
    ax[1].bar([i + (j - 1) * w for i in range(len(by))], [r[k] for r in by], w, color=cols[k], edgecolor="k", lw=0.3, label=n)
ax[1].set_xticks(range(len(by))); ax[1].set_xticklabels(yrs); ax[1].set_ylabel("MAE (µg/m³)"); ax[1].set_title("(b) MAE by test year")
ax[1].legend(frameon=False, fontsize=5.6, loc="upper right"); ax[1].set_ylim(0, max(r["persistence"] for r in by) * 1.35); ax[1].grid(axis="y", alpha=0.3, lw=0.4)
fig.tight_layout(w_pad=0.5); fig.savefig(FIG / "forecast.pdf"); plt.close(fig)

# Fig: time and space complexity (double column, four panels)
mem = cx["memory"]
fig, ax = plt.subplots(1, 4, figsize=(7.05, 1.6), gridspec_kw={"width_ratios": [1.1, 0.85, 1.1, 0.85]})
rows = [b["rows"] / 1e6 for b in bench]
ax[0].plot(rows, [b["pandas_s"] for b in bench], "o-", color="#dc2626", ms=3, label="Pandas")
ax[0].plot(rows, [b["spark_s"] for b in bench], "s-", color="#1d4ed8", ms=3, label="PySpark")
ax[0].set_xlabel("Rows (millions)"); ax[0].set_ylabel("Query time (s)"); ax[0].set_ylim(0, 1.75); ax[0].legend(frameon=False); ax[0].set_title("(a) Time vs size"); ax[0].grid(alpha=0.3, lw=0.4)
ax[1].bar([f"{int(b['fraction'] * 100)}%" for b in bench], [b["speedup"] for b in bench], color="#7c3aed", width=0.6)
ax[1].axhline(1, color="k", ls="--", lw=0.6); ax[1].set_ylim(0, 1.15); ax[1].set_title("(b) Speedup $T_P/T_S$"); ax[1].grid(axis="y", alpha=0.3, lw=0.4)
for i, b in enumerate(bench): ax[1].text(i, b["speedup"] + 0.03, f"{b['speedup']:.2f}", ha="center", fontsize=6)
rm = [r["rows"] / 1e6 for r in mem]
ax[2].plot(rm, [r["pandas_mb"] for r in mem], "o-", color="#dc2626", ms=3, label="Pandas (deep)")
ax[2].plot(rm, [r["spark_cache_mb"] for r in mem], "s-", color="#1d4ed8", ms=3, label="Spark cache")
ax[2].set_xlabel("Rows (millions)"); ax[2].set_ylabel("Memory (MB)"); ax[2].set_ylim(0, 450); ax[2].legend(frameon=False); ax[2].set_title("(c) Memory vs size"); ax[2].grid(alpha=0.3, lw=0.4)
ax[3].bar(["CSV", "Parquet"], [cx["csv_mb"], cx["parquet_mb"]], color=["#94a3b8", "#7c3aed"], width=0.6)
for i, v in enumerate([cx["csv_mb"], cx["parquet_mb"]]): ax[3].text(i, v + 4, f"{v:.1f}", ha="center", fontsize=6)
ax[3].set_ylabel("Size on disk (MB)"); ax[3].set_ylim(0, 245); ax[3].set_title("(d) Storage"); ax[3].grid(axis="y", alpha=0.3, lw=0.4)
fig.tight_layout(w_pad=0.6); fig.savefig(FIG / "complexity.pdf"); plt.close(fig)

# ------------------------------------------------------------------ results.tex (number macros)
Q = ins["quality"]; f = lambda v, d=1: (f"{v:,.{d}f}" if v >= 0 else "$-$" + f"{-v:,.{d}f}"); n = lambda v: f"{int(v):,}"
hs = sorted(h, key=lambda r: r["pm25"]); mm = sorted(m, key=lambda r: r["pm25"])
lockchg = {p: 100 * (LB[p] / LA[p] - 1) for p in P}
dw = ins["diwali"]; dwm = sum(r["chg"] for r in dw) / len(dw); srt = sorted(r["chg"] for r in dw); dwmed = (srt[(len(srt) - 1) // 2] + srt[len(srt) // 2]) / 2
peak = max(ins["diwaliHourly"], key=lambda r: r["pm25"]); S = ins["sensorSummary"]; sens = ins["sensors"]
tot, sev, good = {}, {}, {}
for r in ins["aqi"]:
    tot[r["city"]] = tot.get(r["city"], 0) + r["n"]
    if r["bucket"] == "Severe": sev[r["city"]] = sev.get(r["city"], 0) + r["n"]
    if r["bucket"] == "Good": good[r["city"]] = good.get(r["city"], 0) + r["n"]
sevtop = sorted(tot, key=lambda k: -sev.get(k, 0) / tot[k])
days = sum(r["days"] for r in ins["daily"]); vp = sum(r["vpoor"] + r["sev"] for r in ins["daily"])
cities = ins["city"]; b = {x["fraction"]: x for x in bench}; m100 = next(r for r in mem if r["fraction"] == 1.0)
by = {r["yr"]: r for r in fm["by_year"]}
mac = {
    "NRaw": n(Q["rawN"]), "NClean": n(Q["cleanN"]), "NDrop": n(Q["invalidDropped"]), "NDup": n(Q["dupRemoved"]), "PctKept": f(100 * Q["cleanN"] / Q["rawN"]),
    "PctDrop": f(100 * Q["invalidDropped"] / Q["rawN"]), "NStValid": str(Q["span"]["k"]), "NCities": str(Q["span"]["c"]),
    "CompPMtf": f(Q["completeness"]["PM2.5"]), "CompPMten": f(Q["completeness"]["PM10"]), "CompNOtwo": f(Q["completeness"]["NO2"]), "CompCO": f(Q["completeness"]["CO"]),
    "CompOthree": f(Q["completeness"]["O3"]), "CompNHthree": f(Q["completeness"]["NH3"]), "CompXyl": f(Q["completeness"]["Xylene"]), "CompNOx": f(Q["completeness"]["NOx"]),
    "CleanSec": f(dq["pipeline_seconds"]), "CsvMB": f(cx["csv_mb"]), "PqMB": f(cx["parquet_mb"]), "PqRatio": f(cx["csv_mb"] / cx["parquet_mb"]), "PqPct": f(100 * cx["parquet_vs_csv"]),
    "MeanPMtf": f(ins["overall"]["pm25"]), "MeanPMten": f(ins["overall"]["pm10"]),
    "Winter": f(seas["Winter"]["pm25"]), "Postmon": f(seas["Post-monsoon"]["pm25"]), "Summer": f(seas["Summer"]["pm25"]), "Monsoon": f(seas["Monsoon"]["pm25"]),
    "WinMonRatio": f(seas["Winter"]["pm25"] / seas["Monsoon"]["pm25"]),
    "HrMin": f"{hs[0]['hr']:02d}:00", "HrMinVal": f(hs[0]["pm25"]), "HrMax": f"{hs[-1]['hr']:02d}:00", "HrMaxVal": f(hs[-1]["pm25"]),
    "MonMax": f"{MON[mm[-1]['mo'] - 1]} {mm[-1]['yr']}", "MonMaxVal": f(mm[-1]["pm25"]), "MonMin": f"{MON[mm[0]['mo'] - 1]} {mm[0]['yr']}", "MonMinVal": f(mm[0]["pm25"]),
    "CityOne": cities[0]["city"], "CityOneVal": f(cities[0]["pm25"]), "CityTwo": cities[1]["city"], "CityTwoVal": f(cities[1]["pm25"]),
    "CityThree": cities[2]["city"], "CityThreeVal": f(cities[2]["pm25"]), "CityFour": cities[3]["city"], "CityFourVal": f(cities[3]["pm25"]),
    "CityLast": cities[-1]["city"], "CityLastVal": f(cities[-1]["pm25"]), "NAboveForty": str(sum(1 for x in cities if x["pm25"] > 40)),
    "StOne": ins["station"][0]["station"].replace("&", "\\&"), "StOneVal": f(ins["station"][0]["pm25"]),
    "SevCity": sevtop[0], "SevPct": f(100 * sev.get(sevtop[0], 0) / tot[sevtop[0]]), "GoodCity": max(tot, key=lambda k: good.get(k, 0) / tot[k]),
    "GoodPct": f(100 * max(good.get(k, 0) / tot[k] for k in tot)), "CityDays": n(days), "VPPct": f(100 * vp / days),
    "LkPMtf": f(lockchg["PM2.5"]), "LkPMtfAbs": f(abs(lockchg["PM2.5"])), "LkPMten": f(lockchg["PM10"]), "LkNOtwo": f(lockchg["NO2"]), "LkCO": f(lockchg["CO"]), "LkSOtwo": f(lockchg["SO2"]), "LkOthree": f(lockchg["O3"]),
    "LkNCity": str(len(ins["lockCity"])), "LkNDown": str(sum(1 for r in ins["lockCity"] if r["chg"] < 0)),
    "LkBestCity": ins["lockCity"][0]["city"], "LkBest": f(ins["lockCity"][0]["chg"]), "LkUpCity": ins["lockCity"][-1]["city"], "LkUp": f(ins["lockCity"][-1]["chg"]),
    "DwN": str(len(dw)), "DwMean": f(dwm), "DwMed": f(dwmed), "DwPeak": f(peak["pm25"]), "DwPeakH": str(peak["off"]),
    "SnSeries": str(S["series"]), "SnFlatSeries": str(sum(1 for s in sens if s["flatHours"] > 0)), "SnFlatH": n(S["flatHours"]), "SnSpikeSeries": str(sum(1 for s in sens if s["spikes"] > 0)),
    "SnSpikes": n(S["spikes"]), "SnAvg": f(S["avgScore"]), "SnBelowSeventy": str(sum(1 for s in sens if s["score"] < 70)),
    "NTrain": n(fm["n_train"]), "NTest": n(fm["n_test"]),
    "RMSEGain": f(100 * (1 - M["model"]["rmse"] / M["persistence"]["rmse"])), "MAEGain": f(100 * (1 - M["model"]["mae"] / M["persistence"]["mae"])),
    "AlertP": f(fm["alert"]["precision"], 3), "AlertR": f(fm["alert"]["recall"], 3), "AlertF": f(fm["alert"]["f1"], 3), "AlertN": n(fm["alert"]["support"]),
    "ImpOne": f(100 * fm["importance"][0]["value"]), "ImpTwo": f(100 * fm["importance"][1]["value"]),
    "SilBest": f(cl["silhouette_by_k"][str(cl["k"])], 2), "KBest": str(cl["k"]), "CluZeroN": str(len(cl["summary"][0]["cities"])), "CluOneN": str(len(cl["summary"][1]["cities"])),
    "CluZeroPM": f(cl["summary"][0]["mean_pm25"]), "CluOnePM": f(cl["summary"][1]["mean_pm25"]), "CluZeroWM": f(cl["summary"][0]["winter_vs_monsoon"], 2), "CluOneWM": f(cl["summary"][1]["winter_vs_monsoon"], 2),
    "CluZeroCities": ", ".join(cl["summary"][0]["cities"]),
    "BRows": n(b[1.0]["rows"]), "BPandasFull": f(b[1.0]["pandas_s"], 2), "BSparkFull": f(b[1.0]["spark_s"], 2), "BSpQ": f(b[0.25]["speedup"], 2), "BSpH": f(b[0.5]["speedup"], 2), "BSpF": f(b[1.0]["speedup"], 2),
    "BDiff": f"{env['q2_max_abs_diff']:.1e}".replace("e-", "\\times10^{-") + "}", "BRuns": str(env["runs"]),
    "MemPandas": f(m100["pandas_mb"]), "MemSpark": f(m100["spark_cache_mb"]), "MemRatio": f(m100["pandas_mb"] / m100["spark_cache_mb"]),
    "BprPandas": f(m100["pandas_bytes_per_row"], 0), "BprSpark": f(m100["spark_bytes_per_row"], 0),
    "PyVer": env["python"], "SparkVer": env["spark"], "PandasVer": env["pandas"],
}
for k in ("model", "adaptive", "persistence", "climatology"):
    t = {"model": "Gbt", "adaptive": "Oc", "persistence": "Per", "climatology": "Cli"}[k]
    mac[f"Mae{t}"], mac[f"Rmse{t}"], mac[f"Rsq{t}"], mac[f"Band{t}"] = f(M[k]["mae"], 2), f(M[k]["rmse"], 2), f(M[k]["r2"], 3), f(100 * M[k]["band_acc"])
for yr, t in ((2019, "A"), (2020, "B")):
    for k, s in (("model", "Gbt"), ("adaptive", "Oc"), ("persistence", "Per"), ("climatology", "Cli")):
        mac[f"Y{t}{s}"] = f(by[yr][k], 2)
    mac[f"Y{t}N"] = n(by[yr]["n"])
for i, r in enumerate(bench):
    t = "ABC"[i]
    mac[f"B{t}Rows"], mac[f"B{t}P"], mac[f"B{t}S"], mac[f"B{t}X"] = n(r["rows"]), f(r["pandas_s"], 3), f(r["spark_s"], 3), f(r["speedup"], 2)
for i, r in enumerate(mem):
    t = "ABC"[i]
    mac[f"M{t}P"], mac[f"M{t}S"] = f(r["pandas_mb"]), f(r["spark_cache_mb"])
lines = ["% Auto-generated by make_assets.py from ../output/*.json - do not edit by hand"] + [f"\\newcommand{{\\{k}}}{{{v}}}" for k, v in mac.items()]
(Path(__file__).resolve().parent / "results.tex").write_text("\n".join(lines) + "\n")
worst = sens[:5]
rows_tex = [f"{w['station'].split(',')[0].replace('&', '\\&')} & {w['city']} & {w['score']} & {w['missingPct']:.1f} & {w['flatHours']:,} & {w['spikes']:,} \\\\" for w in worst]
with open(Path(__file__).resolve().parent / "results.tex", "a") as fh:
    fh.write("\\newcommand{\\SensorRows}{" + " ".join(rows_tex) + "}\n")
print(f"{len(mac)} macros; figures in {FIG}")
