"""End-to-end smoke test for the AirScope batch layer, on SYNTHETIC data.

It writes a small city_hour.csv-shaped file into a temporary folder, runs every
pipeline module against it (via AIRSCOPE_DATA / AIRSCOPE_OUT), and checks the outputs.
Nothing is written to the repository's data/ or output/ folders.
The numbers produced here are meaningless: this only proves that the code runs.

Run:  python tests/smoke_test.py            (about 3-6 minutes; needs Java 17+ and pyspark)
      python tests/smoke_test.py --keep     (keep the temp folder to inspect the outputs)
      python tests/smoke_test.py --generate-only DIR   (just write the synthetic CSV into DIR)
"""
import csv
import datetime as dt
import json
import math
import os
import random
import shutil
import subprocess
import sys
import tempfile
import time
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
SRC = ROOT / "src"
CITIES = {"Testpur": 110.0, "Mockabad": 75.0, "Demopur": 45.0, "Samplenagar": 22.0}   # synthetic, not real places
START, END = dt.datetime(2017, 1, 1), dt.datetime(2020, 7, 1)
DIWALI = [dt.date(2017, 10, 19), dt.date(2018, 11, 7), dt.date(2019, 10, 27)]
HEADER = ["City", "Datetime", "PM2.5", "PM10", "NO", "NO2", "NOx", "NH3", "CO", "SO2", "O3",
          "Benzene", "Toluene", "Xylene", "AQI", "AQI_Bucket"]

# Exact defects planted in the file, so the test can check the cleaning arithmetic
N_DUPLICATES = 7          # exact copies of normal rows
N_BAD_TS = 3              # rows whose Datetime cannot be parsed
N_NO_PM = 5               # rows with both PM2.5 and PM10 blank
FLAT = ("Testpur", dt.datetime(2018, 2, 10, 0), 10)        # 10 identical readings in a row
SPIKE = ("Mockabad", dt.datetime(2018, 7, 15, 12))          # one 900 µg/m³ reading in a ~40 µg/m³ month
GAP = ("Demopur", dt.datetime(2019, 3, 1, 0), 48)           # 48 missing hours (rows absent)


def bucket(v):
    for edge, name in [(30, "Good"), (60, "Satisfactory"), (90, "Moderate"), (120, "Poor"), (250, "Very Poor")]:
        if v <= edge:
            return name
    return "Severe"


def generate(folder):
    rnd = random.Random(7)
    folder = Path(folder)
    folder.mkdir(parents=True, exist_ok=True)
    rows, normal_idx = [], []
    gap_end = GAP[1] + dt.timedelta(hours=GAP[2])
    for city, base in CITIES.items():
        t = START
        while t < END:
            if city == GAP[0] and GAP[1] <= t < gap_end:
                t += dt.timedelta(hours=1)
                continue
            season = 1 + 0.6 * math.cos(2 * math.pi * (t.month - 1) / 12)
            diurnal = 1 + 0.25 * math.cos(2 * math.pi * (t.hour - 22) / 24)
            v = base * season * diurnal * rnd.lognormvariate(0, 0.25)
            if t.year == 2020 and (t.month in (4, 5) or (t.month == 3 and t.day >= 25)):
                v *= 0.6                                                     # lockdown dip
            for d in DIWALI:
                if t.date() in (d, d + dt.timedelta(days=1)):
                    v *= 1.8 if 18 <= t.hour or t.hour <= 3 else 1.3            # Diwali-night spike
            v = round(v, 2)
            special = False
            if city == FLAT[0] and FLAT[1] <= t < FLAT[1] + dt.timedelta(hours=FLAT[2]):
                v, special = 55.0, True
            if city == SPIKE[0] and t == SPIKE[1]:
                v, special = 900.0, True
            pm10 = round(v * rnd.uniform(1.6, 2.0), 2)
            no2 = round(v * 0.3 * rnd.uniform(0.8, 1.2), 2)
            co = round(0.4 + v / 100 * rnd.uniform(0.8, 1.2), 2)
            o3 = round(max(5.0, 60 - v * 0.2 + 15 * math.sin(2 * math.pi * (t.hour - 9) / 24)), 2)
            row = [city, t.strftime("%Y-%m-%d %H:%M:%S"), v, pm10, "", no2, "", "", co,
                   round(rnd.uniform(5, 15), 2), o3, "", "", "", round(v), bucket(v)]
            if rnd.random() < 0.02 and not special:
                row[2] = ""                                                  # some missing PM2.5
            if not special:
                normal_idx.append(len(rows))
            rows.append(row)
            t += dt.timedelta(hours=1)
    picks = rnd.sample(normal_idx, N_DUPLICATES + N_NO_PM + 2)
    for i in picks[:N_DUPLICATES]:
        rows.append(list(rows[i]))
    for i in picks[N_DUPLICATES:N_DUPLICATES + N_NO_PM]:
        rows[i][2] = rows[i][3] = ""
    for i in picks[-2:]:
        rows[i][2] = 1500.0                                                  # out of range -> null, row kept
    for k in range(N_BAD_TS):
        rows.append(["Testpur", f"not-a-date-{k}", 50.0, 90.0] + [""] * 10 + [50, "Good"])
    rnd.shuffle(rows)
    path = folder / "city_hour.csv"
    with open(path, "w", newline="", encoding="utf-8") as f:
        w = csv.writer(f)
        w.writerow(HEADER)
        w.writerows(rows)
    return path, len(rows)


SCHEMA_KEYS = ["meta", "quality", "overall", "monthly", "yearly", "hourly", "season", "city", "station", "aqi",
               "lockdown", "lockPols", "lockCity", "cityMonth", "profile", "daily", "diwali", "diwaliHourly",
               "sensors", "sensorSummary"]


def run(step, args, env):
    t = time.time()
    print(f"→ {step} {' '.join(args)}", flush=True)
    r = subprocess.run([sys.executable, str(SRC / step), *args], env=env, cwd=ROOT,
                       capture_output=True, text=True)
    if r.returncode != 0:
        print(r.stdout[-3000:], r.stderr[-6000:], sep="\n")
        raise SystemExit(f"FAILED: {step} (exit {r.returncode})")
    last = [l for l in r.stdout.strip().splitlines() if l.strip()][-1:] or [""]
    print(f"  ok in {time.time() - t:.0f}s  {last[0][:150]}", flush=True)


def check(cond, msg):
    if not cond:
        raise SystemExit(f"CHECK FAILED: {msg}")
    print(f"  ✓ {msg}")


def main():
    if "--generate-only" in sys.argv:
        folder = sys.argv[sys.argv.index("--generate-only") + 1]
        path, n = generate(folder)
        print(f"wrote {n} synthetic rows to {path}")
        return
    tmp = Path(tempfile.mkdtemp(prefix="airscope_smoke_"))
    data, out = tmp / "data", tmp / "output"
    try:
        path, n = generate(data)
        print(f"Synthetic data: {n} rows in {path}")
        env = dict(os.environ, AIRSCOPE_DATA=str(data), AIRSCOPE_OUT=str(out), AIRSCOPE_SHUFFLE="4",
                   AIRSCOPE_BENCH_RUNS="1", AIRSCOPE_DRIVER_MEM="2g", MPLBACKEND="Agg")
        run("spark_pipeline.py", [], env)
        run("insights.py", [], env)
        run("ml_forecast.py", ["--sample", "0.5", "--max-iter", "10", "--max-depth", "4"], env)
        run("clusters.py", [], env)
        run("benchmark.py", [], env)
        run("visualize.py", [], env)

        print("Checks:")
        dq = json.loads((out / "data_quality.json").read_text())
        check(dq["raw_records"] == n, f"raw_records = {n}")
        check(dq["duplicates_removed"] == N_DUPLICATES, f"duplicates_removed = {N_DUPLICATES}")
        check(dq["invalid_dropped"] == N_BAD_TS + N_NO_PM, f"invalid_dropped = {N_BAD_TS + N_NO_PM}")

        ins = json.loads((out / "insights.json").read_text())
        missing = [k for k in SCHEMA_KEYS if k not in ins]
        check(not missing, f"insights.json has all {len(SCHEMA_KEYS)} schema keys {missing or ''}")
        check(ins["meta"]["source"] == "spark" and ins["meta"]["version"] == 2, "meta.source = spark, version 2")
        q = ins["quality"]
        check(q["dupRemoved"] == N_DUPLICATES and q["invalidDropped"] == N_BAD_TS + N_NO_PM,
              "quality counts match the planted defects")
        check(q["cleanN"] == n - N_DUPLICATES - N_BAD_TS - N_NO_PM, "cleanN = raw - duplicates - invalid")
        check(len(ins["city"]) == len(CITIES) and ins["city"][0]["city"] == "Testpur", "city ranking (Testpur first)")
        check(all(0 < c["ratio"] < 1 for c in ins["city"]), "PM2.5/PM10 ratio between 0 and 1")
        check(len(ins["profile"]) == len(CITIES) * 12 * 24, "profile = cities × 12 months × 24 hours")
        check(len(ins["cityMonth"]) == len(CITIES) * 12, "cityMonth = cities × 12 months")
        check(all(d["days"] == d["good"] + d["sat"] + d["mod"] + d["poor"] + d["vpoor"] + d["sev"]
                  for d in ins["daily"]), "daily band counts add up")
        check(ins["lockdown"] and ins["lockPols"][0] == "PM2.5", "lockdown table present")
        check(ins["lockCity"] and all(c["chg"] < 0 for c in ins["lockCity"]), "lockdown lowers PM2.5 in every city")
        check(len(ins["diwali"]) == len(CITIES) * len(DIWALI) and all(d["chg"] > 0 for d in ins["diwali"]),
              "Diwali: 4 cities × 3 years, all show a rise")
        offs = [h["off"] for h in ins["diwaliHourly"]]
        check(offs and min(offs) == -72 and max(offs) == 71, "diwaliHourly spans -72..+71 h")
        sens = {s["key"]: s for s in ins["sensors"]}
        check(sens[FLAT[0]]["flatHours"] >= FLAT[2], f"flatline found in {FLAT[0]} ({sens[FLAT[0]]['flatHours']} h)")
        check(sens[SPIKE[0]]["spikes"] >= 1, f"spike found in {SPIKE[0]} ({sens[SPIKE[0]]['spikes']})")
        check(sens[GAP[0]]["missingPct"] > 0, f"gap found in {GAP[0]} ({sens[GAP[0]]['missingPct']}%)")
        check(all(0 <= s["score"] <= 100 for s in ins["sensors"]), "sensor scores within 0-100")

        fm = json.loads((out / "forecast_metrics.json").read_text())
        check(set(fm["metrics"]) == {"model", "persistence", "climatology"} and fm["n_test"] > 0,
              f"forecast_metrics.json (model MAE {fm['metrics']['model']['mae']}, "
              f"persistence {fm['metrics']['persistence']['mae']})")
        check({"threshold", "precision", "recall", "f1", "support"} <= set(fm["alert"]), "forecast alert block")
        check(fm["importance"] and fm["per_city"], "feature importance + per-city errors")
        cl = json.loads((out / "clusters.json").read_text())
        check(cl["k"] and len(cl["assignments"]) == len(CITIES), f"clusters.json (k = {cl['k']})")
        check((out / "benchmark.csv").exists(), "benchmark.csv")
        charts = sorted(p.name for p in (out / "charts").glob("*.png"))
        check(len(charts) >= 11, f"{len(charts)} charts: {', '.join(charts)}")
        print("\nSMOKE TEST PASSED")
    finally:
        if "--keep" in sys.argv:
            print(f"Outputs kept in {tmp}")
        else:
            shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
