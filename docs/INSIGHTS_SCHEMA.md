# AirScope data contract: `insights.json` (v2) and `forecast_metrics.json`

AirScope follows a **Lambda architecture**:

| Layer | What runs | Output |
|---|---|---|
| **Batch layer** | PySpark over the CPCB hourly history (`src/insights.py`, `src/ml_forecast.py`) | `output/insights.json`, `output/forecast_metrics.json` |
| **Speed layer** | Live CAMS forecast feed (Open-Meteo API), called from the web app | Live AQI, clean-air windows, weekly action plans |
| **Serving layer** | `app.html` | Loads `insights.json` (or builds the same object in the browser with DuckDB-WASM from the CSV) |

The browser (`app.html` → `R` object) and Spark (`src/insights.py`) produce **the same JSON**.
Either one can feed the dashboard. All concentrations are µg/m³ (CO in mg/m³, as in the CPCB files).
Numbers are plain JSON numbers (floats); years, months, hours and counts are integers.

## Shared definitions

- **Cleaning:** duplicate (`key`, `Datetime`) rows are dropped (first kept). A value outside 0–1000 (PM10 0–2000, CO 0–200) becomes null.
  Rows with no valid timestamp, or with both PM2.5 and PM10 null, are dropped. `key` = `StationId` for `station_hour.csv`, else `City`.
- **Season:** Winter = Dec–Feb, Summer = Mar–May, Monsoon = Jun–Sep, Post-monsoon = Oct–Nov.
- **AQI bands (PM2.5, 24-h, CPCB):** Good ≤30, Satisfactory ≤60, Moderate ≤90, Poor ≤120, Very Poor ≤250, Severe >250.
- **Diwali dates:** 2015-11-11, 2016-10-30, 2017-10-19, 2018-11-07, 2019-10-27.

## `insights.json` keys

| Key | Shape | Definition |
|---|---|---|
| `meta` | `{version:2, source:"browser"\|"spark", generated, file, keyCol}` | Provenance |
| `quality` | `{rawN, dupRemoved, invalidDropped, cleanN, span:{a,b,c,k}, completeness:{<pollutant>:pct}, keyCol}` | `span.a/b` = min/max timestamp text, `c` = cities, `k` = series. Completeness is measured on the raw file (non-blank numeric values ÷ rows × 100) |
| `overall` | `{pm25, pm10}` | Means over clean rows |
| `monthly` | `[{yr, mo, pm25, pm10}]` | Ordered by `yr, mo` |
| `yearly` | `[{yr, pm25, pm10}]` | Ordered by `yr` |
| `hourly` | `[{hr, pm25, pm10}]` | 0–23 |
| `season` | `[{season, pm25, pm10}]` | 4 rows |
| `city` | `[{city, pm25, pm10, no2, ratio, n}]` | Cities with `n > 1000` rows and non-null PM2.5, ordered by `pm25` desc. `ratio` = mean of PM2.5/PM10 over rows where 0 < PM2.5 ≤ PM10 |
| `station` | `[{station, city, pm25, n}]` | Top 10 by PM2.5 with `n > 1000`; empty for `city_hour.csv` |
| `aqi` | `[{city, bucket, n}]` | Counts of the file's `AQI_Bucket` |
| `lockdown` | `[{period, "PM2.5", "PM10", "NO2", "CO", "SO2", "O3"}]` | Mar–May means; `period` = `"2020"` or `"2017-2019"` |
| `lockPols` | `["PM2.5", …]` | Pollutants present in `lockdown` |
| `lockCity` | `[{city, chg}]` | % change in Mar–May PM2.5 (2020 vs 2017–19), cities with >200 rows in each period, ordered by `chg` |
| `cityMonth` | `[{city, mo, pm25, pm10}]` | City × calendar-month means (all years) |
| `profile` | `[{city, mo, hr, pm25}]` | City × month × hour mean PM2.5 (all years) |
| `daily` | `[{city, yr, days, good, sat, mod, poor, vpoor, sev}]` | Daily mean PM2.5 per city and calendar date, using only days with ≥16 distinct valid hours; counts of days per band |
| `diwali` | `[{yr, date, city, event, base, chg}]` | `event` = mean PM2.5 on D and D+1; `base` = mean over D-7…D-3 and D+3…D+7; `chg` = 100·(event/base − 1). Only city-years with ≥24 event hours and ≥72 base hours |
| `diwaliHourly` | `[{off, pm25}]` | `off` = hours since 00:00 on Diwali day, −72…+71; mean over all cities and years |
| `sensors` | `[{key, city, station, present, expected, missingPct, flatHours, spikes, score}]` | One row per series, ordered by `score` asc (see below) |
| `sensorSummary` | `{series, flatHours, spikes, avgScore}` | Totals and mean score |

### Sensor-health rules (per series `key`, PM2.5)

- `present` = clean rows with non-null PM2.5. `expected` = hours from the first to the last such row, inclusive.
  `missingPct` = 100·(1 − present/expected).
- **Flatline:** a run of ≥6 consecutive hourly readings (each exactly 1 h after the previous) with the identical value.
  `flatHours` = total hours inside such runs.
- **Spike:** a reading > 3× the mean of the previous 24 h (≥12 readings in that window) **and** more than 150 above it. `spikes` = count.
- `score` = 100 − min(40, 0.4·missingPct) − min(40, 2·flatPct) − min(20, 10·spikesPer1000h), rounded and clamped to 0–100,
  where `flatPct` = 100·flatHours/present and `spikesPer1000h` = 1000·spikes/present.

## `forecast_metrics.json` (24-hour-ahead PM2.5 forecast)

Written by `src/ml_forecast.py` (Spark MLlib GBT). The browser's Forecast Lab writes the same shape for its in-browser model.

```json
{
  "model": "GBTRegressor (Spark MLlib)",
  "horizon_h": 24,
  "train_years": "2015-2018", "test_years": "2019-2020",
  "n_train": 0, "n_test": 0,
  "metrics": {
    "model":       {"mae": 0, "rmse": 0, "r2": 0, "band_acc": 0},
    "adaptive":    {"mae": 0, "rmse": 0, "r2": 0, "band_acc": 0},
    "persistence": {"mae": 0, "rmse": 0, "r2": 0, "band_acc": 0},
    "climatology": {"mae": 0, "rmse": 0, "r2": 0, "band_acc": 0}
  },
  "alert": {"threshold": 120, "precision": 0, "recall": 0, "f1": 0, "support": 0},
  "by_year": [{"yr": 2019, "n": 0, "model": 0, "adaptive": 0, "persistence": 0, "climatology": 0}],
  "importance": [{"feature": "pm25_now", "value": 0}],
  "per_city": [{"city": "Delhi", "n": 0, "mae_model": 0, "mae_persistence": 0}]
}
```

- **Target:** PM2.5 exactly 24 h after time *t* (same series).
- **Features at *t*:** PM2.5 now, 24-h and 7-day trailing means, PM10, NO2 and CO now, PM2.5 1 h and 24 h earlier,
  hour/month as sin–cos pairs, day of week, and the city×month×hour climatology from the training years only.
- **Baselines:** persistence (ŷ = PM2.5 at *t*, the same hour one day earlier) and climatology (city×month×hour training mean).
- **`band_acc`:** share of test rows where the predicted and actual AQI bands match. **Alert** = PM2.5 > 120 (Very Poor or worse).
- **`adaptive` (online bias correction, the speed-layer drift fix):** forecast × (Σ actual ÷ Σ forecast) over the same series' targets
  that were already observed at time *t* (feature times *t* − 192 h … *t* − 24 h), clamped to 0.5–2. It needs no retraining and
  adapts within days when the regime shifts (e.g. the 2020 lockdown). **Alert** metrics use the adaptive forecast.
- **`by_year`:** MAE per test year for each forecast. A static model that does well in 2019 and badly in 2020 is showing *concept drift*.
