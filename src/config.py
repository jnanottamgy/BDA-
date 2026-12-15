"""Shared paths and constants for the AirScope batch layer.

DATA and OUT can be overridden with the environment variables AIRSCOPE_DATA and
AIRSCOPE_OUT (the smoke test uses this to work in a temporary folder).
"""
import os
from pathlib import Path

ROOT = Path(__file__).resolve().parents[1]
DATA = Path(os.environ.get("AIRSCOPE_DATA", ROOT / "data"))   # city_hour.csv, or station_hour.csv + stations.csv
OUT = Path(os.environ.get("AIRSCOPE_OUT", ROOT / "output"))
CHARTS = OUT / "charts"
PARQUET = OUT / "clean_parquet"          # "silver" layer: cleaned data, partitioned by year
CLEAN_META = OUT / "clean_meta.json"     # raw-file statistics that go with the Parquet copy
MODELS = OUT / "models"

POLLUTANTS = ["PM2.5", "PM10", "NO", "NO2", "NOx", "NH3", "CO", "SO2", "O3",
              "Benzene", "Toluene", "Xylene"]
# Internal (Spark-friendly) column names: "PM2.5" contains a dot, which Spark treats as a struct path
POL_COL = {"PM2.5": "pm25", "PM10": "pm10", "NO": "no", "NO2": "no2", "NOx": "nox", "NH3": "nh3",
           "CO": "co", "SO2": "so2", "O3": "o3", "Benzene": "benzene", "Toluene": "toluene", "Xylene": "xylene"}
# Plausible physical ranges (µg/m³; CO in mg/m³). Values outside become null.
VALID_RANGE = {p: (0, 1000) for p in POLLUTANTS} | {"PM10": (0, 2000), "CO": (0, 200)}

# CPCB National AQI bands for 24-h PM2.5 (µg/m³): upper edges of Good … Very Poor; above 250 is Severe
AQI_ORDER = ["Good", "Satisfactory", "Moderate", "Poor", "Very Poor", "Severe"]
BAND_EDGES = [30, 60, 90, 120, 250]
ALERT_PM25 = 120          # "Very Poor or worse" alert threshold used by the forecast

SEASON = {12: "Winter", 1: "Winter", 2: "Winter", 3: "Summer", 4: "Summer", 5: "Summer",
          6: "Monsoon", 7: "Monsoon", 8: "Monsoon", 9: "Monsoon", 10: "Post-monsoon", 11: "Post-monsoon"}
LOCKDOWN_MONTHS = [3, 4, 5]
LOCKDOWN_POLLUTANTS = ["PM2.5", "PM10", "NO2", "CO", "SO2", "O3"]

# Diwali (Lakshmi Puja) dates covered by the 2015–2020 CPCB dataset
DIWALI = {2015: "2015-11-11", 2016: "2016-10-30", 2017: "2017-10-19", 2018: "2018-11-07", 2019: "2019-10-27"}

# Forecast experiment: time-based split on the year of the forecast time t
TRAIN_LAST_YEAR = 2018
HORIZON_H = 24
