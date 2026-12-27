"""Central configuration: storage locations and data-quality thresholds.

Environment variables, read when this module is imported:
  PIPELINE_BASE_PATH  local base folder (default: data)
  PIPELINE_RAW_PATH   folder holding the raw Parquet files (default: <base>/raw)
  PIPELINE_SCHEMA     e.g. workspace.lakehouse. When set, layers are saved as tables in
                      that schema (Databricks); otherwise as Delta folders under the base.
"""
import os

BASE_PATH = os.path.abspath(os.environ.get("PIPELINE_BASE_PATH", "data"))

RAW_PATH = os.environ.get("PIPELINE_RAW_PATH") or os.path.join(BASE_PATH, "raw")
LAKEHOUSE_PATH = os.path.join(BASE_PATH, "lakehouse")

SCHEMA = os.environ.get("PIPELINE_SCHEMA", "")

BRONZE = "bronze_trips"
SILVER = "silver_trips"
QUARANTINE = "silver_rejected_trips"
GOLD_HOURLY = "gold_hourly_demand"
GOLD_ZONE_DAILY = "gold_zone_daily"
QUALITY_LOG = "quality_log"

# --- Silver-layer validation rules ---
MIN_PICKUP_DATE = "2015-01-01"   # stray timestamps (e.g. 2002, 2098) exist in raw data
MAX_PICKUP_DATE = "2030-01-01"
MIN_DURATION_MIN = 1.0
MAX_DURATION_MIN = 180.0
MAX_DISTANCE_MI = 100.0
MAX_SPEED_MPH = 80.0
PASSENGER_RANGE = (1, 6)

# Columns that identify a duplicate trip
DEDUPE_KEYS = [
    "vendor_id", "pickup_ts", "dropoff_ts",
    "pickup_zone_id", "dropoff_zone_id", "total_amount",
]
