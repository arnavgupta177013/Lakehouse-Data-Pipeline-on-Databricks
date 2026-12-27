"""Gold layer: business-ready aggregates built from silver."""
from pyspark.sql import SparkSession
from pyspark.sql import functions as F

from src import config, storage


def run(spark: SparkSession) -> None:
    silver = storage.read(spark, config.SILVER)

    hourly = silver.groupBy("pickup_date", "pickup_hour").agg(
        F.count("*").alias("trips"),
        F.round(F.avg("trip_distance"), 2).alias("avg_distance_mi"),
        F.round(F.avg("trip_duration_min"), 2).alias("avg_duration_min"),
        F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        F.round(F.avg("tip_pct"), 2).alias("avg_tip_pct"),
    )

    zone_daily = silver.groupBy("pickup_zone_id", "pickup_date").agg(
        F.count("*").alias("trips"),
        F.round(F.sum("total_amount"), 2).alias("total_revenue"),
        F.round(F.avg("fare_amount"), 2).alias("avg_fare"),
    )

    for df, name in [(hourly, config.GOLD_HOURLY), (zone_daily, config.GOLD_ZONE_DAILY)]:
        storage.write(df, name)
        print(f"[gold] wrote {name}: {storage.read(spark, name).count():,} rows")
