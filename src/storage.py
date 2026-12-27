"""Read and write the pipeline's Delta tables.

Locally each table is a Delta folder. On Databricks each one is a Unity Catalog table,
because tables cannot be stored inside a volume.
"""
import os
from typing import Optional

from pyspark.sql import DataFrame, SparkSession

from src import config


def sql_ref(name: str) -> str:
    """How to refer to a table in SQL."""
    if config.SCHEMA:
        return f"{config.SCHEMA}.{name}"
    return f"delta.`{os.path.join(config.LAKEHOUSE_PATH, name)}`"


def read(spark: SparkSession, name: str) -> DataFrame:
    if config.SCHEMA:
        return spark.table(sql_ref(name))
    return spark.read.format("delta").load(os.path.join(config.LAKEHOUSE_PATH, name))


def write(df: DataFrame, name: str, mode: str = "overwrite", partition_by: Optional[str] = None) -> None:
    writer = df.write.format("delta").mode(mode)
    if mode == "overwrite":
        writer = writer.option("overwriteSchema", "true")
    if partition_by:
        writer = writer.partitionBy(partition_by)
    if config.SCHEMA:
        writer.saveAsTable(sql_ref(name))
    else:
        writer.save(os.path.join(config.LAKEHOUSE_PATH, name))
