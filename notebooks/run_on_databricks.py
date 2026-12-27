# Databricks notebook source
# MAGIC %md
# MAGIC # Lakehouse pipeline on Databricks
# MAGIC Works on serverless compute, including Free Edition.
# MAGIC 1. Run the first two cells. They create the schema and a volume called `raw`.
# MAGIC 2. Upload the Yellow Taxi Parquet files to that volume.
# MAGIC 3. Run the rest.

# COMMAND ----------

dbutils.widgets.text("catalog", "workspace")
dbutils.widgets.text("schema", "lakehouse")
catalog = dbutils.widgets.get("catalog")
schema = dbutils.widgets.get("schema")

# COMMAND ----------

raw_path = f"/Volumes/{catalog}/{schema}/raw"
spark.sql(f"CREATE SCHEMA IF NOT EXISTS {catalog}.{schema}")
spark.sql(f"CREATE VOLUME IF NOT EXISTS {catalog}.{schema}.raw")
print(f"Upload the Parquet files to {raw_path}")

# COMMAND ----------

import glob
import os
import sys
import time

files = sorted(glob.glob(f"{raw_path}/*.parquet"))
assert files, f"No .parquet files in {raw_path}. Upload them, then run this cell again."
print("\n".join(files))

# These must be set before the pipeline code is imported.
os.environ["PIPELINE_SCHEMA"] = f"{catalog}.{schema}"
os.environ["PIPELINE_RAW_PATH"] = raw_path

repo = os.getcwd()
while not os.path.isdir(os.path.join(repo, "src")):
    assert repo != os.path.dirname(repo), "Open this notebook from the project's Git folder."
    repo = os.path.dirname(repo)
sys.path.insert(0, repo)

# COMMAND ----------

from src import run_pipeline

start = time.time()
run_pipeline.run(spark)
print(f"Took {time.time() - start:.0f} seconds")

# COMMAND ----------

from src import run_sql

run_sql.run(spark)

# COMMAND ----------

display(spark.table(f"{catalog}.{schema}.gold_hourly_demand").orderBy("pickup_date", "pickup_hour"))
