"""Execute sql/queries.sql against the gold layer and print the results."""
import os

from src import config, storage
from src.spark_session import get_spark

SQL_FILE = os.path.join(os.path.dirname(__file__), "..", "sql", "queries.sql")


def run(spark) -> None:
    with open(SQL_FILE, encoding="utf-8") as f:
        text = f.read().format(
            gold_hourly=storage.sql_ref(config.GOLD_HOURLY),
            gold_zone_daily=storage.sql_ref(config.GOLD_ZONE_DAILY),
            quarantine=storage.sql_ref(config.QUARANTINE),
            quality_log=storage.sql_ref(config.QUALITY_LOG),
        )

    for statement in text.split(";"):
        lines = [ln for ln in statement.splitlines() if not ln.strip().startswith("--")]
        query = "\n".join(lines).strip()
        if query:
            print(f"\n>>> {query.splitlines()[0]} ...")
            spark.sql(query).show(truncate=False)


def main() -> None:
    run(get_spark("lakehouse-sql"))


if __name__ == "__main__":
    main()
