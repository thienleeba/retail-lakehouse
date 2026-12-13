"""Print table history and a time-travel comparison for silver.order_lines."""

from __future__ import annotations

from delta import DeltaTable

from .common import get_spark, path


def main() -> None:
    spark = get_spark()
    p = path("silver/order_lines")
    table = DeltaTable.forPath(spark, p)

    print("\n== silver/order_lines history (latest 10) ==")
    (table.history(10)
        .select("version", "timestamp", "operation", "operationMetrics.numTargetRowsInserted",
                "operationMetrics.numTargetRowsUpdated")
        .show(truncate=False))

    latest = table.history(1).first()["version"]
    print("== time travel: row count and status mix, version 1 vs latest ==")
    for version in sorted({min(1, latest), latest}):
        df = spark.read.format("delta").option("versionAsOf", version).load(p)
        print(f"version {version}: {df.count()} rows")
        df.groupBy("status").count().orderBy("status").show()


if __name__ == "__main__":
    main()
