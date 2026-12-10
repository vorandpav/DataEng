from __future__ import annotations

import shutil
from pathlib import Path

import pyarrow as pa
import pyarrow.parquet as pq
from pyspark.sql import functions as F

from lib import config


def main() -> None:
    spark = config.spark_session("lab6-bronze")
    spark.sparkContext.setLogLevel("WARN")
    print(f"CSV: {config.CSV_PATH}")

    df = (
        spark.read.option("header", True)
        .option("multiLine", True)
        .option("escape", '"')
        .option("quote", '"')
        .csv(str(config.CSV_PATH))
    )
    for col in df.columns:
        df = df.withColumn(col, F.col(col).cast("string"))

    n = df.count()
    print(f"строк в CSV / DataFrame: {n}")
    print(f"колонок: {len(df.columns)}: {df.columns}")

    tmp = config.ROOT / "_tmp_bronze_parquet"
    if tmp.exists():
        shutil.rmtree(tmp)
    df.write.mode("overwrite").parquet(str(tmp))
    spark.stop()

    arrow = pq.read_table(tmp)
    arrays = []
    names = []
    for name in arrow.column_names:
        names.append(name)
        col = arrow.column(name)
        if not pa.types.is_string(col.type) and not pa.types.is_large_string(col.type):
            col = col.cast(pa.string())
        arrays.append(col)
    arrow = pa.table(dict(zip(names, arrays)))

    cat = config.catalog()
    try:
        cat.create_namespace("bronze")
    except Exception:
        pass
    if cat.table_exists(config.BRONZE_TABLE):
        cat.drop_table(config.BRONZE_TABLE)

    from pyiceberg.schema import Schema
    from pyiceberg.types import NestedField, StringType

    fields = [
        NestedField(i + 1, name, StringType(), required=False)
        for i, name in enumerate(arrow.column_names)
    ]
    table = cat.create_table(config.BRONZE_TABLE, schema=Schema(*fields))
    table.append(arrow)

    print(f"таблица Iceberg: {config.BRONZE_TABLE}")
    print(f"location: {table.location()}")
    print(f"записано строк: {len(arrow)}")
    snap = table.current_snapshot()
    if snap:
        print(f"snapshot_id: {snap.snapshot_id}")

    shutil.rmtree(tmp, ignore_errors=True)


if __name__ == "__main__":
    main()
