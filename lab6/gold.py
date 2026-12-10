from __future__ import annotations

import pyarrow as pa

from lib import config
from lib.stacks import gold_sql


def _records(rows) -> list[dict]:
    out = []
    for r in rows:
        med = r["median_salary"]
        out.append(
            {
                "skills": r["skills"],
                "stack_size": int(r["stack_size"]),
                "vacancies": int(r["vacancies"]),
                "with_salary": int(r["with_salary"]),
                "median_salary": None if med is None else float(med),
            }
        )
    return out


def _print_top(records: list[dict], size: int, n: int) -> None:
    label = {1: "одиночные", 2: "пары", 3: "тройки"}[size]
    top = sorted(
        (r for r in records if r["stack_size"] == size),
        key=lambda r: (-r["vacancies"], r["skills"]),
    )[:n]
    print(f"\n=== топ-{n} {label} (stack_size={size}) ===")
    for i, r in enumerate(top, 1):
        med = "null" if r["median_salary"] is None else f"{r['median_salary']:.0f}"
        print(
            f"  {i:2d}. vacancies={r['vacancies']:4d}  "
            f"with_salary={r['with_salary']:4d}  median={med:>8}  {r['skills']}"
        )


def _write(records: list[dict]) -> None:
    arrow = pa.Table.from_pylist(
        records,
        schema=pa.schema(
            [
                ("skills", pa.string()),
                ("stack_size", pa.int32()),
                ("vacancies", pa.int64()),
                ("with_salary", pa.int64()),
                ("median_salary", pa.float64()),
            ]
        ),
    )
    cat = config.catalog()
    config.ensure_namespace(cat, "gold")
    if cat.table_exists(config.GOLD_TABLE):
        cat.drop_table(config.GOLD_TABLE)

    from pyiceberg.schema import Schema
    from pyiceberg.types import DoubleType, IntegerType, LongType, NestedField, StringType

    table = cat.create_table(
        config.GOLD_TABLE,
        schema=Schema(
            NestedField(1, "skills", StringType(), required=False),
            NestedField(2, "stack_size", IntegerType(), required=False),
            NestedField(3, "vacancies", LongType(), required=False),
            NestedField(4, "with_salary", LongType(), required=False),
            NestedField(5, "median_salary", DoubleType(), required=False),
        ),
    )
    table.append(arrow)
    snap = table.current_snapshot()
    table.manage_snapshots().create_tag(snap.snapshot_id, "hw3").commit()
    print(f"таблица Iceberg: {config.GOLD_TABLE}")
    print(f"location: {table.location()}")
    print(f"snapshot_id: {snap.snapshot_id}")
    print(f"метка снапшота: hw3 -> {snap.snapshot_id}")


def main() -> None:
    spark = config.spark_session("lab6-gold", with_iceberg_sql=True)
    spark.sparkContext.setLogLevel("ERROR")
    try:
        n_silver = spark.sql("SELECT count(*) c FROM local.silver.vacancies").collect()[0]["c"]
        print(f"silver строк: {int(n_silver)}")
        records = _records(spark.sql(gold_sql(config.SALARY_SUPPORT_HW3)).collect())
    finally:
        config.stop_spark(spark)

    print(f"уникальных стеков: {len(records)}")
    print(f"порог медианы: {config.SALARY_SUPPORT_HW3}")
    _write(records)
    for size in (1, 2, 3):
        _print_top(records, size, config.TOP_N)


if __name__ == "__main__":
    main()
