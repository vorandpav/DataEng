from __future__ import annotations

from lib import config
from lib.stacks import gold_sql


def _state(spark, phase: str) -> None:
    print(f"\n=== Spark SQL [{phase}]: namespaces / tables ===")
    spark.sql("SHOW NAMESPACES IN local").show(truncate=False)
    spark.sql("SHOW TABLES IN local.gold").show(truncate=False)
    print(f"=== Spark SQL [{phase}]: refs ===")
    spark.sql("SELECT name, type, snapshot_id FROM local.gold.stacks.refs").show(truncate=False)
    print(f"=== Spark SQL [{phase}]: snapshots ===")
    spark.sql(
        "SELECT snapshot_id, committed_at, operation "
        "FROM local.gold.stacks.snapshots ORDER BY committed_at"
    ).show(truncate=False)
    for label, table in (
        ("hw3", "local.gold.stacks VERSION AS OF 'hw3'"),
        ("current", "local.gold.stacks"),
    ):
        row = spark.sql(
            f"""
            SELECT count(*) AS rows_total,
                   sum(CASE WHEN median_salary IS NOT NULL THEN 1 ELSE 0 END) AS with_median
            FROM {table}
            """
        ).collect()[0]
        print(f"{phase} {label}: rows_total={row['rows_total']} with_median={row['with_median']}")


def _tops(spark, table: str, title: str) -> None:
    for size, label in ((1, "одиночные"), (2, "пары"), (3, "тройки")):
        print(f"\n=== топ-10 {label}: {title} ===")
        rows = spark.sql(
            f"""
            SELECT skills, vacancies, with_salary, median_salary
            FROM {table}
            WHERE stack_size = {size}
            ORDER BY vacancies DESC, skills ASC
            LIMIT 10
            """
        ).collect()
        for i, r in enumerate(rows, 1):
            med = "null" if r["median_salary"] is None else f"{float(r['median_salary']):.0f}"
            print(f"  {i:2d}. v={int(r['vacancies']):4d} med={med:>8}  {r['skills']}")


def main() -> None:
    spark = config.spark_session("lab6-snapshots", with_iceberg_sql=True)
    spark.sparkContext.setLogLevel("ERROR")
    try:
        _state(spark, "before")
        support = config.SALARY_SUPPORT_LOW
        print(f"\n=== пересчёт витрины с порогом {support} (Spark SQL) ===")
        spark.sql(f"CREATE OR REPLACE TEMP VIEW gold_rows_new AS {gold_sql(support)}")
        stat = spark.sql(
            "SELECT count(*) AS rows_total, count(median_salary) AS with_median FROM gold_rows_new"
        ).collect()[0]
        print(f"уникальных стеков: {int(stat['rows_total'])}")
        print(f"с медианой при пороге {support}: {int(stat['with_median'])}")
        spark.sql(
            """
            INSERT OVERWRITE TABLE local.gold.stacks
            SELECT skills, stack_size, vacancies, with_salary, median_salary
            FROM gold_rows_new
            """
        )
        print("Spark SQL overwrite выполнен (метка hw3 остаётся на старом snapshot_id)")
        _state(spark, "after")

        print(f"\n=== стеки, у которых медиана есть только при пороге {support} ===")
        gained = spark.sql(
            """
            SELECT cur.stack_size, cur.with_salary, cur.median_salary, cur.vacancies, cur.skills
            FROM local.gold.stacks cur
            LEFT JOIN (
              SELECT skills, stack_size, median_salary AS med_hw3
              FROM local.gold.stacks VERSION AS OF 'hw3'
            ) hw
              ON cur.skills = hw.skills AND cur.stack_size = hw.stack_size
            WHERE cur.median_salary IS NOT NULL AND hw.med_hw3 IS NULL
            ORDER BY cur.vacancies DESC, cur.skills ASC
            """
        )
        print(f"стеков с медианой только при пороге {support}: {gained.count()}")
        print("примеры (до 15):")
        for r in gained.limit(15).collect():
            print(
                f"  size={int(r['stack_size'])} with_salary={int(r['with_salary'])} "
                f"median={float(r['median_salary']):.0f}  {r['skills']}"
            )
        _tops(spark, "local.gold.stacks VERSION AS OF 'hw3'", "hw3")
        _tops(spark, "local.gold.stacks", "current")
    finally:
        config.stop_spark(spark)

    cat = config.catalog()
    print("\n=== пути для архива ===")
    print(f"catalog: {config.CATALOG_DB}")
    print(f"warehouse: {config.WAREHOUSE}")
    for ident in (config.SILVER_TABLE, config.GOLD_TABLE):
        print(f"  {ident} -> {cat.load_table(ident).location()}")


if __name__ == "__main__":
    main()
