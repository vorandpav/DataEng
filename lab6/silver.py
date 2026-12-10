from __future__ import annotations

from datetime import date, datetime

import pyarrow as pa
from pyspark.sql import functions as F

from lib import config
from lib.variant import ROLE_TARGET


def _ts(value):
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    if isinstance(value, date):
        return datetime(value.year, value.month, value.day)
    return value


def _row(r) -> dict:
    return {
        "vacancy_id": r["vacancy_id"],
        "name": r["name"],
        "role": r["role"],
        "published_at": _ts(r["published_at"]),
        "snapshot_date": _ts(r["snapshot_date"]),
        "area": r["area"],
        "employer_name": r["employer_name"],
        "currency": r["currency"],
        "gross": bool(r["gross"]),
        "salary_from": None if r["salary_from"] is None else float(r["salary_from"]),
        "salary_to": None if r["salary_to"] is None else float(r["salary_to"]),
        "salary_net": None if r["salary_net"] is None else float(r["salary_net"]),
        "skills": list(r["skills"] or []),
        "published_month": r["published_month"],
    }


def main() -> None:
    spark = config.spark_session("lab6-silver", with_iceberg_sql=True)
    spark.sparkContext.setLogLevel("ERROR")
    try:
        src = spark.table("local.bronze.vacancies").select(
            "vacancy_id", "name", "role", "published_at", "snapshot_date",
            "area", "employer_name", "currency", "gross", "salary_from", "salary_to", "key_skills",
        )
        print(f"bronze строк: {src.count()}")

        # Вариант: роль «Программист, разработчик» и Frontend в названии.
        name_ok = F.lower(F.coalesce(F.col("name"), F.lit(""))).rlike(
            "frontend|front-end|front end|фронтенд|фронт-енд"
        )
        var = src.filter((F.col("role") == ROLE_TARGET) & name_ok).cache()
        print(f"после фильтра варианта: {var.count()}")

        published = F.to_date(F.trim(F.col("published_at")))
        snapshot = F.to_date(F.trim(F.col("snapshot_date")))
        # Битая строка без id, названия, роли или даты: нельзя отнести к варианту и к месяцу.
        missing = (
            F.col("vacancy_id").isNull() | (F.trim(F.col("vacancy_id")) == "")
            | F.col("name").isNull() | (F.trim(F.col("name")) == "")
            | F.col("role").isNull() | (F.trim(F.col("role")) == "")
            | F.col("published_at").isNull() | (F.trim(F.col("published_at")) == "")
            | published.isNull()
        )
        rej_required = var.filter(missing).count()
        kept = var.filter(~missing)

        # Дата публикации позже снимка — вакансия «из будущего», в silver не берём.
        future = snapshot.isNotNull() & (published > snapshot)
        rej_dates = kept.filter(future).count()
        kept = kept.filter(~future)

        gross_norm = F.lower(F.trim(F.coalesce(F.col("gross"), F.lit(""))))
        # gross только true/false/пусто. Иначе непонятно, умножать ли на 0.87. Пусто — уже на руки.
        bad_gross = ~gross_norm.isin("", "true", "false")
        rej_gross = kept.filter(bad_gross).count()
        kept = kept.filter(~bad_gross)

        sf = F.col("salary_from").cast("double")
        st = F.col("salary_to").cast("double")
        mid = F.when(sf.isNotNull() & st.isNotNull(), (sf + st) / 2).when(sf.isNotNull(), sf).otherwise(st)
        currency = F.trim(F.col("currency"))
        net = F.when(currency == "RUR", mid)
        net = F.when(gross_norm == "true", net * F.lit(config.NET_FACTOR)).otherwise(net)

        # Пустой кусок после split(';') выкидываем. Краевые пробелы снимает trim, в список они не попадают.
        empty_pieces = F.when(
            F.col("key_skills").isNull() | (F.trim(F.col("key_skills")) == ""), F.lit(0)
        ).otherwise(
            F.expr("aggregate(split(key_skills, ';'), 0, (acc, x) -> acc + if(trim(x) = '', 1, 0))")
        )
        cleaned_empty = kept.agg(F.sum(empty_pieces)).collect()[0][0] or 0

        # Зарплата вне 10 000–2 000 000 — опечатка или мусор: в медиану не идёт, строка остаётся.
        out_of_range = net.isNotNull() & ((net < F.lit(config.SALARY_MIN)) | (net > F.lit(config.SALARY_MAX)))
        rej_salary = kept.filter(out_of_range).count()
        skills = F.expr(
            "array_distinct(filter(transform(split(coalesce(key_skills, ''), ';'), x -> trim(x)), x -> x <> ''))"
        )
        out = kept.select(
            F.trim(F.col("vacancy_id")).alias("vacancy_id"),
            F.trim(F.col("name")).alias("name"),
            F.trim(F.col("role")).alias("role"),
            F.to_timestamp(published).alias("published_at"),
            F.to_timestamp(snapshot).alias("snapshot_date"),
            F.col("area"),
            F.col("employer_name"),
            F.when(currency == "", F.lit(None)).otherwise(currency).alias("currency"),
            (gross_norm == "true").alias("gross"),
            sf.alias("salary_from"),
            st.alias("salary_to"),
            F.when(out_of_range, F.lit(None).cast("double")).otherwise(net).alias("salary_net"),
            skills.alias("skills"),
            F.date_format(published, "yyyy-MM").alias("published_month"),
        )
        raw = out.collect()
    finally:
        config.stop_spark(spark)

    print("--- проверки качества (отсеяно / затронуто) ---")
    print(f"нет обязательного поля (vacancy_id/name/role/published_at): {rej_required}")
    print(f"published_at позже snapshot_date: {rej_dates}")
    print(f"gross не true/false/пусто: {rej_gross}")
    print(f"пустой навык после split (кусков убрано): {int(cleaned_empty)}")
    print(
        f"зарплата вне {config.SALARY_MIN}–{config.SALARY_MAX} "
        f"(обнулена для медианы): {rej_salary}"
    )
    rows = [_row(r) for r in raw]
    print(f"строк в silver: {len(rows)}")

    schema = pa.schema(
        [
            ("vacancy_id", pa.string()),
            ("name", pa.string()),
            ("role", pa.string()),
            ("published_at", pa.timestamp("us")),
            ("snapshot_date", pa.timestamp("us")),
            ("area", pa.string()),
            ("employer_name", pa.string()),
            ("currency", pa.string()),
            ("gross", pa.bool_()),
            ("salary_from", pa.float64()),
            ("salary_to", pa.float64()),
            ("salary_net", pa.float64()),
            ("skills", pa.list_(pa.string())),
            ("published_month", pa.string()),
        ]
    )
    arrow = pa.Table.from_pylist(rows, schema=schema)
    cat = config.catalog()
    config.ensure_namespace(cat, "silver")
    if cat.table_exists(config.SILVER_TABLE):
        cat.drop_table(config.SILVER_TABLE)

    from pyiceberg.partitioning import PartitionField, PartitionSpec
    from pyiceberg.schema import Schema
    from pyiceberg.transforms import IdentityTransform
    from pyiceberg.types import (
        BooleanType,
        DoubleType,
        ListType,
        NestedField,
        StringType,
        TimestampType,
    )

    table = cat.create_table(
        config.SILVER_TABLE,
        schema=Schema(
            NestedField(1, "vacancy_id", StringType(), required=False),
            NestedField(2, "name", StringType(), required=False),
            NestedField(3, "role", StringType(), required=False),
            NestedField(4, "published_at", TimestampType(), required=False),
            NestedField(5, "snapshot_date", TimestampType(), required=False),
            NestedField(6, "area", StringType(), required=False),
            NestedField(7, "employer_name", StringType(), required=False),
            NestedField(8, "currency", StringType(), required=False),
            NestedField(9, "gross", BooleanType(), required=False),
            NestedField(10, "salary_from", DoubleType(), required=False),
            NestedField(11, "salary_to", DoubleType(), required=False),
            NestedField(12, "salary_net", DoubleType(), required=False),
            NestedField(13, "skills", ListType(14, StringType(), element_required=False), required=False),
            NestedField(15, "published_month", StringType(), required=False),
        ),
        partition_spec=PartitionSpec(
            PartitionField(source_id=15, field_id=1000, transform=IdentityTransform(), name="published_month")
        ),
    )
    table.append(arrow)
    print(f"таблица Iceberg: {config.SILVER_TABLE}")
    print(f"location: {table.location()}")
    print(f"партиции (месяцы): {sorted({r['published_month'] for r in rows})}")
    cat.engine.dispose()


if __name__ == "__main__":
    main()
