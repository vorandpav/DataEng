from __future__ import annotations

import pyarrow as pa
from pyiceberg.schema import Schema
from pyiceberg.types import LongType, NestedField, StringType

from lib import config

ANSWER_FIELDS = ["vacancy_id", "grade", "work_format", "model", "answered_at"]

ICEBERG_SCHEMA = Schema(
    NestedField(1, "vacancy_id", LongType(), required=False),
    NestedField(2, "grade", StringType(), required=False),
    NestedField(3, "work_format", StringType(), required=False),
    NestedField(4, "model", StringType(), required=False),
    NestedField(5, "answered_at", StringType(), required=False),
)

ARROW_SCHEMA = pa.schema(
    [
        ("vacancy_id", pa.int64()),
        ("grade", pa.string()),
        ("work_format", pa.string()),
        ("model", pa.string()),
        ("answered_at", pa.string()),
    ]
)


def get_or_create_table(cat):
    config.ensure_namespace(cat, config.ANSWERS_TABLE.split(".")[0])
    if cat.table_exists(config.ANSWERS_TABLE):
        return cat.load_table(config.ANSWERS_TABLE)
    return cat.create_table(config.ANSWERS_TABLE, schema=ICEBERG_SCHEMA)


def existing_ids(table) -> set[int]:
    arrow = table.scan(selected_fields=("vacancy_id",)).to_arrow()
    return set(arrow.column("vacancy_id").to_pylist())
