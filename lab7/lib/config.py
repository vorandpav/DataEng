from __future__ import annotations

import os
from pathlib import Path

from pyiceberg.catalog.sql import SqlCatalog

ROOT = Path(__file__).resolve().parents[1]
LAB6 = ROOT.parent / "lab6"
DATA = ROOT / "data"
LOGS = ROOT / "logs"
SCHEMAS = ROOT / "schemas"

KAFKA = os.getenv("KAFKA_BOOTSTRAP", "127.0.0.1:9092")
TOPIC_VACANCIES = "vacancies"
TOPIC_ANSWERS = "answers"
GROUP_DECISION = "decision-service"
GROUP_SINK = "iceberg-sink"

CATALOG_DB = LAB6 / "catalog.db"
WAREHOUSE = LAB6 / "warehouse"
BRONZE_TABLE = "bronze.vacancies"
SILVER_TABLE = "silver.vacancies"
ANSWERS_TABLE = "stream.answers"
DESC_COLUMN = "description"

BATCH_SIZE = 150
REGEX_SLEEP_MIN = float(os.getenv("REGEX_SLEEP_MIN", "1"))
REGEX_SLEEP_MAX = float(os.getenv("REGEX_SLEEP_MAX", "2"))
SINK_BATCH = 10
SINK_FLUSH_SEC = 5.0

DATA.mkdir(exist_ok=True)
LOGS.mkdir(exist_ok=True)


def warehouse_uri() -> str:
    uri = WAREHOUSE.resolve().as_uri()
    if os.name == "nt":
        drive = WAREHOUSE.resolve().drive
        if drive:
            uri = uri.replace(f"{drive}/", "")
    return uri


def catalog() -> SqlCatalog:
    return SqlCatalog(
        "local",
        **{
            "uri": f"sqlite:///{CATALOG_DB.resolve().as_posix()}",
            "warehouse": warehouse_uri(),
        },
    )


def ensure_namespace(cat: SqlCatalog, name: str) -> None:
    from pyiceberg.exceptions import NamespaceAlreadyExistsError

    try:
        cat.create_namespace(name)
    except NamespaceAlreadyExistsError:
        pass
