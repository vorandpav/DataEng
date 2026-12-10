import os
import sys
from pathlib import Path

from pyiceberg.catalog.sql import SqlCatalog
from pyspark.sql import SparkSession

ROOT = Path(__file__).resolve().parents[1]
CSV_PATH = ROOT.parent / "lab3" / "data" / "it_vacancies_2024.csv"
LAB3_RESULTS = ROOT.parent / "lab3" / "results"

CATALOG_DB = ROOT / "catalog.db"
WAREHOUSE = ROOT / "warehouse"

BRONZE_TABLE = "bronze.vacancies"
SILVER_TABLE = "silver.vacancies"
GOLD_TABLE = "gold.stacks"

SALARY_SUPPORT_HW3 = 30
SALARY_SUPPORT_LOW = 10
TOP_N = 10

SALARY_MIN = 10_000
SALARY_MAX = 2_000_000
NET_FACTOR = 0.87

ICEBERG_PACKAGE = "org.apache.iceberg:iceberg-spark-runtime-3.5_2.12:1.6.1"
SQLITE_JDBC = "org.xerial:sqlite-jdbc:3.46.1.3"


def warehouse_uri() -> str:
    uri = WAREHOUSE.resolve().as_uri()
    if os.name == "nt":
        drive = WAREHOUSE.resolve().drive
        if drive:
            uri = uri.replace(f"{drive}/", "")
    return uri


def catalog() -> SqlCatalog:
    WAREHOUSE.mkdir(parents=True, exist_ok=True)
    return SqlCatalog(
        "local",
        **{
            "uri": f"sqlite:///{CATALOG_DB.resolve().as_posix()}",
            "warehouse": warehouse_uri(),
        },
    )


def _ensure_hadoop_home() -> None:
    if os.name != "nt":
        return
    hadoop_home = ROOT / "hadoop"
    winutils = hadoop_home / "bin" / "winutils.exe"
    if winutils.exists():
        os.environ.setdefault("HADOOP_HOME", str(hadoop_home))
        os.environ.setdefault("hadoop.home.dir", str(hadoop_home))
        bin_dir = str(hadoop_home / "bin")
        path = os.environ.get("PATH", "")
        if bin_dir not in path:
            os.environ["PATH"] = bin_dir + os.pathsep + path


def stop_spark(spark: SparkSession) -> None:
    try:
        spark.stop()
    except Exception:
        pass
    if os.name == "nt":
        import subprocess

        subprocess.run(
            [
                "powershell",
                "-NoProfile",
                "-Command",
                "Get-CimInstance Win32_Process -Filter \"Name='java.exe'\" | "
                "Where-Object { $_.CommandLine -like '*lab6*' } | "
                "ForEach-Object { Stop-Process -Id $_.ProcessId -Force }",
            ],
            check=False,
            capture_output=True,
        )
    import sqlite3
    import time

    if not CATALOG_DB.exists():
        return
    for _ in range(40):
        try:
            conn = sqlite3.connect(CATALOG_DB, timeout=0.2)
            conn.execute("BEGIN IMMEDIATE")
            conn.rollback()
            conn.close()
            return
        except sqlite3.OperationalError:
            time.sleep(0.25)


def _use_temurin() -> None:
    roots = [
        Path.home() / "AppData/Local/Programs/Eclipse Adoptium",
        Path(os.environ.get("ProgramFiles", r"C:\Program Files")) / "Eclipse Adoptium",
    ]
    found = [p for root in roots for p in root.glob("jdk-17*") if (p / "bin" / "java.exe").exists()]
    if not found:
        raise SystemExit("Нужен Temurin 17: системная Java роняет Spark.")
    jdk = sorted(found)[-1]
    os.environ["JAVA_HOME"] = str(jdk)
    os.environ["PATH"] = str(jdk / "bin") + os.pathsep + os.environ.get("PATH", "")
    os.environ.pop("JAVA_TOOL_OPTIONS", None)
    os.environ.pop("SPARK_SUBMIT_OPTS", None)


def ensure_namespace(cat: SqlCatalog, name: str) -> None:
    from pyiceberg.exceptions import NamespaceAlreadyExistsError

    try:
        cat.create_namespace(name)
    except NamespaceAlreadyExistsError:
        pass


def spark_session(app_name: str = "lab6", with_iceberg_sql: bool = False) -> SparkSession:
    _ensure_hadoop_home()
    _use_temurin()
    os.environ.setdefault("PYSPARK_PYTHON", sys.executable)
    os.environ.setdefault("PYSPARK_DRIVER_PYTHON", sys.executable)
    builder = (
        SparkSession.builder.appName(app_name)
        .master("local[*]")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.driver.memory", "4g")
        .config("spark.driver.host", "127.0.0.1")
        .config("spark.driver.bindAddress", "127.0.0.1")
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.ui.enabled", "false")
        .config("spark.ui.showConsoleProgress", "false")
        .config("spark.sql.execution.arrow.pyspark.enabled", "false")
        .config("spark.sql.iceberg.vectorization.enabled", "false")
    )
    if with_iceberg_sql:
        db_uri = f"jdbc:sqlite:{CATALOG_DB.resolve().as_posix()}"
        wh = warehouse_uri()
        builder = (
            builder.config("spark.jars.packages", f"{ICEBERG_PACKAGE},{SQLITE_JDBC}")
            .config(
                "spark.sql.extensions",
                "org.apache.iceberg.spark.extensions.IcebergSparkSessionExtensions",
            )
            .config("spark.sql.catalog.local", "org.apache.iceberg.spark.SparkCatalog")
            .config(
                "spark.sql.catalog.local.catalog-impl",
                "org.apache.iceberg.jdbc.JdbcCatalog",
            )
            .config("spark.sql.catalog.local.uri", db_uri)
            .config("spark.sql.catalog.local.warehouse", wh)
            .config("spark.sql.catalog.local.jdbc.driver", "org.sqlite.JDBC")
            .config("spark.sql.defaultCatalog", "local")
        )
    spark = builder.getOrCreate()
    runtime = spark._jvm.java.lang.System.getProperty("java.runtime.name")
    version = spark._jvm.java.lang.System.getProperty("java.runtime.version")
    print(f"Spark JVM: {runtime} {version}")
    return spark
