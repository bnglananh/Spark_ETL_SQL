# config.py
import os
import sys
from pyspark.sql import SparkSession

os.environ["PYSPARK_PYTHON"] = sys.executable
os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

_local_hadoop = os.path.abspath("hadoop")
if os.name == "nt" and os.path.exists(os.path.join(_local_hadoop, "bin", "winutils.exe")):
    os.environ.setdefault("HADOOP_HOME", _local_hadoop)
    os.environ["PATH"] = os.path.join(_local_hadoop, "bin") + os.pathsep + os.environ.get("PATH", "")

RAW = "data/raw"
CURATED = "data/curated"
OUTPUT = "data/output"
SOURCE_BACKUP = "data/source_backup"


SQLITE_JDBC_JAR = "jars/sqlite-jdbc.jar"
SQLITE_JDBC_PACKAGE = "org.xerial:sqlite-jdbc:3.46.1.3"


def get_spark(app_name: str = "BTL_ETL_SparkSQL") -> SparkSession:
    """Create and configure a local SparkSession with SQLite JDBC support.

    Uses the local jar if present (offline), otherwise lets Spark download the
    driver from Maven Central so a fresh clone works without manual setup.
    """
    builder = (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
    )
    if os.path.exists(SQLITE_JDBC_JAR):
        builder = builder.config("spark.jars", SQLITE_JDBC_JAR)
    else:
        builder = builder.config("spark.jars.packages", SQLITE_JDBC_PACKAGE)
    return builder.getOrCreate()
