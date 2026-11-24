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


def get_spark(app_name: str = "BTL_ETL_SparkSQL") -> SparkSession:
    """Create and configure a local SparkSession with SQLite JDBC support."""
    return (
        SparkSession.builder
        .appName(app_name)
        .master("local[*]")
        .config("spark.driver.memory", "4g")
        .config("spark.sql.shuffle.partitions", "8")
        .config("spark.jars", "jars/sqlite-jdbc.jar")
        .getOrCreate()
    )
