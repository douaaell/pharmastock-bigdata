import os
import sys

from pyspark.sql import SparkSession

from . import config

SPARK = "3.5.3"  

def _preparer_windows():
    """Spark sous Windows a besoin de winutils.exe (C:\\hadoop\\bin)."""
    if os.name != "nt":
        return
    home = os.getenv("HADOOP_HOME") or "C:\\hadoop"
    if os.path.exists(os.path.join(home, "bin", "winutils.exe")):
        os.environ["HADOOP_HOME"] = home
        os.environ["PATH"] = os.path.join(home, "bin") + os.pathsep + os.environ["PATH"]


def get_spark(nom, kafka=False, postgres=True):
    _preparer_windows()
    # le worker Python doit être le même interpréteur que le driver
    os.environ["PYSPARK_PYTHON"] = sys.executable
    os.environ["PYSPARK_DRIVER_PYTHON"] = sys.executable

    paquets = []
    if config.FMT == "delta":
        paquets.append("io.delta:delta-spark_2.12:3.3.2")
    if kafka:
        paquets.append(f"org.apache.spark:spark-sql-kafka-0-10_2.12:{SPARK}")
    if postgres and config.USE_PG:
        paquets.append("org.postgresql:postgresql:42.7.3")

    b = (SparkSession.builder.appName(nom).master(os.getenv("SPARK_MASTER", "local[2]"))
         .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "1500m"))
         .config("spark.sql.shuffle.partitions", "8")
         .config("spark.ui.enabled", "false"))
    if paquets:
        b = b.config("spark.jars.packages", ",".join(paquets))
    if config.FMT == "delta":
        b = (b.config("spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension")
             .config("spark.sql.catalog.spark_catalog",
                     "org.apache.spark.sql.delta.catalog.DeltaCatalog"))
    spark = b.getOrCreate()
    spark.sparkContext.setLogLevel("ERROR")
    return spark