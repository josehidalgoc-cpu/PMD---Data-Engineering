from __future__ import annotations

import os

from pyspark.sql import SparkSession

from .config import app_name, spark_master


def create_spark() -> SparkSession:
    session = (
        SparkSession.builder.master(spark_master())
        .appName(app_name())
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "8"))
        .getOrCreate()
    )
    session.sparkContext.setLogLevel(os.getenv("SPARK_LOG_LEVEL", "WARN"))
    return session
