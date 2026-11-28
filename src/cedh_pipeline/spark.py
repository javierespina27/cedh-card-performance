"""Creación de la SparkSession con Delta Lake."""
from __future__ import annotations

import os

from pyspark.sql import SparkSession


def get_spark(app_name: str = "cedh-card-performance") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "6g"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "16"))
    )

    if os.getenv("USE_DELTA", "true").lower() == "true":
        from delta import configure_spark_with_delta_pip

        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        spark = configure_spark_with_delta_pip(builder).getOrCreate()
    else:
        spark = builder.getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    return spark


def table_format() -> str:
    """'delta' por defecto; 'parquet' si USE_DELTA=false (útil para tests)."""
    return "delta" if os.getenv("USE_DELTA", "true").lower() == "true" else "parquet"
