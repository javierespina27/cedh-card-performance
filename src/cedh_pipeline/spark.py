"""Creación de la SparkSession con Delta Lake."""
from __future__ import annotations

import os

from pyspark.sql import SparkSession

# Conector S3A: debe coincidir con la versión de Hadoop que trae PySpark 3.5 (3.3.4)
HADOOP_AWS = "org.apache.hadoop:hadoop-aws:3.3.4"


def _configure_s3a(builder):
    """Spark -> S3 / MinIO con el conector S3A."""
    endpoint = os.getenv("S3_ENDPOINT")
    builder = (builder
               .config("spark.hadoop.fs.s3a.impl", "org.apache.hadoop.fs.s3a.S3AFileSystem")
               .config("spark.hadoop.fs.s3a.aws.credentials.provider",
                       "org.apache.hadoop.fs.s3a.SimpleAWSCredentialsProvider")
               .config("spark.hadoop.fs.s3a.access.key", os.getenv("AWS_ACCESS_KEY_ID", ""))
               .config("spark.hadoop.fs.s3a.secret.key", os.getenv("AWS_SECRET_ACCESS_KEY", "")))
    if endpoint:  # MinIO: endpoint propio, rutas tipo path y sin TLS si es http
        builder = (builder
                   .config("spark.hadoop.fs.s3a.endpoint", endpoint)
                   .config("spark.hadoop.fs.s3a.path.style.access", "true")
                   .config("spark.hadoop.fs.s3a.connection.ssl.enabled",
                           str(endpoint.startswith("https")).lower()))
    return builder


def get_spark(app_name: str = "cedh-card-performance") -> SparkSession:
    builder = (
        SparkSession.builder.appName(app_name)
        .master(os.getenv("SPARK_MASTER", "local[*]"))
        .config("spark.driver.memory", os.getenv("SPARK_DRIVER_MEMORY", "6g"))
        .config("spark.sql.session.timeZone", "UTC")
        .config("spark.sql.shuffle.partitions", os.getenv("SPARK_SHUFFLE_PARTITIONS", "16"))
    )

    if os.getenv("SPARK_IVY_DIR"):  # caché de jars (Delta, S3A) en una carpeta conocida
        builder = builder.config("spark.jars.ivy", os.environ["SPARK_IVY_DIR"])

    packages: list[str] = []
    if os.getenv("LAKE_ROOT", "").startswith(("s3a://", "s3://")):
        builder = _configure_s3a(builder)
        packages.append(HADOOP_AWS)

    if os.getenv("USE_DELTA", "true").lower() == "true":
        from delta import configure_spark_with_delta_pip

        builder = builder.config(
            "spark.sql.extensions", "io.delta.sql.DeltaSparkSessionExtension"
        ).config(
            "spark.sql.catalog.spark_catalog",
            "org.apache.spark.sql.delta.catalog.DeltaCatalog",
        )
        spark = configure_spark_with_delta_pip(builder, extra_packages=packages).getOrCreate()
    else:
        if packages:
            builder = builder.config("spark.jars.packages", ",".join(packages))
        spark = builder.getOrCreate()

    spark.sparkContext.setLogLevel("WARN")
    return spark


def table_format() -> str:
    """'delta' por defecto; 'parquet' si USE_DELTA=false (útil para tests)."""
    return "delta" if os.getenv("USE_DELTA", "true").lower() == "true" else "parquet"
