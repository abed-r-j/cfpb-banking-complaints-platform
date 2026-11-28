"""Smoke tests of the runtime stack: Spark, the S3A connector, MinIO and MongoDB.

They prove that the image pins work together (PySpark, hadoop-aws, AWS SDK
bundle) and that both backing services answer. Everything is written under
the test bucket and the test database and removed afterwards.
"""

from __future__ import annotations

from collections.abc import Iterator
from datetime import date
from pathlib import Path

import pytest
from pymongo import MongoClient

from config.run_ids import new_run_id
from config.settings import Settings

pytestmark = pytest.mark.integration

pyspark = pytest.importorskip("pyspark", reason="needs the Spark image (cfpb-platform-spark)")


@pytest.fixture(scope="module")
def spark(request: pytest.FixtureRequest) -> Iterator[pyspark.sql.SparkSession]:
    """A small local Spark session configured for the object store."""
    from pyspark.sql import SparkSession

    from config.settings import get_settings

    get_settings.cache_clear()
    builder = (
        SparkSession.builder.appName("stack-smoke-test")
        .master("local[2]")
        .config("spark.driver.memory", "1g")
        .config("spark.ui.enabled", "false")
        .config("spark.sql.shuffle.partitions", "2")
        .config("spark.local.dir", "/tmp/spark")
    )
    for key, value in get_settings().spark_s3a_conf().items():
        builder = builder.config(key, value)
    session = builder.getOrCreate()
    yield session
    session.stop()


def test_bundled_hadoop_and_s3a_jars_have_matching_versions() -> None:
    names = {path.name for path in (Path(pyspark.__file__).parent / "jars").glob("*.jar")}
    assert pyspark.__version__ == "4.0.5"
    assert {"hadoop-client-api-3.4.1.jar", "hadoop-client-runtime-3.4.1.jar", "hadoop-aws-3.4.1.jar"} <= names
    assert "bundle-2.24.6.jar" in names


def test_spark_round_trips_parquet_through_s3a(spark: pyspark.sql.SparkSession, settings: Settings) -> None:
    run_prefix = settings.s3a_uri(f"_smoke/{new_run_id()}")
    target = f"{run_prefix}/roundtrip/"
    rows = [
        (1, date(2026, 11, 27), "Checking or savings account", "07305"),
        (2, date(2017, 4, 21), "Bank account or service", None),
        (3, date(2012, 3, 1), "Bank account or service", "902XX"),
    ]
    frame = spark.createDataFrame(
        rows, "complaint_id long, date_received date, product string, zip_code string"
    )
    try:
        frame.write.mode("overwrite").partitionBy("product").parquet(target)
        loaded = spark.read.parquet(target)
        assert loaded.count() == 3
        assert sorted(loaded.select(*frame.columns).collect()) == sorted(frame.collect())
    finally:
        path = spark._jvm.org.apache.hadoop.fs.Path(run_prefix)
        path.getFileSystem(spark._jsc.hadoopConfiguration()).delete(path, True)


def test_mongodb_answers_and_accepts_writes(settings: Settings) -> None:
    collection_name = f"smoke_{new_run_id().replace('-', '_')}"
    with MongoClient(settings.mongo_uri, serverSelectionTimeoutMS=5000) as client:
        assert client.admin.command("ping")["ok"] == 1
        assert client.server_info()["version"].startswith("8.0.")
        collection = client[settings.mongo_db][collection_name]
        try:
            collection.insert_one({"_id": 1, "complaint_id": 1})
            assert collection.count_documents({}) == 1
        finally:
            collection.drop()
