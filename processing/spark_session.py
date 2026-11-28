"""SparkSession factory for the processing jobs and their tests.

One node, ``local[*]``: the driver is the only JVM, so its heap
(``SPARK_DRIVER_MEMORY``, 4 GB by default inside a 5 GB container) is the whole
memory budget. The settings below keep every stage streaming-friendly:

* 64 MB input splits, so the 5.9 GB source CSV is read as about 90 small tasks
  and no task holds more than one split of parsed rows;
* 8 shuffle partitions, because after the scope filter the dataset is about
  half a million rows and more partitions would only produce tiny files;
* UTC session time zone, so dates and timestamps never depend on the host.
"""

from __future__ import annotations

from typing import TYPE_CHECKING

from config.settings import Settings, get_settings

if TYPE_CHECKING:
    from pyspark.sql import SparkSession

DEFAULT_SHUFFLE_PARTITIONS = 8
TASK_ATTEMPTS = 3
"""A task is retried before the job fails, so a short network or DNS hiccup does not abort a run."""
TEST_SHUFFLE_PARTITIONS = 2
INPUT_SPLIT_BYTES = "64m"
SPARK_LOCAL_DIR = "/tmp/spark"
_HADOOP_PREFIX = "spark.hadoop."

_COMMON_CONF: dict[str, str] = {
    "spark.sql.session.timeZone": "UTC",
    "spark.ui.enabled": "false",
    "spark.ui.showConsoleProgress": "false",
    "spark.sql.sources.partitionOverwriteMode": "static",
    "spark.sql.files.maxPartitionBytes": INPUT_SPLIT_BYTES,
    "spark.sql.parquet.compression.codec": "snappy",
    # The corrupt-record column of the CSV reader is only reliable when every
    # column of a row is parsed.
    "spark.sql.csv.parser.columnPruning.enabled": "false",
    "spark.driver.extraJavaOptions": "-Duser.timezone=UTC",
    "spark.local.dir": SPARK_LOCAL_DIR,
    "spark.sql.warehouse.dir": f"{SPARK_LOCAL_DIR}/warehouse",
}

_S3A_TUNING: dict[str, str] = {
    # One rename per output file instead of two: there is a single writer and
    # the jobs publish through their own temporary prefix.
    "spark.hadoop.mapreduce.fileoutputcommitter.algorithm.version": "2",
    "spark.hadoop.fs.s3a.connection.maximum": "64",
    "spark.hadoop.fs.s3a.attempts.maximum": "5",
    "spark.hadoop.fs.s3a.retry.limit": "10",
    "spark.hadoop.fs.s3a.retry.interval": "1s",
    # Do not delete and re-create "directory" marker objects around every file written.
    "spark.hadoop.fs.s3a.directory.marker.retention": "keep",
    "spark.hadoop.fs.s3a.fast.upload.buffer": "bytebuffer",
    "spark.hadoop.fs.s3a.experimental.input.fadvise": "sequential",
}


def spark_conf(settings: Settings, *, local_test: bool = False) -> dict[str, str]:
    """Return the full Spark configuration as a plain mapping.

    With ``local_test`` the session has no object-store configuration, two
    cores, two shuffle partitions and a 1 GB driver: enough for unit tests and
    fast to start.
    """
    conf = dict(_COMMON_CONF)
    if local_test:
        conf.update(
            {
                "spark.master": "local[2]",
                "spark.driver.memory": "1g",
                "spark.sql.shuffle.partitions": str(TEST_SHUFFLE_PARTITIONS),
                "spark.default.parallelism": str(TEST_SHUFFLE_PARTITIONS),
                "spark.driver.bindAddress": "127.0.0.1",
                "spark.driver.host": "127.0.0.1",
                # A few rows per test: compiling generated code costs more than it saves.
                "spark.sql.codegen.wholeStage": "false",
                "spark.sql.codegen.factoryMode": "NO_CODEGEN",
            }
        )
        return conf
    conf.update(
        {
            "spark.master": f"local[*,{TASK_ATTEMPTS}]",
            "spark.driver.memory": settings.spark_driver_memory,
            "spark.sql.shuffle.partitions": str(DEFAULT_SHUFFLE_PARTITIONS),
        }
    )
    conf.update(_S3A_TUNING)
    conf.update(settings.spark_s3a_conf())
    return conf


def get_spark(app_name: str, settings: Settings | None = None, *, local_test: bool = False) -> SparkSession:
    """Return a SparkSession configured for the platform (created once per process).

    ``spark.driver.memory`` only takes effect when this call starts the JVM,
    which is the case for the jobs (one session per process). The object-store
    settings are also applied to the live Hadoop configuration, so they hold
    even when a session already existed.
    """
    from pyspark.sql import SparkSession

    conf = spark_conf(settings or get_settings(), local_test=local_test)
    builder = SparkSession.builder.appName(app_name)
    for key, value in conf.items():
        builder = builder.config(key, value)
    session = builder.getOrCreate()
    session.sparkContext.setLogLevel("WARN")
    hadoop_conf = session.sparkContext._jsc.hadoopConfiguration()
    for key, value in conf.items():
        if key.startswith(_HADOOP_PREFIX):
            hadoop_conf.set(key.removeprefix(_HADOOP_PREFIX), value)
    return session
