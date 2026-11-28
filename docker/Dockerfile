# syntax=docker/dockerfile:1
#
# Two targets built from one file:
#   base   Python 3.12, runtime + dev requirements. Runs the dashboard, the
#          linters and every test that does not need a JVM.
#   spark  base + JRE 17 + PySpark + the S3A connector jars. Runs the jobs,
#          the scheduler and the full test suite.
#
# The heavy layers live in the internal stages base-core and spark-core. The
# published targets add requirements/analytics.txt in one final layer each, so
# changing that file never invalidates the cached PySpark layer (434 MB sdist).
#
# Build:  docker compose build            (or: docker build -f docker/Dockerfile --target spark .)

ARG PYTHON_IMAGE=python:3.12.16-slim-bookworm

# ---------------------------------------------------------------------- base-core
FROM ${PYTHON_IMAGE} AS base-core

ENV PYTHONUNBUFFERED=1 \
    PYTHONDONTWRITEBYTECODE=1 \
    PIP_NO_CACHE_DIR=1 \
    PIP_DISABLE_PIP_VERSION_CHECK=1 \
    PYTHONPATH=/app \
    RUFF_CACHE_DIR=/tmp/ruff_cache

RUN apt-get update \
    && apt-get install -y --no-install-recommends curl tini \
    && rm -rf /var/lib/apt/lists/*

RUN groupadd --gid 1000 app \
    && useradd --uid 1000 --gid app --create-home --shell /bin/bash app

COPY requirements/base.txt requirements/dev.txt /tmp/requirements/
RUN pip install -r /tmp/requirements/base.txt -r /tmp/requirements/dev.txt

WORKDIR /app
USER app

ENTRYPOINT ["tini", "--"]
CMD ["python", "--version"]

# --------------------------------------------------------------------- spark-core
FROM base-core AS spark-core

USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless procps \
    && rm -rf /var/lib/apt/lists/* \
    && ln -s "$(dirname "$(dirname "$(readlink -f "$(command -v java)")")")" /opt/java

ENV JAVA_HOME=/opt/java \
    PYSPARK_PYTHON=python \
    PYSPARK_DRIVER_PYTHON=python

COPY requirements/spark.txt /tmp/requirements/
RUN pip install -r /tmp/requirements/spark.txt

# S3A connector: hadoop-aws must equal the Hadoop version bundled with PySpark,
# and the AWS SDK v2 bundle must be the version hadoop-aws was built against.
# The jars are baked into PySpark's own jars directory (no --packages at run
# time). The build fails if PySpark ships a different Hadoop client or if a
# download does not match the checksum published on Maven Central.
ARG HADOOP_VERSION=3.4.1
ARG AWS_SDK_BUNDLE_VERSION=2.24.6
ARG MAVEN_REPO=https://repo1.maven.org/maven2
RUN set -eu; \
    JARS="$(python -c 'import os, pyspark; print(os.path.join(os.path.dirname(pyspark.__file__), "jars"))')"; \
    test -f "${JARS}/hadoop-client-api-${HADOOP_VERSION}.jar"; \
    test -f "${JARS}/hadoop-client-runtime-${HADOOP_VERSION}.jar"; \
    fetch() { \
        curl -fsSL --retry 5 --retry-delay 5 -o "${JARS}/$2" "${MAVEN_REPO}/$1/$2"; \
        echo "$(curl -fsSL --retry 5 "${MAVEN_REPO}/$1/$2.sha1")  ${JARS}/$2" | sha1sum -c -; \
    }; \
    fetch "org/apache/hadoop/hadoop-aws/${HADOOP_VERSION}" "hadoop-aws-${HADOOP_VERSION}.jar"; \
    fetch "software/amazon/awssdk/bundle/${AWS_SDK_BUNDLE_VERSION}" "bundle-${AWS_SDK_BUNDLE_VERSION}.jar"; \
    ln -s "${JARS}" /opt/spark-jars

# Spark scratch space lives on a named volume mounted here (never a bind mount).
RUN mkdir -p /tmp/spark && chown app:app /tmp/spark

USER app

# --------------------------------------------------------------------------- base
# Final layer of the dashboard image: static-figure renderer for analytics.
FROM base-core AS base

USER root
ENV MPLBACKEND=Agg \
    MPLCONFIGDIR=/tmp/matplotlib
COPY requirements/analytics.txt /tmp/requirements/
RUN pip install -r /tmp/requirements/analytics.txt
USER app

# -------------------------------------------------------------------------- spark
# Final layer of the job image: the same analytics requirements on top of Spark.
FROM spark-core AS spark

USER root
ENV MPLBACKEND=Agg \
    MPLCONFIGDIR=/tmp/matplotlib
COPY requirements/analytics.txt /tmp/requirements/
RUN pip install -r /tmp/requirements/analytics.txt
USER app