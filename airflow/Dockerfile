FROM apache/spark:4.1.2-python3
USER root
ARG AIRFLOW_VERSION=3.2.1
RUN apt-get update \
 && apt-get install -y --no-install-recommends python3-venv python3-pip \
 && rm -rf /var/lib/apt/lists/*
RUN python3 -m venv /opt/venv \
 && PYV="$(python3 -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')" \
 && /opt/venv/bin/pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" apache-airflow-providers-standard \
      --constraint "https://raw.githubusercontent.com/apache/airflow/constraints-${AIRFLOW_VERSION}/constraints-${PYV}.txt"
ENV PATH="/opt/venv/bin:${PATH}" AIRFLOW_HOME=/opt/airflow
WORKDIR /opt/airflow
