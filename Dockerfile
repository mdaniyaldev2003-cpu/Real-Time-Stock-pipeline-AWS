FROM apache/airflow:2.11.1-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless \
    && apt-get clean \
    && rm -rf /var/lib/apt/lists/*

ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64
ENV PATH="${JAVA_HOME}/bin:${PATH}"

USER airflow
# Keep Spark/dbt dependencies isolated from Airflow's own Python dependencies.
COPY requirements-project.txt /tmp/requirements-project.txt
RUN python -m venv /opt/airflow/project-venv \
    && /opt/airflow/project-venv/bin/pip install --no-cache-dir --upgrade pip \
    && /opt/airflow/project-venv/bin/pip install --no-cache-dir -r /tmp/requirements-project.txt
