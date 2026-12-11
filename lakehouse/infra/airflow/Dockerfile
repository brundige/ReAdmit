FROM apache/airflow:3.3.2-python3.12

# Spark needs a Java runtime. default-jre-headless installs the distro's
# default JDK (17 or 21), both supported by Spark 4.1.
USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends default-jre-headless procps \
    && apt-get clean && rm -rf /var/lib/apt/lists/*
ENV JAVA_HOME=/usr/lib/jvm/default-java

USER airflow
# Folder for Spark's downloaded jars (mounted as a volume so they persist).
# Group 0 may write: the container can run with your own user id (AIRFLOW_UID).
RUN mkdir -p /opt/airflow/ivy && chmod -R g+rwX /opt/airflow/ivy
COPY requirements.txt /tmp/requirements.txt
# Pin apache-airflow to the image's version so pip can't upgrade/downgrade it
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt