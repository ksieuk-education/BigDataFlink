FROM flink:1.20.1 AS runtime
USER root

RUN apt-get update \
    && apt-get install -y --no-install-recommends python3 python3-venv \
    && rm -rf /var/lib/apt/lists/*

FROM runtime AS python-dependencies
# Some PyFlink dependencies ship as source distributions on ARM.
RUN apt-get update \
    && apt-get install -y --no-install-recommends gcc g++ python3-dev openjdk-17-jdk-headless \
    && rm -rf /var/lib/apt/lists/*
RUN python3 -m venv /opt/pyflink \
    && JAVA_HOME="$(dirname "$(dirname "$(readlink -f /usr/bin/javac)")")" /opt/pyflink/bin/pip install \
       --no-cache-dir 'apache-flink==1.20.1' 'psycopg[binary]==3.2.6'

FROM runtime
COPY --from=python-dependencies /opt/pyflink /opt/pyflink
RUN mkdir -p /checkpoints \
    && chown flink:flink /checkpoints \
    && ln -s /opt/flink/opt/flink-python-1.20.1.jar /opt/flink/lib/flink-python-1.20.1.jar \
    && test -x /opt/pyflink/bin/python

# Shared Kafka connector for the JobManager and TaskManager.
ADD --chmod=644 https://repo.maven.apache.org/maven2/org/apache/flink/flink-sql-connector-kafka/3.3.0-1.20/flink-sql-connector-kafka-3.3.0-1.20.jar /opt/flink/lib/kafka-connector.jar

COPY jobs/sales_job.py /opt/flink/usrlib/sales_job.py
COPY producer/data.py /opt/flink/usrlib/producer/data.py
ENV PATH="/opt/pyflink/bin:${PATH}" \
    PYTHONPATH=/opt/flink/usrlib
USER flink
