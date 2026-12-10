FROM apache/airflow:2.10.5-python3.11

USER root
RUN apt-get update \
    && apt-get install -y --no-install-recommends openjdk-17-jre-headless curl \
    && rm -rf /var/lib/apt/lists/* \
    && mkdir -p /opt/spark-jars \
    && (curl -fsSL --retry 3 --retry-all-errors -o /opt/spark-jars/postgresql-42.7.4.jar \
           https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar \
        || curl -fsSL --retry 3 --retry-all-errors -o /opt/spark-jars/postgresql-42.7.4.jar \
           https://jdbc.postgresql.org/download/postgresql-42.7.4.jar) \
    && echo "188976721ead8e8627eb6d8389d500dccc0c9bebd885268a3047180274a6031e  /opt/spark-jars/postgresql-42.7.4.jar" \
       | sha256sum -c - \
    && mkdir -p /opt/kamis-data && chown airflow:root /opt/kamis-data
ENV JAVA_HOME=/usr/lib/jvm/java-17-openjdk-amd64 \
    KAMIS_JDBC_JAR=/opt/spark-jars/postgresql-42.7.4.jar

USER airflow
COPY requirements.txt /tmp/requirements.txt
RUN pip install --no-cache-dir "apache-airflow==${AIRFLOW_VERSION}" -r /tmp/requirements.txt pytest
