FROM apache/airflow:3.1.0-python3.13

ENV PYTHONDONTWRITEBYTECODE=1 \
    PYTHONUNBUFFERED=1

USER root

# Java + أدوات البناء لـ PostgreSQL
RUN apt-get update && \
    apt-get install -y --no-install-recommends \
        openjdk-17-jre-headless \
        procps \
        gcc \
        libpq-dev && \
    apt-get clean && rm -rf /var/lib/apt/lists/*

# تحديد مسار Java الفعلي (يعمل على amd64 و arm64)
RUN ln -s "$(dirname "$(dirname "$(readlink -f "$(which java)")")")" /opt/java

ENV JAVA_HOME=/opt/java
ENV PATH="${JAVA_HOME}/bin:${PATH}"

# تحقق أثناء البناء
RUN java -version


ADD https://repo1.maven.org/maven2/org/postgresql/postgresql/42.7.4/postgresql-42.7.4.jar /opt/jars/postgresql-42.7.4.jar
RUN chmod 644 /opt/jars/postgresql-42.7.4.jar



# مجلدات Spark
RUN mkdir -p /opt/airflow/spark_jobs /opt/airflow/spark_data && \
    chown -R airflow: /opt/airflow/spark_jobs /opt/airflow/spark_data





USER airflow

WORKDIR /opt/airflow

# PostgreSQL JDBC Driver
USER root

RUN mkdir -p /opt/spark/jars

ADD https://jdbc.postgresql.org/download/postgresql-42.7.5.jar \
    /opt/spark/jars/postgresql.jar

RUN test -s /opt/spark/jars/postgresql.jar && \
    chown -R airflow:root /opt/spark

USER airflow


COPY --chown=airflow:root requirements.txt /tmp/requirements.txt

RUN pip install --no-cache-dir -r /tmp/requirements.txt