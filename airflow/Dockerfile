FROM apache/airflow:2.8.1

USER root

# Optional: install Postgres client or others
RUN apt-get update && apt-get install -y \
    postgresql-client && \
    apt-get clean

USER airflow
