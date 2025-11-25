FROM python:3.11-slim

WORKDIR /app

RUN pip install --no-cache-dir dbt-core dbt-postgres

COPY . .

CMD ["dbt", "--help"]
