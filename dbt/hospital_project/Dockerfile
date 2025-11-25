FROM python:3.11-slim

# Install system dependencies
RUN apt-get update && apt-get install -y --no-install-recommends \
    build-essential \
    libpq-dev \
    gcc \
    curl \
    && rm -rf /var/lib/apt/lists/*

# Create working directory
WORKDIR /usr/app/dbt

# Upgrade pip
RUN pip install --upgrade pip setuptools wheel

# Install dbt-postgres standalone package
RUN pip install --default-timeout=200 dbt-postgres

# Copy dbt project files
COPY . /usr/app/dbt

CMD ["dbt", "--help"]
