FROM python:3.11-slim

WORKDIR /app
RUN pip install --no-cache-dir --upgrade pip

# Install dbt-bigquery (pin if you want)
RUN pip install --no-cache-dir dbt-bigquery==1.11.0

# Copy dbt project
COPY dbt/nyc311_dbt /app/dbt/nyc311_dbt

# dbt needs a profiles.yml; we'll mount via env/secret at runtime
ENV DBT_PROFILES_DIR=/app/dbt_profile
ENV PYTHONUNBUFFERED=1

WORKDIR /app/dbt/nyc311_dbt
CMD ["dbt", "build", "--no-partial-parse"]
