FROM python:3.11-slim

WORKDIR /app

# system deps (minimal)
RUN pip install --no-cache-dir --upgrade pip

# install python deps
COPY ingestion/requirements.txt /app/ingestion/requirements.txt
RUN pip install --no-cache-dir -r /app/ingestion/requirements.txt

# copy code
COPY ingestion /app/ingestion

# Cloud Run uses ADC; no .env in container
ENV PYTHONUNBUFFERED=1

CMD ["python", "ingestion/src/ingest_nyc311_to_gcs.py"]
