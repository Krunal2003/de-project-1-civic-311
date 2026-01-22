import os
import json
import sys
import time
import random
import uuid
from datetime import datetime, timedelta, timezone
from typing import Any, Optional

import requests
from dotenv import load_dotenv
from google.cloud import storage
from google.cloud import bigquery


NYC_311_ENDPOINT = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"
RETRYABLE_STATUS_CODES = {429, 500, 502, 503, 504}


def yesterday_utc_date_str() -> str:
    now_utc = datetime.now(timezone.utc)
    yday = now_utc.date() - timedelta(days=1)
    return yday.isoformat()


def build_query_params(date_str: str, limit: int = 50000, offset: int = 0) -> dict[str, Any]:
    start = f"{date_str}T00:00:00.000"
    end_dt = datetime.fromisoformat(date_str) + timedelta(days=1)
    end = f"{end_dt.date().isoformat()}T00:00:00.000"

    where = f"created_date >= '{start}' AND created_date < '{end}'"

    return {
        "$where": where,
        "$limit": limit,
        "$offset": offset,
        "$order": "created_date ASC",
    }


def get_with_retry(
    url: str,
    params: dict[str, Any] | None = None,
    headers: dict[str, str] | None = None,
    max_attempts: int = 7,
    base_delay: float = 1.0,
    max_delay: float = 60.0,
    timeout: int = 60,
) -> requests.Response:
    last_exception: Exception | None = None

    for attempt in range(1, max_attempts + 1):
        try:
            resp = requests.get(url, params=params, headers=headers, timeout=timeout)

            if resp.status_code < 400:
                return resp

            if resp.status_code not in RETRYABLE_STATUS_CODES:
                body = (resp.text or "")[:500]
                raise RuntimeError(f"Non-retryable HTTP {resp.status_code}: {body}")

            sleep_time = min(max_delay, base_delay * (2 ** (attempt - 1)))
            sleep_time += random.uniform(0, 1)

            retry_after = resp.headers.get("Retry-After")
            if retry_after:
                try:
                    sleep_time = max(sleep_time, float(retry_after))
                except ValueError:
                    pass

            print(
                f"[retry] HTTP {resp.status_code} attempt={attempt}/{max_attempts} "
                f"sleep={sleep_time:.2f}s offset={params.get('$offset') if params else None}"
            )
            time.sleep(sleep_time)

        except requests.RequestException as e:
            last_exception = e
            sleep_time = min(max_delay, base_delay * (2 ** (attempt - 1)))
            sleep_time += random.uniform(0, 1)
            print(f"[retry] exception attempt={attempt}/{max_attempts} sleep={sleep_time:.2f}s err={e}")
            time.sleep(sleep_time)

    if last_exception:
        raise last_exception

    raise RuntimeError("Request failed after retries")


def fetch_all_records_for_date(
    date_str: str,
    page_size: int = 50000,
    max_pages: int = 20,
    headers: dict[str, str] | None = None,
) -> list[dict[str, Any]]:
    all_rows: list[dict[str, Any]] = []
    offset = 0

    for page in range(1, max_pages + 1):
        params = build_query_params(date_str=date_str, limit=page_size, offset=offset)

        resp = get_with_retry(
            NYC_311_ENDPOINT,
            params=params,
            headers=headers,
            max_attempts=7,
            base_delay=1.0,
            max_delay=60.0,
            timeout=60,
        )

        rows = resp.json()
        print(f"Fetched page={page} offset={offset} rows={len(rows)}")

        if not rows:
            break

        all_rows.extend(rows)
        offset += page_size

        if len(rows) < page_size:
            break

    return all_rows


def stamp_ingested_at(rows: list[dict[str, Any]], ingested_at_iso: str) -> None:
    for r in rows:
        r["ingested_at"] = ingested_at_iso


def to_jsonl_bytes(rows: list[dict[str, Any]]) -> bytes:
    lines = [json.dumps(r, separators=(",", ":"), ensure_ascii=False) for r in rows]
    return ("\n".join(lines) + "\n").encode("utf-8")


def upload_bytes_to_gcs(bucket_name: str, object_path: str, data: bytes) -> tuple[str, Optional[int], int]:
    """
    Returns: (gcs_uri, gcs_generation, bytes_written)
    """
    client = storage.Client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(object_path)
    blob.upload_from_string(data, content_type="application/json")

    # generation is populated after upload (useful if overwriting same object path)
    generation = blob.generation
    bytes_written = len(data)
    gcs_uri = f"gs://{bucket_name}/{object_path}"

    print(f"Uploaded to {gcs_uri} ({bytes_written} bytes) generation={generation}")
    return gcs_uri, generation, bytes_written

# add near other env reads (in main)

date_str = os.getenv("DATA_DATE") or yesterday_utc_date_str()

# optional: validate format quickly
try:
    datetime.fromisoformat(date_str)  # expects YYYY-MM-DD
except ValueError:
    print("ERROR: DATA_DATE must be YYYY-MM-DD", file=sys.stderr)
    sys.exit(1)


def _env_int(name: str) -> Optional[int]:
    v = os.getenv(name)
    if not v:
        return None
    try:
        return int(v)
    except ValueError:
        return None


def write_run_started(
    bq: bigquery.Client,
    table_fqn: str,
    run_id: str,
    data_date: str,
    ingested_at_iso: str,
) -> None:
    q = f"""
    INSERT `{table_fqn}` (
      run_id,
      data_date,
      ingested_at,
      job_name,
      execution_id,
      task_index,
      attempt,
      status,
      error_message,
      created_at,
      updated_at
    )
    VALUES (
      @run_id,
      @data_date,
      @ingested_at,
      @job_name,
      @execution_id,
      @task_index,
      @attempt,
      "STARTED",
      NULL,
      CURRENT_TIMESTAMP(),
      NULL
    )
    """

    job = bq.query(
        q,
        job_config=bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("run_id", "STRING", run_id),
                bigquery.ScalarQueryParameter("data_date", "DATE", data_date),
                bigquery.ScalarQueryParameter("ingested_at", "TIMESTAMP", ingested_at_iso),
                bigquery.ScalarQueryParameter("job_name", "STRING", os.getenv("CLOUD_RUN_JOB") or os.getenv("JOB_NAME")),
                bigquery.ScalarQueryParameter("execution_id", "STRING", os.getenv("CLOUD_RUN_EXECUTION") or os.getenv("EXECUTION_ID")),
                bigquery.ScalarQueryParameter("task_index", "INT64", _env_int("CLOUD_RUN_TASK_INDEX")),
                bigquery.ScalarQueryParameter("attempt", "INT64", _env_int("CLOUD_RUN_TASK_ATTEMPT")),
            ]
        ),
    )
    job.result()


def update_run_finished(
    bq: bigquery.Client,
    table_fqn: str,
    run_id: str,
    status: str,
    gcs_uri: Optional[str] = None,
    gcs_generation: Optional[int] = None,
    row_count: Optional[int] = None,
    bytes_written: Optional[int] = None,
    error_message: Optional[str] = None,
) -> None:
    # Parameterized UPDATE
    q = f"""
    UPDATE `{table_fqn}`
    SET
      status = @status,
      gcs_uri = COALESCE(@gcs_uri, gcs_uri),
      gcs_generation = COALESCE(@gcs_generation, gcs_generation),
      row_count = COALESCE(@row_count, row_count),
      bytes_written = COALESCE(@bytes_written, bytes_written),
      error_message = @error_message,
      updated_at = CURRENT_TIMESTAMP()
    WHERE run_id = @run_id
    """
    job = bq.query(
        q,
        job_config=bigquery.QueryJobConfig(
            query_parameters=[
                bigquery.ScalarQueryParameter("status", "STRING", status),
                bigquery.ScalarQueryParameter("gcs_uri", "STRING", gcs_uri),
                bigquery.ScalarQueryParameter("gcs_generation", "INT64", gcs_generation),
                bigquery.ScalarQueryParameter("row_count", "INT64", row_count),
                bigquery.ScalarQueryParameter("bytes_written", "INT64", bytes_written),
                bigquery.ScalarQueryParameter("error_message", "STRING", error_message),
                bigquery.ScalarQueryParameter("run_id", "STRING", run_id),
            ]
        ),
    )
    job.result()  # wait / raise on error


def main() -> None:
    load_dotenv()

    bucket_name = os.getenv("GCS_RAW_BUCKET")
    if not bucket_name:
        print("ERROR: Missing GCS_RAW_BUCKET in environment", file=sys.stderr)
        sys.exit(1)

    # Where to write run metadata (A1)
    bq_table = os.getenv("BQ_INGESTION_RUNS_TABLE")  # ex: your-project.ops.ingestion_runs
    if not bq_table:
        print("ERROR: Missing BQ_INGESTION_RUNS_TABLE (ex: your-project.ops.ingestion_runs)", file=sys.stderr)
        sys.exit(1)

    socrata_token = os.getenv("SOCRATA_APP_TOKEN")
    headers: dict[str, str] = {}
    if socrata_token:
        headers["X-App-Token"] = socrata_token

    # Current behavior: always ingest "yesterday UTC"
    date_str = yesterday_utc_date_str()
    ingested_at_iso = datetime.now(timezone.utc).isoformat()

    run_id = str(uuid.uuid4())
    print(f"run_id={run_id} date={date_str} ingested_at={ingested_at_iso}")

    bq = bigquery.Client()

    # 1) Write STARTED row
    write_run_started(bq=bq, table_fqn=bq_table, run_id=run_id, data_date=date_str, ingested_at_iso=ingested_at_iso)

    try:
        print(f"Fetching NYC 311 data for date={date_str} ...")
        rows = fetch_all_records_for_date(date_str=date_str, headers=headers)

        print(f"Fetched {len(rows)} records total.")
        stamp_ingested_at(rows, ingested_at_iso)

        data = to_jsonl_bytes(rows)

        # Keep your current raw layout for now (A2 will improve this later)
        object_path = f"nyc311/raw/date={date_str}/data.jsonl"

        gcs_uri, generation, bytes_written = upload_bytes_to_gcs(
            bucket_name=bucket_name,
            object_path=object_path,
            data=data,
        )

        # 2) Mark SUCCESS with metadata
        update_run_finished(
            bq=bq,
            table_fqn=bq_table,
            run_id=run_id,
            status="SUCCESS",
            gcs_uri=gcs_uri,
            gcs_generation=generation,
            row_count=len(rows),
            bytes_written=bytes_written,
            error_message=None,
        )

        print("Ingestion completed successfully.")

    except Exception as e:
        err = f"{type(e).__name__}: {e}"
        print(f"ERROR: {err}", file=sys.stderr)

        # Mark FAILED (still keep the STARTED row for audit)
        try:
            update_run_finished(
                bq=bq,
                table_fqn=bq_table,
                run_id=run_id,
                status="FAILED",
                error_message=err[:1000],
            )
        except Exception as meta_err:
            print(f"ERROR: failed to update ingestion_runs metadata: {meta_err}", file=sys.stderr)

        raise


if __name__ == "__main__":
    main()
