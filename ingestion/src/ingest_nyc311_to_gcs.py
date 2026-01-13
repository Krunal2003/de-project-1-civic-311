import os
import json
import sys
from datetime import datetime, timedelta, timezone

import requests
from dotenv import load_dotenv
from google.cloud import storage


NYC_311_ENDPOINT = "https://data.cityofnewyork.us/resource/erm2-nwe9.json"


def yesterday_utc_date_str() -> str:
    """Return yesterday's date in YYYY-MM-DD (UTC)."""
    now_utc = datetime.now(timezone.utc)
    yday = now_utc.date() - timedelta(days=1)
    return yday.isoformat()


def build_query_params(date_str: str, limit: int = 50000, offset: int = 0) -> dict:
    """
    Build Socrata API query params.
    We filter by created_date from [date_str 00:00:00, next day 00:00:00).
    """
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


def fetch_all_records_for_date(date_str: str, page_size: int = 50000, max_pages: int = 10) -> list[dict]:
    """
    Fetch all records for a given date using pagination.
    Socrata supports $limit and $offset.

    max_pages prevents accidental infinite loops.
    """
    all_rows: list[dict] = []
    offset = 0

    for _ in range(max_pages):
        params = build_query_params(date_str=date_str, limit=page_size, offset=offset)
        resp = requests.get(NYC_311_ENDPOINT, params=params, timeout=60)
        resp.raise_for_status()
        rows = resp.json()

        if not rows:
            break

        all_rows.extend(rows)
        offset += page_size

        # If we got fewer than page_size, we are done.
        if len(rows) < page_size:
            break

    return all_rows


def to_jsonl_bytes(rows: list[dict]) -> bytes:
    """Convert list of dicts to JSONL bytes."""
    lines = [json.dumps(r, separators=(",", ":"), ensure_ascii=False) for r in rows]
    return ("\n".join(lines) + "\n").encode("utf-8")


def upload_bytes_to_gcs(bucket_name: str, object_path: str, data: bytes) -> None:
    """
    Upload bytes to GCS. This is idempotent because we overwrite the same object path.
    """
    client = storage.Client()
    bucket = client.bucket(bucket_name)
    blob = bucket.blob(object_path)

    blob.upload_from_string(data, content_type="application/json")
    print(f"Uploaded to gs://{bucket_name}/{object_path} ({len(data)} bytes)")


def main():
    load_dotenv()

    bucket_name = os.getenv("GCS_RAW_BUCKET")
    if not bucket_name:
        print("ERROR: Missing GCS_RAW_BUCKET in .env", file=sys.stderr)
        sys.exit(1)

    date_str = yesterday_utc_date_str()

    print(f"Fetching NYC 311 data for date={date_str} ...")
    rows = fetch_all_records_for_date(date_str=date_str)

    print(f"Fetched {len(rows)} records.")
    data = to_jsonl_bytes(rows)

    object_path = f"nyc311/raw/date={date_str}/data.jsonl"
    upload_bytes_to_gcs(bucket_name=bucket_name, object_path=object_path, data=data)


if __name__ == "__main__":
    main()
