"""Google Books API -> immutable daily Bronze JSON."""
import json
import os
from datetime import date, datetime, timezone
from zoneinfo import ZoneInfo
from urllib.parse import urlencode
from urllib.request import urlopen
from urllib.error import HTTPError, URLError

import boto3
from botocore.exceptions import ClientError

s3 = boto3.client("s3")
IST = ZoneInfo("Asia/Kolkata")


def logical_date(event):
    value = event.get("scheduled_time")
    if not value:
        return datetime.now(IST).date()
    t = datetime.fromisoformat(value.replace("Z", "+00:00"))
    if t.tzinfo is None:
        raise ValueError("scheduled_time must contain a timezone")
    return t.astimezone(IST).date()


def lambda_handler(event, context):
    day = logical_date(event or {})
    start = date.fromisoformat(os.environ["PIPELINE_START_DATE"])
    batch = (day - start).days
    if not 0 <= batch < 3:
        return {"status": "OUTSIDE_DEMO_WINDOW", "ingestion_date": str(day)}

    bucket = os.environ["BUCKET_NAME"]
    size = int(os.environ.get("MAX_RESULTS", "20"))
    if not 1 <= size <= 40:
        raise ValueError("MAX_RESULTS must be 1..40")
    params = {
        "q": os.environ.get("BOOK_QUERY", "python programming"),
        "key": os.environ["GOOGLE_BOOKS_API_KEY"],
        "startIndex": batch * size,
        "maxResults": size,
        "printType": "books",
    }
    url = "https://www.googleapis.com/books/v1/volumes?" + urlencode(params)
    try:
        with urlopen(url, timeout=25) as response:
            raw = response.read()
        data = json.loads(raw)
    except HTTPError as exc:
        # Never log a URL containing the API key.
        raise RuntimeError(f"Books API HTTP {exc.code}") from None
    except (URLError, TimeoutError, ValueError):
        raise RuntimeError("Books API connection or JSON error") from None

    if (not isinstance(data, dict) or "error" in data
            or not isinstance(data.get("totalItems"), int)
            or not isinstance(data.get("items", []), list)):
        raise ValueError("Unexpected Books API response")
    if data["totalItems"] > 0 and "items" not in data:
        # An exhausted page can be empty; don't pretend it contains books.
        print("No items returned for this page")

    key = f"bronze/google_books/ingestion_date={day}/books.json"
    try:
        s3.put_object(Bucket=bucket, Key=key, Body=raw,
                      ContentType="application/json", IfNoneMatch="*")
    except ClientError as exc:
        code = exc.response["Error"]["Code"]
        if code in ("PreconditionFailed", "412"):
            print("Already exists:", key)
            return {"status": "ALREADY_EXISTS", "key": key}
        raise
    result = {"status": "INGESTED", "key": key,
              "ingestion_date": str(day), "start_index": batch * size,
              "records": len(data.get("items", []))}
    print(json.dumps(result))
    return result
