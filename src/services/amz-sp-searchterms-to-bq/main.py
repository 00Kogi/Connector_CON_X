import os
import time
import gzip
import json
import io
from datetime import datetime, timedelta
import requests
from google.cloud import bigquery

# =========================
# ENV
# =========================
LWA_CLIENT_ID = os.environ["AMZ_LWA_CLIENT_ID"]
LWA_CLIENT_SECRET = os.environ["AMZ_LWA_CLIENT_SECRET"]
LWA_REFRESH_TOKEN = os.environ["AMZ_LWA_REFRESH_TOKEN"]

AMZ_PROFILE_ID = os.environ["AMZ_PROFILE_ID"]          # np. 3179864037809756
BQ_TABLE = os.environ["BQ_TABLE"]                      # np. lumineo-data.lumineo_raw_eu.amz_sp_search_terms_raw

AMZ_API_BASE = "https://advertising-api-eu.amazon.com"
LWA_TOKEN_URL = "https://api.amazon.com/auth/o2/token"


# =========================
# AUTH
# =========================
def get_access_token() -> str:
    payload = {
        "grant_type": "refresh_token",
        "refresh_token": LWA_REFRESH_TOKEN,
        "client_id": LWA_CLIENT_ID,
        "client_secret": LWA_CLIENT_SECRET,
    }
    r = requests.post(LWA_TOKEN_URL, data=payload, timeout=30)
    r.raise_for_status()
    return r.json()["access_token"]


# =========================
# REPORT: CREATE
# =========================
def create_report(token: str, start_date: str, end_date: str) -> str:
    url = f"{AMZ_API_BASE}/reporting/reports"
    headers = {
        "Authorization": f"Bearer {token}",
        "Amazon-Advertising-API-ClientId": LWA_CLIENT_ID,
        "Amazon-Advertising-API-Scope": AMZ_PROFILE_ID,
        "Content-Type": "application/json",
        "Accept": "application/json",
    }

    # ✅ columns które przeszły u Ciebie w Make.com (bez targetId)
    columns = [
        "date",
        "campaignId",
        "campaignName",
        "campaignStatus",
        "adGroupId",
        "adGroupName",
        "targeting",
        "portfolioId",
        "campaignBudgetAmount",
        "campaignBudgetType",
        "campaignBudgetCurrencyCode",
        "keywordBid",
        "keywordType",
        "adKeywordStatus",
        "keywordId",
        "keyword",
        "matchType",
        "searchTerm",
        "impressions",
        "clicks",
        "cost",
        "clickThroughRate",
        "costPerClick",
        "purchases7d",
        "sales7d",
        "unitsSoldClicks7d",
        "purchasesSameSku7d",
        "attributedSalesSameSku7d",
        "unitsSoldSameSku7d",
    ]

    body = {
        "name": "SP Search Terms",
        "startDate": start_date,
        "endDate": end_date,
        "configuration": {
            "adProduct": "SPONSORED_PRODUCTS",
            "reportTypeId": "spSearchTerm",
            "timeUnit": "DAILY",
            "format": "GZIP_JSON",
            "groupBy": ["searchTerm"],
            "columns": columns,
        },
    }

    r = requests.post(url, headers=headers, json=body, timeout=30)

    # ✅ 425 = duplikat; zwróć reportId z detail zamiast 500
    if r.status_code == 425:
        data = r.json() if r.content else {}
        detail = (data or {}).get("detail", "")
        dup_id = detail.split(":")[-1].strip()
        if dup_id:
            print("AMZ duplicate detected, reuse reportId:", dup_id)
            return dup_id
        r.raise_for_status()

    if not r.ok:
        print("AMZ create_report failed:", r.status_code, r.text)
        r.raise_for_status()

    return r.json()["reportId"]


# =========================
# REPORT: STATUS + DOWNLOAD
# =========================
def wait_for_report(token: str, report_id: str, timeout_sec: int = 600) -> str:
    url = f"{AMZ_API_BASE}/reporting/reports/{report_id}"
    headers = {
        "Authorization": f"Bearer {token}",
        "Amazon-Advertising-API-ClientId": LWA_CLIENT_ID,
        "Amazon-Advertising-API-Scope": AMZ_PROFILE_ID,
        "Accept": "application/json",
    }

    t0 = time.time()
    while True:
        r = requests.get(url, headers=headers, timeout=30)
        r.raise_for_status()
        data = r.json()
        status = data.get("status")

        if status == "SUCCESS":
            # w v3 bywa "url" zamiast "location"
            location = data.get("url") or data.get("location")
            if not location:
                raise RuntimeError(f"Report SUCCESS but no url/location in response: {data}")
            return location

        if status in ("FAILURE", "CANCELLED"):
            raise RuntimeError(f"Report generation failed: {status} ({data})")

        if time.time() - t0 > timeout_sec:
            raise TimeoutError(f"Timed out waiting for report {report_id}")

        time.sleep(10)


def download_and_load(location: str) -> int:
    r = requests.get(location, timeout=120)
    r.raise_for_status()

    with gzip.GzipFile(fileobj=io.BytesIO(r.content)) as f:
        content = f.read()

    rows = json.loads(content)
    if not isinstance(rows, list):
        raise RuntimeError("Downloaded report is not a JSON list")

    client = bigquery.Client()
    errors = client.insert_rows_json(BQ_TABLE, rows)

    if errors:
        print("BQ insert errors:", errors)
        raise RuntimeError(f"BigQuery insert failed, errors count={len(errors)}")

    return len(rows)


# =========================
# ENTRYPOINT
# =========================
def main(request):
    # default: yesterday UTC, ale pozwól podać ?start=YYYY-MM-DD&end=YYYY-MM-DD
    args = request.args or {}
    start = args.get("start")
    end = args.get("end")

    if not start or not end:
        y = (datetime.utcnow() - timedelta(days=1)).strftime("%Y-%m-%d")
        start = y
        end = y

    token = get_access_token()
    report_id = create_report(token, start, end)
    location = wait_for_report(token, report_id)
    n = download_and_load(location)

    return (json.dumps({"status": "ok", "reportId": report_id, "rowsInserted": n}), 200, {"Content-Type": "application/json"})
