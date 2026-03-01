import os
import json
import uuid
from datetime import datetime, timedelta, timezone

import requests
from google.cloud import bigquery

AMZ_API_BASE = "https://advertising-api-eu.amazon.com"

# Default profile (fallback single-market)
DEFAULT_PROFILE_ID = int(os.environ["AMZ_PROFILE_ID"])
EVENTS_TABLE = os.environ["EVENTS_TABLE"]  # lumineo-data.lumineo_raw_eu.amz_report_job_events

CFG_PROFILES_TABLE = os.environ.get("CFG_PROFILES_TABLE", "lumineo_raw_eu.cfg_amz_profiles")

SP_SEARCH_TERMS_COLUMNS = [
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

_bq = None


def bq_client() -> bigquery.Client:
    global _bq
    if _bq is None:
        _bq = bigquery.Client()
    return _bq


def get_token() -> str:
    url = "https://api.amazon.com/auth/o2/token"
    body = {
        "grant_type": "refresh_token",
        "refresh_token": os.environ["AMZ_LWA_REFRESH_TOKEN"],
        "client_id": os.environ["AMZ_LWA_CLIENT_ID"],
        "client_secret": os.environ["AMZ_LWA_CLIENT_SECRET"],
    }
    r = requests.post(url, data=body, timeout=30)
    r.raise_for_status()
    return r.json()["access_token"]


def insert_event(*, job_id: str, report_id: str, event_type: str, status: str,
                 detail: str | None, url: str | None, start_date: str, end_date: str,
                 source: str, profile_id: int):
    row = {
        "ts": datetime.now(timezone.utc).isoformat(),
        "report_id": report_id,
        "event": event_type,  # CREATED
        "url": url,
        "detail": f"job_id={job_id} status={status} startDate={start_date} endDate={end_date} profile_id={profile_id} source={source} | {detail or ''}",
    }
    errors = bq_client().insert_rows_json(EVENTS_TABLE, [row])
    if errors:
        print("BQ insert_rows_json errors:", errors)


def get_active_profiles() -> list[int]:
    q = f"SELECT profileId FROM `{CFG_PROFILES_TABLE}` WHERE active = TRUE"
    rows = list(bq_client().query(q).result())
    return [int(r["profileId"]) for r in rows]


def create_report(*, token: str, profile_id: int, start_date: str, end_date: str) -> str:
    headers = {
        "Authorization": f"Bearer {token}",
        "Amazon-Advertising-API-ClientId": os.environ["AMZ_LWA_CLIENT_ID"],
        "Amazon-Advertising-API-Scope": str(profile_id),
        "Content-Type": "application/vnd.createasyncreportrequest.v3+json",
        "Accept": "application/vnd.createasyncreportresponse.v3+json",
    }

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
            "columns": SP_SEARCH_TERMS_COLUMNS,
            "filters": None,
        },
    }

    r = requests.post(f"{AMZ_API_BASE}/reporting/reports", headers=headers, json=body, timeout=30)
    print("AMZ create_report HTTP:", r.status_code, "profileId=", profile_id)
    print("AMZ create_report RESP:", r.text[:2000])
    r.raise_for_status()
    return r.json()["reportId"]


def main(request):
    # dates default: yesterday UTC
    start_date = request.args.get("startDate")
    end_date = request.args.get("endDate")
    if not start_date or not end_date:
        y = (datetime.now(timezone.utc) - timedelta(days=1)).date()
        start_date = str(y)
        end_date = str(y)

    mode = (request.args.get("mode") or "").lower()
    token = get_token()

    # MODE=ALL: loop active profiles from cfg table
    if mode == "all":
        profiles = get_active_profiles()
        results = []
        for pid in profiles:
            report_id = create_report(token=token, profile_id=pid, start_date=start_date, end_date=end_date)
            job_id = uuid.uuid4().hex
            insert_event(
                job_id=job_id,
                report_id=report_id,
                event_type="CREATED",
                status="PENDING",
                detail=None,
                url=None,
                start_date=start_date,
                end_date=end_date,
                source="amz-report-create",
                profile_id=pid,
            )
            results.append({"profileId": pid, "report_id": report_id, "job_id": job_id})
        return (json.dumps({"ok": True, "mode": "all", "count": len(results), "created": results}),
                200, {"Content-Type": "application/json"})

    # SINGLE profile (default or provided)
    pid = int(request.args.get("profileId") or DEFAULT_PROFILE_ID)
    report_id = create_report(token=token, profile_id=pid, start_date=start_date, end_date=end_date)
    job_id = uuid.uuid4().hex
    insert_event(
        job_id=job_id,
        report_id=report_id,
        event_type="CREATED",
        status="PENDING",
        detail=None,
        url=None,
        start_date=start_date,
        end_date=end_date,
        source="amz-report-create",
        profile_id=pid,
    )
    return (json.dumps({"ok": True, "profileId": pid, "job_id": job_id, "report_id": report_id}),
            200, {"Content-Type": "application/json"})
