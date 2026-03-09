# =============================================================================
# amz-report-create | LUMINEO DATA ENGINE
# VERSION: 2.2
# CHANGELOG:
#   2.0 — 4 SP report types, queue table, dedup
#   2.1 — FIX: portfolioId/targetId/asin/cost→spend
#   2.2 — FIX: roasClicks7d invalid in spCampaigns (only roasClicks14d exists)
#              spend invalid in spTargeting (correct field is cost)
# =============================================================================

import os
import json
import uuid
from datetime import datetime, timedelta, timezone

import requests
from google.cloud import bigquery

AMZ_API_BASE = "https://advertising-api-eu.amazon.com"

PROJECT_ID  = os.environ.get("GCP_PROJECT", "lumineo-data")
DATASET_RAW = "lumineo_raw_eu"
QUEUE_TABLE = f"{PROJECT_ID}.{DATASET_RAW}.amz_report_jobs"

CFG_PROFILES_TABLE = os.environ.get(
    "CFG_PROFILES_TABLE",
    f"{PROJECT_ID}.{DATASET_RAW}.cfg_amz_profiles",
)

REPORT_TYPES: dict[str, dict] = {
    "spCampaigns": {
        "name":    "SP Campaigns",
        "groupBy": ["campaign"],
        "columns": [
            "date", "campaignId", "campaignName", "campaignStatus",
            "campaignBudgetAmount", "campaignBudgetType", "campaignBudgetCurrencyCode",
            "campaignBiddingStrategy",
            "impressions", "clicks", "spend",
            "purchases1d", "sales1d",
            "purchases7d", "sales7d", "unitsSoldClicks7d",
            "purchases14d", "sales14d",
            "purchases30d", "sales30d",
            "roasClicks14d",
            "clickThroughRate", "costPerClick",
        ],
    },
    "spTargeting": {
        "name":    "SP Targeting",
        "groupBy": ["targeting"],
        "columns": [
            "date", "campaignId", "campaignName", "campaignStatus",
            "adGroupId", "adGroupName", "targeting", "matchType", "keyword",
            "campaignBudgetAmount", "campaignBudgetType", "campaignBudgetCurrencyCode",
            "impressions", "clicks", "cost",
            "purchases7d", "sales7d",
            "purchases14d", "sales14d",
            "purchases30d", "sales30d",
            "roasClicks14d",
            "clickThroughRate", "costPerClick",
            "purchasesSameSku7d", "attributedSalesSameSku7d", "unitsSoldSameSku7d",
        ],
    },
    "spSearchTerm": {
        "name":    "SP Search Terms",
        "groupBy": ["searchTerm"],
        "columns": [
            "date", "campaignId", "campaignName", "campaignStatus",
            "adGroupId", "adGroupName", "targeting",
            "campaignBudgetAmount", "campaignBudgetType", "campaignBudgetCurrencyCode",
            "keywordBid", "keywordType", "adKeywordStatus", "keywordId",
            "keyword", "matchType", "searchTerm",
            "impressions", "clicks", "cost",
            "clickThroughRate", "costPerClick",
            "purchases7d", "sales7d", "unitsSoldClicks7d",
            "purchasesSameSku7d", "attributedSalesSameSku7d", "unitsSoldSameSku7d",
        ],
    },
    "spAdvertisedProduct": {
        "name":    "SP Advertised Product",
        "groupBy": ["advertiser"],
        "columns": [
            "date", "campaignId", "campaignName", "campaignStatus",
            "adGroupId", "adGroupName",
            "advertisedSku",
            "campaignBudgetAmount", "campaignBudgetType", "campaignBudgetCurrencyCode",
            "impressions", "clicks", "spend",
            "purchases7d", "sales7d", "unitsSoldClicks7d",
            "purchases14d", "sales14d",
            "purchases30d", "sales30d",
            "purchasesSameSku7d", "attributedSalesSameSku7d",
            "clickThroughRate", "costPerClick",
            "attributedSalesSameSku1d", "attributedSalesSameSku14d", "attributedSalesSameSku30d",
        ],
    },
}

_bq: bigquery.Client | None = None


def bq_client() -> bigquery.Client:
    global _bq
    if _bq is None:
        _bq = bigquery.Client(project=PROJECT_ID, location="europe-central2")
    return _bq


def get_token() -> str:
    r = requests.post(
        "https://api.amazon.com/auth/o2/token",
        data={
            "grant_type":    "refresh_token",
            "refresh_token": os.environ["AMZ_LWA_REFRESH_TOKEN"].strip(),
            "client_id":     os.environ["AMZ_LWA_CLIENT_ID"].strip(),
            "client_secret": os.environ["AMZ_LWA_CLIENT_SECRET"].strip(),
        },
        timeout=30,
    )
    r.raise_for_status()
    return r.json()["access_token"]


def get_active_profiles() -> list[dict]:
    q = f"SELECT profileId, countryCode FROM `{CFG_PROFILES_TABLE}` WHERE active = TRUE"
    rows = list(bq_client().query(q).result())
    return [{"profileId": str(r["profileId"]), "countryCode": r["countryCode"]} for r in rows]


def job_exists(profile_id: str, report_type: str, start_date: str) -> bool:
    sql = f"""
        SELECT COUNT(*) AS cnt
        FROM `{QUEUE_TABLE}`
        WHERE profile_id  = '{profile_id}'
          AND report_type = '{report_type}'
          AND start_date  = DATE('{start_date}')
          AND status NOT IN ('FAILED', 'EXPIRED', 'CANCELLED_DUP')
    """
    rows = list(bq_client().query(sql).result())
    return int(rows[0]["cnt"]) > 0


def create_amz_report(*, token: str, profile_id: str,
                      report_type_id: str, report_def: dict,
                      start_date: str, end_date: str) -> str:
    headers = {
        "Authorization":                   f"Bearer {token}",
        "Amazon-Advertising-API-ClientId": os.environ["AMZ_LWA_CLIENT_ID"].strip(),
        "Amazon-Advertising-API-Scope":    profile_id,
        "Content-Type": "application/vnd.createasyncreportrequest.v3+json",
        "Accept":       "application/vnd.createasyncreportresponse.v3+json",
    }
    body = {
        "name":      report_def["name"],
        "startDate": start_date,
        "endDate":   end_date,
        "configuration": {
            "adProduct":    "SPONSORED_PRODUCTS",
            "reportTypeId": report_type_id,
            "timeUnit":     "DAILY",
            "format":       "GZIP_JSON",
            "groupBy":      report_def["groupBy"],
            "columns":      report_def["columns"],
            "filters":      None,
        },
    }
    r = requests.post(f"{AMZ_API_BASE}/reporting/reports",
                      headers=headers, json=body, timeout=30)
    print(f"[AMZ] create HTTP {r.status_code} | {report_type_id} | profile={profile_id}")
    if r.status_code != 200:
        print(f"[AMZ] response: {r.text[:500]}")
    r.raise_for_status()
    return r.json()["reportId"]


def queue_job(*, job_id: str, report_id: str, profile_id: str,
              report_type: str, start_date: str, end_date: str) -> None:
    sql = f"""
        INSERT INTO `{QUEUE_TABLE}`
            (job_id, report_id, profile_id, report_type,
             start_date, end_date, status, created_at, updated_at)
        VALUES (
            '{job_id}', '{report_id}', '{profile_id}', '{report_type}',
            DATE('{start_date}'), DATE('{end_date}'),
            'PENDING',
            CURRENT_TIMESTAMP(), CURRENT_TIMESTAMP()
        )
    """
    bq_client().query(sql).result()
    print(f"[BQ] QUEUED {report_type} | profile={profile_id} | job_id={job_id}")


def main(request):
    start_date = request.args.get("startDate")
    end_date   = request.args.get("endDate")
    if not start_date or not end_date:
        y          = (datetime.now(timezone.utc) - timedelta(days=1)).date()
        start_date = str(y)
        end_date   = str(y)

    print(f"[DISPATCHER v2.2] start={start_date} end={end_date}")

    token    = get_token()
    profiles = get_active_profiles()

    queued  = 0
    skipped = 0
    errors: list[str] = []

    for profile in profiles:
        pid = profile["profileId"]
        cc  = profile["countryCode"]

        for report_type_id, report_def in REPORT_TYPES.items():

            if job_exists(pid, report_type_id, start_date):
                skipped += 1
                print(f"[SKIP] {report_type_id} | {cc}({pid}) | {start_date}")
                continue

            try:
                report_id = create_amz_report(
                    token=token, profile_id=pid,
                    report_type_id=report_type_id, report_def=report_def,
                    start_date=start_date, end_date=end_date,
                )
                job_id = str(uuid.uuid4())
                queue_job(job_id=job_id, report_id=report_id, profile_id=pid,
                          report_type=report_type_id,
                          start_date=start_date, end_date=end_date)
                queued += 1

            except Exception as exc:
                msg = f"{report_type_id}/{cc}({pid}): {exc}"
                print(f"[ERROR] {msg}")
                errors.append(msg)

    result = {"ok": True, "date": start_date,
              "queued": queued, "skipped": skipped, "errors": errors}
    print(f"[DISPATCHER DONE] {result}")
    return json.dumps(result), 200, {"Content-Type": "application/json"}
