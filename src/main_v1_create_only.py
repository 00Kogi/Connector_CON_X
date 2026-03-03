import os
import json
import uuid
import gzip
import requests
from datetime import datetime, timedelta, timezone
from google.cloud import bigquery

# --- KONFIGURACJA ŚRODOWISKA ---
PROJECT_ID = "lumineo-data"
DATASET_RAW = "lumineo_raw_eu"
AMZ_API_BASE = "https://advertising-api-eu.amazon.com"

# --- MAPOWANIE RAPORTÓW (Fundament 90% decyzji) ---
REPORT_CONFIGS = {
    "search_terms": {
        "reportTypeId": "spSearchTerm",
        "table": "src_amz_ads_search_terms_daily_eu",
        "groupBy": ["searchTerm"],
        "columns": ["date", "campaignId", "adGroupId", "searchTerm", "impressions", "clicks", "cost", "purchases7d", "sales7d"]
    },
    "product_ads": {
        "reportTypeId": "spAdvertisedProduct",
        "table": "src_amz_ads_product_daily_eu",
        "columns": ["date", "campaignId", "adGroupId", "adId", "sku", "asin", "impressions", "clicks", "cost", "purchases7d", "sales7d"]
    },
    "targeting": {
        "reportTypeId": "spTargeting",
        "table": "src_amz_ads_targets_daily_eu",
        "columns": ["date", "campaignId", "adGroupId", "targetId", "targetingExpression", "targetingType", "impressions", "clicks", "cost", "purchases7d", "sales7d"]
    }
}

_bq = None
def bq_client():
    global _bq
    if _bq is None: _bq = bigquery.Client()
    return _bq

def get_token():
    client_id = os.environ["AMZ_LWA_CLIENT_ID"].strip()
    client_secret = os.environ["AMZ_LWA_CLIENT_SECRET"].strip()
    refresh_token = os.environ["AMZ_LWA_REFRESH_TOKEN"].strip()

    # DEBUG: To nam powie, czy klucze są "całe" bez ich ujawniania
    print(f"DEBUG: CID length: {len(client_id)}, Starts: {client_id[:4]}")
    print(f"DEBUG: Secret length: {len(client_secret)}, Starts: {client_secret[:4]}")
    print(f"DEBUG: Refresh length: {len(refresh_token)}, Starts: {refresh_token[:4]}")

    r = requests.post("https://api.amazon.com/auth/o2/token", data={
        "grant_type": "refresh_token",
        "refresh_token": refresh_token,
        "client_id": client_id,
        "client_secret": client_secret,
    }, timeout=30)
    
    if r.status_code != 200:
        print(f"AMZ AUTH ERROR: {r.text}")
    r.raise_for_status()
    return r.json()["access_token"]

# --- FUNKCJA CREATE ---
def create_report_job(token, profile_id, report_key, start_date):
    cfg = REPORT_CONFIGS[report_key]
    headers = {
        "Authorization": f"Bearer {token}",
        "Amazon-Advertising-API-ClientId": os.environ["AMZ_LWA_CLIENT_ID"],
        "Amazon-Advertising-API-Scope": str(profile_id),
        "Content-Type": "application/vnd.createasyncreportrequest.v3+json",
    }
    body = {
        "name": f"LUMINEO_{report_key}_{start_date}",
        "startDate": start_date,
        "endDate": start_date,
        "configuration": {
            "adProduct": "SPONSORED_PRODUCTS",
            "reportTypeId": cfg["reportTypeId"],
            "timeUnit": "DAILY",
            "format": "GZIP_JSON",
            "columns": cfg["columns"],
        }
    }
    if "groupBy" in cfg: body["configuration"]["groupBy"] = cfg["groupBy"]
    
    r = requests.post(f"{AMZ_API_BASE}/reporting/reports", headers=headers, json=body, timeout=30)
    r.raise_for_status()
    return r.json()["reportId"]

# --- FUNKCJA FETCH & LOAD (Stabilność + Flattening) ---
def fetch_and_load(token, profile_id, report_id, report_key):
    cfg = REPORT_CONFIGS[report_key]
    headers = {
        "Authorization": f"Bearer {token}",
        "Amazon-Advertising-API-ClientId": os.environ["AMZ_LWA_CLIENT_ID"],
        "Amazon-Advertising-API-Scope": str(profile_id),
    }
    
    # 1. Polling Status
    res = requests.get(f"{AMZ_API_BASE}/reporting/reports/{report_id}", headers=headers, timeout=30)
    status_data = res.json()
    if status_data["status"] != "COMPLETED":
        return {"status": status_data["status"], "msg": "Still processing or failed"}

    # 2. Download & Decompress
    report_url = status_data["url"]
    file_res = requests.get(report_url, timeout=60)
    content = gzip.decompress(file_res.content)
    raw_rows = json.loads(content)

    # 3. Explicit Flattening (Tarcza Typów)
    final_rows = []
    for row in raw_rows:
        flat_row = {col: row.get(col) for col in cfg["columns"]}
        flat_row["profile_id"] = int(profile_id)
        flat_row["_loaded_at"] = datetime.now(timezone.utc).isoformat()
        final_rows.append(flat_row)

    # 4. Idempotent Load (Write Truncate na partycję daty)
    table_id = f"{PROJECT_ID}.{DATASET_RAW}.{cfg['table']}"
    report_date = raw_rows[0]['date'] if raw_rows else None
    
    if report_date:
        # Transakcyjne czyszczenie i wstawianie
        job_config = bigquery.LoadJobConfig(
            write_disposition="WRITE_APPEND", # Używamy append, ale usuwamy wcześniej manualnie dla precyzji
            schema_update_options=[bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION],
            time_partitioning=bigquery.TimePartitioning(field="date")
        )
        # Czyścimy stare dane dla tej daty i profilu
        bq_client().query(f"DELETE FROM `{table_id}` WHERE date = '{report_date}' AND profile_id = {profile_id}").result()
        # Wstawiamy nowe
        bq_client().load_table_from_json(final_rows, table_id, job_config=job_config).result()

    return {"status": "SUCCESS", "rows": len(final_rows)}

def main(request):
    # Logika wywołania przez Scheduler: ?action=create&reportType=search_terms
    # Lub przez system pollujący: ?action=fetch&reportId=XYZ&reportType=search_terms&profileId=123
    args = request.args
    token = get_token()
    action = args.get("action", "create")
    rtype = args.get("reportType", "search_terms")
    
    if action == "create":
        # Obsługa wielu profili (pobieranych z BQ)
        query = f"SELECT profileId FROM `{DATASET_RAW}.cfg_amz_profiles` WHERE active = TRUE"
        profiles = [r["profileId"] for r in bq_client().query(query)]
        date_str = args.get("date", (datetime.now(timezone.utc) - timedelta(days=1)).strftime('%Y-%m-%d'))
        
        results = []
        for pid in profiles:
            rid = create_report_job(token, pid, rtype, date_str)
            results.append({"profileId": pid, "reportId": rid})
        return json.dumps({"ok": True, "created": results}), 200
    
    elif action == "fetch":
        res = fetch_and_load(token, args["profileId"], args["reportId"], rtype)
        return json.dumps(res), 200