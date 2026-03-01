import requests
import time
import gzip
import json
import io
from datetime import datetime, timedelta
from google.cloud import bigquery

# --- Ustawienia: wprowadź swoje dane ---
CLIENT_ID = "3179864037809756"
CLIENT_SECRET = "amzn1.oa2-cs.v1.b43d33ab3b6f2939a5ff38d6fce67b93efc23c25cf2c376d27fdf27da138860c"
REFRESH_TOKEN = "Atzr|IwEBIIO_hJZbL3cXu_mGRMw1A5_4zR-IWWw5wAo5HC7a65BEOaYSIHGkY73UEVmhR7GSKlIpJSz940e2lqrKXbQV9hN1rUrLO8NGfDeVPutWb6lB5QbRzf1LmmRIcTc3OsA9-0P7e55_DUSNmbJ0tOBu5RWSFNTxKYkG2cdvbr0QoNA1Rjd9B2wNt_qLar9IuqMSJu7fTqUXUXmtda-1d9TKsPpIswrrLceO8xIzi_lDyjkq6hpUpONr__Tvy0rdrHvAxrE1B-acC8tHec6nz5-sFRcnjSJc3asPUwHKLf6rN14v2I_wS4Nb_3IBlYxrSTx45krCDvPcFgNTNHWnbr748S7gYuHm1hUKaLKbGrctfIlCIi_NDkobL7q7muVB6IfyI7wyeC-_zz-rqC3rL62lmzpFNuho1Fq78BbV4WqdyLRvbrkhRl9P7ZWirWpc3CayG9q02pPvEsdjzx6_sZZbcN-g6AfBFSF36Rp8aNBeSkkEI5MM5HUdLbZKoSECvnsp27ObUgwLhS7JxHRRYW2NB78Ea4XM_ST3wdH0u8DNYgr4GeJUvYkpsb64gfWGu08vf-Q"
PROFILE_ID = "amzn1.application-oa2-client.677518e8dea441a29ccd21134ec24fdc"  # Twój Amazon Ads profileId
BQ_TABLE = "lumineo-data.lumineo_raw_eu.amz_sp_search_terms_raw"
# ----------------------------------------

def get_access_token():
    url = "https://api.amazon.com/auth/o2/token"
    payload = {
        "grant_type": "refresh_token",
        "refresh_token": REFRESH_TOKEN,
        "client_id": CLIENT_ID,
        "client_secret": CLIENT_SECRET
    }
    r = requests.post(url, data=payload)
    r.raise_for_status()
    return r.json()["access_token"]

def create_report(token, start_date, end_date):
    url = "https://advertising-api-eu.amazon.com/reporting/reports"
    headers = {
        "Authorization": f"Bearer {token}",
        "Amazon-Advertising-API-ClientId": CLIENT_ID,
        "Amazon-Advertising-API-Scope": PROFILE_ID,
        "Content-Type": "application/json"
    }

    body = {
        "name": "Search Terms",
        "startDate": start_date,
        "endDate": end_date,
        "configuration": {
            "adProduct": "SPONSORED_PRODUCTS",
            "reportTypeId": "spSearchTerm",
            "timeUnit": "DAILY",
            "format": "GZIP_JSON"
        }
    }

    r = requests.post(url, headers=headers, json=body)
    r.raise_for_status()
    return r.json()["reportId"]

def wait_for_report(token, report_id):
    url = f"https://advertising-api-eu.amazon.com/reporting/reports/{report_id}"
    headers = {
        "Authorization": f"Bearer {token}",
        "Amazon-Advertising-API-ClientId": CLIENT_ID,
        "Amazon-Advertising-API-Scope": PROFILE_ID
    }

    while True:
        r = requests.get(url, headers=headers)
        r.raise_for_status()
        data = r.json()
        status = data.get("status", "")
        if status == "SUCCESS":
            return data.get("location")
        if status in ("FAILURE", "CANCELLED"):
            raise Exception(f"Report generation failed: {status}")
        time.sleep(10)  # czekaj, potem ponawiaj zapytanie

def download_and_load(location):
    r = requests.get(location)
    r.raise_for_status()
    with gzip.GzipFile(fileobj=io.BytesIO(r.content)) as f:
        content = f.read()
    rows = json.loads(content)

    client = bigquery.Client()
    errors = client.insert_rows_json(BQ_TABLE, rows)
    if errors:
        print("Errors while inserting:", errors)

def main(request):
    # Możesz przyjmować parametry w request, tutaj załóżmy yesterday
    token = get_access_token()
    yesterday = (datetime.utcnow() - timedelta(days=1)).strftime("%Y-%m-%d")
    report_id = create_report(token, yesterday, yesterday)
    location = wait_for_report(token, report_id)
    download_and_load(location)
    return "Done", 200