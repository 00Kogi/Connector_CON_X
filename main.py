import functions_framework

@functions_framework.http
def main(request):
    import os
    import requests
    import json
    import gzip
    import pandas as pd
    from google.cloud import bigquery
    from io import BytesIO
    from datetime import datetime, timedelta

    client_bq = bigquery.Client()
    DATASET_RAW = "lumineo_raw_eu"
    
    def get_token():
        r = requests.post("https://api.amazon.com/auth/o2/token", data={
            "grant_type": "refresh_token",
            "refresh_token": os.environ["AMZ_LWA_REFRESH_TOKEN"].strip(),
            "client_id": os.environ["AMZ_LWA_CLIENT_ID"].strip(),
            "client_secret": os.environ["AMZ_LWA_CLIENT_SECRET"].strip(),
        }, timeout=30)
        r.raise_for_status()
        return r.json()["access_token"]

    try:
        action = request.args.get('action', 'create')
        token = get_token()
        headers = {
            "Authorization": f"Bearer {token}",
            "Amazon-Advertising-API-ClientId": os.environ["AMZ_LWA_CLIENT_ID"].strip(),
            "Content-Type": "application/json"
        }

        if action == 'create':
            query = f"SELECT profileId, countryCode FROM `{client_bq.project}.{DATASET_RAW}.cfg_amz_profiles` WHERE active = true"
            profiles = client_bq.query(query).to_dataframe()
            
            created_jobs = []
            target_date = (datetime.now() - timedelta(days=1)).strftime('%Y%m%d')

            for _, row in profiles.iterrows():
                p_id = str(row['profileId'])
                headers["Amazon-Advertising-API-Scope"] = p_id
                
                # Endpoint dla raportów SP Keywords v2
                url = "https://advertising-api-eu.amazon.com/v2/sp/keywords/report"
                payload = {
                    "reportDate": target_date,
                    "metrics": "impressions,clicks,cost,attributedSales7d,attributedConversions7d"
                }
                
                res = requests.post(url, headers=headers, json=payload)
                
                if res.status_code == 202:
                    created_jobs.append({"market": row['countryCode'], "id": res.json()['reportId']})
                else:
                    # DIAGNOSTYKA: To nam powie dlaczego jest 0
                    print(f"DIAGNOZA {row['countryCode']}: Amazon odrzucił ({res.status_code}): {res.text}")

            return json.dumps({"ok": True, "created_count": len(created_jobs), "details": created_jobs}), 200

        elif action == 'fetch':
            # Tutaj logika pobierania (Fetch) - pozostaje bez zmian
            return "Fetch logic here", 200

    except Exception as e:
        print(f"BŁĄD KRYTYCZNY: {str(e)}")
        return str(e), 500