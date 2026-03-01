import traceback
import os
import re
import json
import uuid
import time
import gzip
import requests
from datetime import datetime, timezone

from google.cloud import bigquery

AMZ_API_BASE = "https://advertising-api-eu.amazon.com"

PROFILE_ID = os.environ.get("AMZ_PROFILE_ID")  # required
EVENTS_TABLE = os.environ.get("EVENTS_TABLE")  # required: dataset.table
RAW_TABLE = os.environ.get("RAW_TABLE")        # required: dataset.table

# --- helpers ---
def now_iso():
    return datetime.now(timezone.utc).isoformat()

def bq_client():
    return bigquery.Client()

def bq_log_event(event_type: str, job_id: str, report_id: str, status: str | None = None,
                 detail: str | None = None, url: str | None = None, start_date: str | None = None,
                 end_date: str | None = None, source: str = "amz-report-fetch"):
    """
    Append-only event log (no UPDATE/DELETE => no streaming buffer problem).
    """
    row = {
        "ts": now_iso(),
        "report_id": report_id,
        "event": event_type,  # POLL | COMPLETED | FAILED | STILL_PENDING | SKIPPED_ALREADY_LOADED
        "url": url,
        "detail": f"job_id={job_id} status={status} startDate={start_date} endDate={end_date} profile_id={PROFILE_ID} source={source} | {detail or ''}",
    }
    errors = bq_client().insert_rows_json(EVENTS_TABLE, [row])
    if errors:
        print("BQ insert event errors:", errors)

def get_token():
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

def amz_headers(token: str):
    return {
        "Authorization": f"Bearer {token}",
        "Amazon-Advertising-API-ClientId": os.environ["AMZ_LWA_CLIENT_ID"],
        "Amazon-Advertising-API-Scope": PROFILE_ID,
        "Accept": "application/json",
    }

def amz_get_report(token: str, report_id: str):
    r = requests.get(f"{AMZ_API_BASE}/reporting/reports/{report_id}",
                     headers=amz_headers(token), timeout=30)
    r.raise_for_status()
    return r.json()

def download_report(url: str) -> bytes:
    # url is pre-signed s3 url
    r = requests.get(url, timeout=60)
    r.raise_for_status()
    return r.content

def parse_gzip_json_bytes(gz_bytes: bytes):
    # Amazon returns .json.gz (gzip compressed)
    data = gzip.decompress(gz_bytes)
    txt = data.decode("utf-8")
    # It may be JSON array or NDJSON; handle both
    txt_stripped = txt.lstrip()
    if txt_stripped.startswith("["):
        return json.loads(txt)
    # NDJSON
    out = []
    for line in txt.splitlines():
        line = line.strip()
        if not line:
            continue
        out.append(json.loads(line))
    return out


def get_profile_id_for_report(report_id: str) -> int | None:
    """Resolve profileId from amz_report_job_events (detail contains profile_id=...)."""
    client = bq_client()
    q = """
    SELECT detail
    FROM `lumineo_raw_eu.amz_report_job_events`
    WHERE report_id = @rid AND event = 'CREATED'
    ORDER BY ts DESC
    LIMIT 1
    """
    cfg = bigquery.QueryJobConfig(
        query_parameters=[bigquery.ScalarQueryParameter("rid", "STRING", report_id)]
    )
    rows = list(client.query(q, job_config=cfg).result())
    if not rows:
        return None
    detail = rows[0]["detail"] or ""
    m = re.search(r'profile_id=(\d+)', detail)
    return int(m.group(1)) if m else None

def bq_load_rows(rows: list[dict]):
    """
    Load JSON rows into RAW_TABLE via load_table_from_json.
    Assumes RAW_TABLE schema already exists (as you have).
    """
    client = bq_client()
    job_config = bigquery.LoadJobConfig(
        source_format=bigquery.SourceFormat.NEWLINE_DELIMITED_JSON,
        write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
        ignore_unknown_values=True,
    )

    # bigquery wants NDJSON for load_table_from_file; easiest: use load_table_from_json
    load_job = client.load_table_from_json(rows, RAW_TABLE, job_config=job_config)
    load_job.result()

def main(request):
    try:
        # DEBUG: return exception text on 500 (temporary)
        # required env guard (crash early with readable message)
        missing = [k for k, v in {
            "AMZ_PROFILE_ID": PROFILE_ID,
            "EVENTS_TABLE": EVENTS_TABLE,
            "RAW_TABLE": RAW_TABLE,
            "AMZ_LWA_CLIENT_ID": os.environ.get("AMZ_LWA_CLIENT_ID"),
            "AMZ_LWA_CLIENT_SECRET": os.environ.get("AMZ_LWA_CLIENT_SECRET"),
            "AMZ_LWA_REFRESH_TOKEN": os.environ.get("AMZ_LWA_REFRESH_TOKEN"),
        }.items() if not v]
        if missing:
            return (f"Missing env vars: {', '.join(missing)}", 500)

        report_id = request.args.get("reportId")
        job_id = request.args.get("jobId") or uuid.uuid4().hex
        start_date = request.args.get("startDate")
        end_date = request.args.get("endDate")

        
        if not report_id:
            # batch mode: pick up to 3 CREATED reports that are not COMPLETED yet
            client = bq_client()
            q = """
            WITH created AS (
              SELECT report_id, MAX(ts) AS ts
              FROM `lumineo_raw_eu.amz_report_job_events`
              WHERE event = 'CREATED'
              GROUP BY report_id
            ),
            completed AS (
              SELECT DISTINCT report_id
              FROM `lumineo_raw_eu.amz_report_job_events`
              WHERE event = 'COMPLETED'
            )
            SELECT c.report_id
            FROM created c
            LEFT JOIN completed d USING(report_id)
            WHERE d.report_id IS NULL
            ORDER BY c.ts
            LIMIT 3
            """
            pending_ids = [r["report_id"] for r in client.query(q).result()]
            if not pending_ids:
                return (json.dumps({"ok": True, "result": "NO_PENDING"}), 200, {"Content-Type": "application/json"})

            results = []
            for rid in pending_ids:
                # batch idempotency guard: skip if already COMPLETED for this report_id
                q_done = """SELECT 1 FROM `lumineo_raw_eu.amz_report_job_events`
                            WHERE report_id=@rid AND event='COMPLETED' LIMIT 1"""
                cfg_done = bigquery.QueryJobConfig(
                    query_parameters=[bigquery.ScalarQueryParameter("rid", "STRING", rid)]
                )
                if list(client.query(q_done, job_config=cfg_done).result()):
                    bq_log_event(event_type="SKIPPED_ALREADY_LOADED", job_id=uuid.uuid4().hex, report_id=rid,
                                 status="COMPLETED", detail="already completed; batch skip", url=None,
                                 start_date=start_date, end_date=end_date)
                    results.append({"report_id": rid, "result": "SKIPPED_ALREADY_LOADED"})
                    continue

                token = get_token()
                info = amz_get_report(token, rid)
                status = info.get("status")
                url = info.get("url")

                if status != "COMPLETED":
                    bq_log_event(event_type="STILL_PENDING", job_id=uuid.uuid4().hex, report_id=rid,
                                 status=status, detail="still pending", url=url,
                                 start_date=start_date, end_date=end_date)
                    results.append({"report_id": rid, "result": "STILL_PENDING", "status": status})
                    continue

                if not url:
                    bq_log_event(event_type="FAILED", job_id=uuid.uuid4().hex, report_id=rid,
                                 status="COMPLETED", detail="COMPLETED but url is null", url=None,
                                 start_date=start_date, end_date=end_date)
                    results.append({"report_id": rid, "result": "FAILED", "detail": "url is null"})
                    continue

                gz_bytes = download_report(url)
                rows = parse_gzip_json_bytes(gz_bytes)

                # FIX: always coerce attributedSalesSameSku7d -> attributedSalesSameSku7d_f (FLOAT)
                # and drop original field to avoid INT cast failures in BQ load jobs.
                for r in rows:
                    if "attributedSalesSameSku7d" in r and r["attributedSalesSameSku7d"] is not None:
                        try:
                            r["attributedSalesSameSku7d_f"] = float(r["attributedSalesSameSku7d"])
                        except Exception:
                            r["attributedSalesSameSku7d_f"] = None
                        del r["attributedSalesSameSku7d"]

                # ENRICH: attach report_id + profileId to every row (for market join)
                pid = get_profile_id_for_report(rid)
                for r in rows:
                    r["report_id"] = rid
                    r["profileId"] = pid
                bq_load_rows(rows)

                bq_log_event(event_type="COMPLETED", job_id=uuid.uuid4().hex, report_id=rid,
                             status="COMPLETED", detail=f"loaded_rows={len(rows)}", url=url,
                             start_date=start_date, end_date=end_date)
                results.append({"report_id": rid, "result": "COMPLETED", "rows": len(rows)})

            return (json.dumps({"ok": True, "result": "BATCH", "processed": results}), 200, {"Content-Type": "application/json"})
        token = get_token()

        info = amz_get_report(token, report_id)
        status = info.get("status")
        url = info.get("url")

        if status != "COMPLETED":
            bq_log_event(
                event_type="STILL_PENDING",
                job_id=job_id,
                report_id=report_id,
                status=status,
                detail="still pending",
                url=url,
                start_date=start_date,
                end_date=end_date,
            )
            return (json.dumps({"ok": True, "report_id": report_id, "job_id": job_id, "result": "STILL_PENDING", "status": status}), 200, {"Content-Type": "application/json"})

        # COMPLETED
        if not url:
            bq_log_event(
                event_type="FAILED",
                job_id=job_id,
                report_id=report_id,
                status=status,
                detail="COMPLETED but url is null",
                url=None,
                start_date=start_date,
                end_date=end_date,
            )
            return (json.dumps({"ok": False, "report_id": report_id, "job_id": job_id, "result": "FAILED", "detail": "url is null"}), 500, {"Content-Type": "application/json"})

        gz_bytes = download_report(url)
        rows = parse_gzip_json_bytes(gz_bytes)

        # enrich optional metadata if you want
        # (leave as-is; RAW table schema must accept these fields if you add them)

        # ENRICH: attach report_id + profileId to every row (for market join)
        pid = get_profile_id_for_report(rid)
        for r in rows:
            r["report_id"] = rid
            r["profileId"] = pid
        bq_load_rows(rows)

        bq_log_event(
            event_type="COMPLETED",
            job_id=job_id,
            report_id=report_id,
            status="COMPLETED",
            detail=f"loaded_rows={len(rows)}",
            url=url,
            start_date=start_date,
            end_date=end_date,
        )

        return (json.dumps({"ok": True, "report_id": report_id, "job_id": job_id, "result": "COMPLETED", "rows": len(rows)}), 200, {"Content-Type": "application/json"})

    except Exception as e:
        tb = traceback.format_exc()
        print(tb)
        return (tb, 500)
