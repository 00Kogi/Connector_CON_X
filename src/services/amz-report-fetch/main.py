# =============================================================================
# amz-report-fetch | LUMINEO
# VERSION: 1.5
# CHANGES:
#   1.0 - initial harvester
#   1.1 - switched queue source: amz_report_job_events -> amz_report_jobs
#   1.2 - removed pandas dependency
#   1.3 - replaced source_format with autodetect=True
#   1.4 - dodano alerty Google Chat
#   1.5 - Pipeline Health Ledger: manifest_pipeline_status + daily summary
# =============================================================================
import traceback
import os
import json
import gzip
import requests
from datetime import datetime, date, timezone
from collections import defaultdict

from google.cloud import bigquery
import functions_framework

PROJECT_ID     = os.environ.get("GCP_PROJECT", "lumineo-data")
DATASET_RAW    = "lumineo_raw_eu"
QUEUE_TABLE    = f"{PROJECT_ID}.{DATASET_RAW}.amz_report_jobs"
PIPELINE_TABLE = f"{PROJECT_ID}.{DATASET_RAW}.manifest_pipeline_status"
THRESH_TABLE   = f"{PROJECT_ID}.{DATASET_RAW}.cfg_pipeline_thresholds"
AMZ_API_BASE   = "https://advertising-api-eu.amazon.com"

PROFILE_MARKET = {
    "1266465452556315": "IT",
    "1979904651102024": "ES",
    "3179864037809756": "DE",
    "3459772426148131": "PL",
    "3631842292011240": "UK",
    "4020606154024800": "FR",
}

DEDUP_KEYS = {
    "spCampaigns":         "date,campaignId",
    "spTargeting":         "date,campaignId,adGroupId,targetId",
    "spSearchTerm":        "date,campaignId,adGroupId,keywordId,searchTerm",
    "spAdvertisedProduct": "date,campaignId,adGroupId,asin",
}

client_bq    = bigquery.Client(location="europe-central2")
CHAT_WEBHOOK = os.environ.get("CHAT_WEBHOOK", "")


def notify(text: str):
    if not CHAT_WEBHOOK:
        return
    try:
        requests.post(CHAT_WEBHOOK, json={"text": text}, timeout=10)
    except Exception as e:
        print(f"LUMINEO CHAT ERROR: {e}")


def get_token():
    r = requests.post("https://api.amazon.com/auth/o2/token", data={
        "grant_type":    "refresh_token",
        "refresh_token": os.environ["AMZ_LWA_REFRESH_TOKEN"].strip(),
        "client_id":     os.environ["AMZ_LWA_CLIENT_ID"].strip(),
        "client_secret": os.environ["AMZ_LWA_CLIENT_SECRET"].strip(),
    }, timeout=30)
    r.raise_for_status()
    return r.json()["access_token"]


def parse_gzip_json(gz_bytes: bytes) -> list:
    data = gzip.decompress(gz_bytes).decode("utf-8").lstrip()
    if data.startswith("["):
        return json.loads(data)
    return [json.loads(line) for line in data.splitlines() if line.strip()]


def update_queue(job_id: str, status: str, url: str = None, failure_reason: str = None):
    url_clause  = f", url = '{url[:500]}'" if url else ""
    fail_clause = f", failure_reason = '{str(failure_reason)[:500]}'" if failure_reason else ""
    client_bq.query(f"""
        UPDATE `{QUEUE_TABLE}`
        SET status = '{status}', updated_at = CURRENT_TIMESTAMP()
            {url_clause}{fail_clause}
        WHERE job_id = '{job_id}'
    """).result()


def get_threshold(profile_id: str, report_type: str) -> int:
    try:
        rows = list(client_bq.query(f"""
            SELECT min_rows FROM `{THRESH_TABLE}`
            WHERE profile_id = '{profile_id}' AND report_type = '{report_type}'
            LIMIT 1
        """).result())
        return int(rows[0]["min_rows"]) if rows else 0
    except Exception:
        return 0


def dedup_rows(rows: list, report_type: str) -> tuple:
    keys_def = DEDUP_KEYS.get(report_type, "")
    if not keys_def:
        n = len(rows)
        return rows, n, n, 0
    key_fields = [k.strip() for k in keys_def.split(",")]
    seen, deduped = set(), []
    for r in rows:
        key = tuple(str(r.get(f, "")) for f in key_fields)
        if key not in seen:
            seen.add(key)
            deduped.append(r)
    before = len(rows)
    after  = len(deduped)
    return deduped, before, after, before - after


def log_pipeline(report_date, profile_id, report_type,
                 raw_rows, ingest_status,
                 dedup_before, dedup_after, dedup_removed,
                 threshold_min, threshold_ok):
    market   = PROFILE_MARKET.get(profile_id, "UNKNOWN")
    dedup_key = DEDUP_KEYS.get(report_type, "")
    tok      = "true" if threshold_ok else "false"
    try:
        client_bq.query(f"""
            INSERT INTO `{PIPELINE_TABLE}`
            (report_date, market, profile_id, report_type,
             raw_rows_ingested, ingest_status, ingest_at,
             dedup_rows_before, dedup_rows_after, dedup_removed, dedup_keys,
             mart_status, mart_rows, mart_check_at,
             threshold_min, threshold_ok,
             consecutive_ok_days, agent_decisions, agent_status, updated_at)
            VALUES (
                DATE('{report_date}'), '{market}', '{profile_id}', '{report_type}',
                {raw_rows}, '{ingest_status}', CURRENT_TIMESTAMP(),
                {dedup_before}, {dedup_after}, {dedup_removed}, '{dedup_key}',
                'SKIPPED', 0, NULL,
                {threshold_min}, {tok},
                0, 0, 'SKIPPED', CURRENT_TIMESTAMP()
            )
        """).result()
    except Exception as e:
        print(f"LUMINEO WARN: manifest insert failed: {e}")


def update_streak(report_date: str):
    try:
        client_bq.query(f"""
            UPDATE `{PIPELINE_TABLE}` t
            SET consecutive_ok_days = (
                SELECT COUNT(DISTINCT h.report_date)
                FROM `{PIPELINE_TABLE}` h
                WHERE h.profile_id  = t.profile_id
                  AND h.report_type = t.report_type
                  AND h.threshold_ok = true
                  AND h.report_date BETWEEN DATE_SUB(DATE('{report_date}'), INTERVAL 30 DAY)
                                        AND DATE('{report_date}')
            ),
            updated_at = CURRENT_TIMESTAMP()
            WHERE report_date = DATE('{report_date}')
        """).result()
    except Exception as e:
        print(f"LUMINEO WARN: streak update failed: {e}")


def check_and_send_daily_summary(report_date: str):
    try:
        pending = list(client_bq.query(f"""
            SELECT COUNT(*) as cnt FROM `{QUEUE_TABLE}`
            WHERE DATE(created_at) = '{report_date}' AND status = 'PENDING'
        """).result())
        if pending[0]["cnt"] > 0:
            return

        rows = list(client_bq.query(f"""
            SELECT market, report_type, dedup_rows_after as row_count,
                   dedup_removed, ingest_status, threshold_ok, consecutive_ok_days
            FROM `{PIPELINE_TABLE}`
            WHERE report_date = DATE('{report_date}')
            ORDER BY market, report_type
        """).result())
        if not rows:
            return

        by_market = defaultdict(list)
        for r in rows:
            by_market[r["market"]].append(r)

        failed    = list(client_bq.query(f"SELECT COUNT(*) as cnt FROM `{QUEUE_TABLE}` WHERE DATE(created_at)='{report_date}' AND status='FAILED'").result())[0]["cnt"]
        completed = list(client_bq.query(f"SELECT COUNT(*) as cnt FROM `{QUEUE_TABLE}` WHERE DATE(created_at)='{report_date}' AND status='COMPLETED'").result())[0]["cnt"]

        lines = [f"*AMZ Pipeline — {report_date}*", ""]
        all_ok = True
        for market in sorted(by_market.keys()):
            mrows  = by_market[market]
            mok    = all(r["threshold_ok"] for r in mrows)
            if not mok:
                all_ok = False
            streak = mrows[0]["consecutive_ok_days"] if mrows else 0
            lines.append(f"{"✅" if mok else "⚠️"} *{market}* | streak: {streak} dni")
            for r in mrows:
                dup  = f" (-{r['dedup_removed']} dup)" if r["dedup_removed"] > 0 else ""
                icon = "✅" if r["threshold_ok"] else "❌"
                lines.append(f"  `{r['report_type']}` {icon} {r['row_count']} rows{dup} [{r['ingest_status']}]")
            lines.append("")

        overall = "✅ ALL OK" if (all_ok and failed == 0) else "⚠️ SPRAWDZ BLEDY"
        lines.append(f"{overall} | Jobs: {completed} completed, {failed} failed")
        notify("\n".join(lines))
        print(f"LUMINEO DAILY SUMMARY SENT: {report_date}")
    except Exception as e:
        print(f"LUMINEO WARN: daily summary error: {e}")


@functions_framework.http
def main(request):
    try:
        token = get_token()

        rows_bq = list(client_bq.query(f"""
            SELECT job_id, report_id, profile_id, report_type, start_date
            FROM `{QUEUE_TABLE}`
            WHERE status = 'PENDING'
            ORDER BY created_at ASC
            LIMIT 10
        """).result())

        if not rows_bq:
            return json.dumps({"ok": True, "result": "NO_PENDING"}), 200

        print(f"LUMINEO FETCH: {len(rows_bq)} jobow PENDING")
        completed, still_pending, errors = 0, 0, []

        for job in rows_bq:
            job_id      = str(job["job_id"])
            rep_id      = str(job["report_id"])
            profile_id  = str(job["profile_id"])
            report_type = str(job["report_type"])
            start_date  = str(job["start_date"]) if job["start_date"] else str(date.today())

            headers = {
                "Authorization": f"Bearer {token}",
                "Amazon-Advertising-API-ClientId": os.environ["AMZ_LWA_CLIENT_ID"].strip(),
                "Amazon-Advertising-API-Scope":    profile_id,
                "Accept": "application/json",
            }

            try:
                res = requests.get(f"{AMZ_API_BASE}/reporting/reports/{rep_id}",
                                   headers=headers, timeout=30)
                if res.status_code != 200:
                    msg = f"AMZ {res.status_code} [{rep_id}]: {res.text[:200]}"
                    print(f"LUMINEO WARN: {msg}")
                    errors.append(msg)
                    continue

                info   = res.json()
                status = info.get("status", "UNKNOWN")
                dl_url = info.get("url")

                if status.upper() == "COMPLETED":
                    if not dl_url:
                        update_queue(job_id, "FAILED", failure_reason="COMPLETED but url is null")
                        errors.append(f"No URL for {rep_id}")
                        continue

                    gz_bytes = requests.get(dl_url, timeout=60).content
                    raw_rows = parse_gzip_json(gz_bytes)
                    threshold_min = get_threshold(profile_id, report_type)

                    if not raw_rows:
                        print(f"LUMINEO SKIP: {report_type} | {rep_id} | empty report")
                        update_queue(job_id, "COMPLETED", url=dl_url)
                        completed += 1
                        log_pipeline(start_date, profile_id, report_type,
                                     0, "EMPTY", 0, 0, 0,
                                     threshold_min, threshold_min == 0)
                        continue

                    rows, dedup_before, dedup_after, dedup_removed = dedup_rows(raw_rows, report_type)
                    if dedup_removed > 0:
                        print(f"LUMINEO DEDUP: {report_type} | removed {dedup_removed} duplicates")

                    for r in rows:
                        r["l_report_id"]   = rep_id
                        r["l_profile_id"]  = profile_id
                        r["l_report_type"] = report_type
                        r["l_ingested_at"] = datetime.now(timezone.utc).isoformat()
                        _d = r.get("date", "")
                        r["l_report_date"] = datetime.strptime(_d, "%Y-%m-%d").date().isoformat() if _d else None

                    target_table = f"{PROJECT_ID}.{DATASET_RAW}.amz_ads_{report_type}_raw_eu"
                    load_job = client_bq.load_table_from_json(
                        rows, target_table,
                        job_config=bigquery.LoadJobConfig(
                            write_disposition=bigquery.WriteDisposition.WRITE_APPEND,
                            ignore_unknown_values=True,
                            autodetect=False,
                            schema_update_options=[bigquery.SchemaUpdateOption.ALLOW_FIELD_ADDITION],
                        )
                    )
                    load_job.result()
                    update_queue(job_id, "COMPLETED", url=dl_url)
                    completed += 1
                    print(f"LUMINEO SUCCESS: {report_type} | {len(rows)} rows -> {target_table}")

                    threshold_ok = dedup_after >= threshold_min
                    log_pipeline(start_date, profile_id, report_type,
                                 dedup_after, "OK",
                                 dedup_before, dedup_after, dedup_removed,
                                 threshold_min, threshold_ok)

                elif status.upper() in ("PENDING", "PROCESSING"):
                    still_pending += 1
                    print(f"LUMINEO WAIT: {report_type} | {rep_id} | {status}")
                else:
                    failure_reason = info.get("statusDetails", status)
                    update_queue(job_id, "FAILED", failure_reason=failure_reason)
                    errors.append(f"AMZ FAILED [{rep_id}]: {failure_reason}")

            except Exception as e_inner:
                msg = f"Exception [{rep_id}]: {str(e_inner)}"
                print(f"LUMINEO ERROR: {msg}")
                errors.append(msg)

        today_str = str(date.today())
        if completed > 0:
            update_streak(today_str)
            check_and_send_daily_summary(today_str)

        result = {"ok": True, "completed": completed,
                  "still_pending": still_pending, "errors": errors}
        print(f"LUMINEO FETCH DONE: {result}")

        if errors:
            notify(f"⚠️ *AMZ Fetch*\nCompleted: {completed} | Pending: {still_pending}\n"
                   f"Errors ({len(errors)}):\n" + "\n".join(f"• {e}" for e in errors[:5]))

        return json.dumps(result), 200

    except Exception as e:
        tb = traceback.format_exc()
        print(f"LUMINEO FATAL: {tb}")
        return json.dumps({"ok": False, "error": str(e), "trace": tb}), 500
