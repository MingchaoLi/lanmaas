#!/usr/bin/env python3
"""Verify hourly dashboard and daily reconciliation rebuilds in isolated staging."""

import argparse
from datetime import datetime
from decimal import Decimal, InvalidOperation
import http.client
from io import BytesIO
import os
from pathlib import Path
import re
import sys
import time
import xml.etree.ElementTree as ET
import zipfile

from history_fixture import BEIJING, DAY, HOUR, MODEL, USERNAME
from verify import CheckFailed, Gateway, is_loopback, json_object, parse_origin, report, require


BACKFILL_PATH = "/api/system-task/dashboard-token-backfill"
TASK_TYPE = "dashboard_token_backfill"
RECONCILIATION_BACKFILL_PATH = "/api/system-task/reconciliation-token-backfill"
RECONCILIATION_TASK_TYPE = "reconciliation_token_backfill"
TOTAL_FIELDS = ("records", "quota", "token_total")
WORKSHEET_NS = {"xlsx": "http://schemas.openxmlformats.org/spreadsheetml/2006/main"}
WORKSHEET_FIELDS = ("用户", "时间", "模型", "费用", "请求数", "总 Token")


def read_fixture(path):
    spec = json_object(path.read_bytes(), "expected.json")
    require(
        type(spec.get("user_id")) is int and 0 < spec["user_id"] < 2**31
        and USERNAME.fullmatch(str(spec.get("username"))) is not None
        and MODEL.fullmatch(str(spec.get("model"))) is not None,
        "expected.json must identify a valid qa- user and model",
    )
    ids = spec.get("source_request_ids")
    require(isinstance(ids, list) and len(ids) == 3
            and all(isinstance(value, str) and re.fullmatch(r"qa-history-[a-z0-9-]{1,32}", value) for value in ids)
            and len(set(ids)) == 3, "expected.json must identify three distinct synthetic historical log rows")
    for name in ("complete_hour", "incomplete_hour"):
        case = spec.get(name)
        require(isinstance(case, dict), f"expected.json is missing {name}")
        req = case.get("manual_request")
        require(
            isinstance(req, dict) and req.get("source_complete") is True
            and type(req.get("start_timestamp")) is int and type(req.get("end_timestamp")) is int,
            f"{name} is missing its manual request",
        )
        start, end = req["start_timestamp"], req["end_timestamp"]
        require(0 < start < end <= int(time.time()) - 2 * HOUR and start % HOUR == 0 and end - start == HOUR,
                f"{name} must be one aligned hour ending at least two hours ago")
        for key in ("old_bucket", "rebuilt_bucket") if name == "complete_hour" else ("old_bucket",):
            bucket = case.get(key)
            require(isinstance(bucket, dict) and all(type(bucket.get(k)) is int and bucket[k] >= 0 for k in TOTAL_FIELDS),
                    f"{name} has invalid {key} totals")
    complete, incomplete = spec["complete_hour"], spec["incomplete_hour"]
    require(complete["manual_request"]["end_timestamp"] == incomplete["manual_request"]["start_timestamp"],
            "fixture hours must be consecutive")
    require(complete["old_bucket"] != complete["rebuilt_bucket"], "complete hour must show a change after rebuild")
    require(incomplete.get("skip_reason") == "source_does_not_cover_existing_usage",
            "incomplete hour is missing the expected skip reason")
    days = spec.get("reconciliation_days")
    require(isinstance(days, list) and len(days) == 2, "expected.json must include two reconciliation days")
    for day, name in zip(days, ("complete_hour", "incomplete_hour")):
        hour = spec[name]["manual_request"]["start_timestamp"]
        expected_date = datetime.fromtimestamp(hour, BEIJING).date().isoformat()
        require(isinstance(day, dict) and day == {"day": expected_date, "log_count": 2, "quota": 84,
                                                 "token_total": 260 if name == "complete_hour" else None},
                "invalid reconciliation fixture day or totals")
    require(days[0]["day"] != days[1]["day"], "choose two fixture hours on different billing days")
    return spec


def check_isolated_hours(gateway, spec, start, end, expected):
    day_start = start - 23 * HOUR
    data = gateway.api_data("/api/log/", {"start_timestamp": day_start, "end_timestamp": day_start + 2 * DAY - 1,
                                          "type": 2, "p": 1, "page_size": 10})
    logs = data.get("items")
    require(isinstance(logs, list) and data.get("total") == len(logs) == len(spec["source_request_ids"])
            and all(isinstance(row, dict) and row.get("username") == spec["username"]
                    and row.get("model_name") == spec["model"] for row in logs)
            and {row["request_id"] for row in logs} == set(spec["source_request_ids"]),
            "the selected billing days contain logs outside the synthetic fixture")
    query = {"start_timestamp": start, "end_timestamp": end - 1}
    dashboard = json_object(gateway.get("/api/data/", query), "unfiltered dashboard")
    buckets = dashboard.get("data")
    require(dashboard.get("success") is True and isinstance(buckets, list) and len(buckets) == len(expected),
            "the selected hours contain dashboard buckets outside the synthetic fixture")
    actual = {}
    for row in buckets:
        require(isinstance(row, dict) and row.get("model_name") == spec["model"],
                "the selected hours contain a different model")
        hour = row.get("created_at")
        require(type(hour) is int and hour in expected and hour not in actual, "unexpected unfiltered dashboard hour")
        actual[hour] = {"records": row.get("count"), "quota": row.get("quota"), "token_total": row.get("token_used")}
    require(actual == expected, "the selected hours contain additional dashboard usage")
    report("isolated_hours", "pass", source_rows=len(logs), hours=len(buckets))


def check_dashboard(gateway, spec, query, expected, stage):
    envelope = json_object(gateway.get("/api/data/", query), "dashboard")
    rows = envelope.get("data")
    require(envelope.get("success") is True and isinstance(rows, list), "dashboard did not return a successful list")
    require(len(rows) == len(expected), f"{stage}: dashboard did not return exactly the fixture hours")
    actual = {}
    for row in rows:
        require(isinstance(row, dict) and row.get("user_id") == spec["user_id"]
                and row.get("username") == spec["username"] and row.get("model_name") == spec["model"],
                f"{stage}: dashboard returned a different identity")
        hour = row.get("created_at")
        require(type(hour) is int and hour in expected and hour not in actual,
                f"{stage}: dashboard returned an unexpected or duplicate hour")
        bucket = {"records": row.get("count"), "quota": row.get("quota"), "token_total": row.get("token_used")}
        require(all(type(value) is int for value in bucket.values()) and bucket == expected[hour],
                f"{stage}: dashboard totals differed for hour {hour}, expected {expected[hour]}")
        actual[hour] = bucket
    report(stage, "pass", hours=actual)


def read_workbook(raw):
    try:
        with zipfile.ZipFile(BytesIO(raw)) as workbook:
            sheet = ET.fromstring(workbook.read("xl/worksheets/sheet1.xml"))
            strings = []
            if "xl/sharedStrings.xml" in workbook.namelist():
                shared = ET.fromstring(workbook.read("xl/sharedStrings.xml"))
                strings = ["".join(item.itertext()) for item in shared]
        rows = []
        for row in sheet.findall("xlsx:sheetData/xlsx:row", WORKSHEET_NS):
            cells = {}
            for cell in row.findall("xlsx:c", WORKSHEET_NS):
                column = cell.attrib["r"].rstrip("0123456789")
                value = cell.findtext("xlsx:v", "", WORKSHEET_NS)
                if cell.get("t") == "s":
                    value = strings[int(value)]
                elif cell.get("t") == "inlineStr":
                    value = "".join(text.text or "" for text in cell.findall(".//xlsx:t", WORKSHEET_NS))
                cells[column] = value
            rows.append(tuple(cells.get(column, "") for column in "ABCDEF"))
        require(rows and rows[0] == WORKSHEET_FIELDS, "unexpected reconciliation XLSX columns")
        return rows[1:]
    except (IndexError, KeyError, ValueError, ET.ParseError, zipfile.BadZipFile) as error:
        raise CheckFailed("reconciliation export did not contain a valid XLSX sheet") from error


def reconciliation_totals(days, by_month, rebuilt):
    totals = {}
    for index, day in enumerate(days):
        period = day["day"][:7] if by_month else day["day"]
        total = totals.setdefault(period, {"log_count": 0, "quota": 0, "token_total": 0})
        for key in ("log_count", "quota"):
            total[key] += day[key]
        tokens = day["token_total"] if rebuilt and index == 0 else None
        total["token_total"] = None if total["token_total"] is None or tokens is None else total["token_total"] + tokens
    return totals


def check_reconciliation(gateway, spec, rebuilt, baseline_fees=None):
    days = spec["reconciliation_days"]
    fees = {}
    for granularity in ("day", "month"):
        expected = reconciliation_totals(days, granularity == "month", rebuilt)
        query = {"start_date": days[0]["day"], "end_date": days[1]["day"], "granularity": granularity,
                 "user_id": spec["user_id"], "model_name": spec["model"]}
        data = gateway.api_data("/api/reconciliation/bills", dict(query, p=1, page_size=20))
        rows = data.get("items")
        require(isinstance(rows, list) and len(rows) == len(expected) == data.get("total"),
                f"reconciliation {granularity} returned incorrect group count")
        require(data.get("total_quota") == sum(value["quota"] for value in expected.values()),
                "reconciliation API total quota changed")
        actual = {}
        for row in rows:
            require(row.get("user_id") == spec["user_id"] and row.get("username") == spec["username"]
                    and row.get("model_name") == spec["model"], "reconciliation returned a different fixture")
            period = row.get("period")
            require(period in expected and period not in actual, "invalid or duplicate reconciliation group")
            actual[period] = {key: row.get(key) for key in ("log_count", "quota", "token_total")}
        require(actual == expected, f"reconciliation {granularity} counts, quota or Token did not match")

        rows = read_workbook(gateway.get("/api/reconciliation/export", query))
        require(len(rows) == len(expected), "reconciliation XLSX returned incorrect group count")
        seen = set()
        for username, period, model, fee, count, tokens in rows:
            require(username == spec["username"] and model == spec["model"] and period in expected and period not in seen,
                    "unexpected or duplicate reconciliation XLSX row")
            wanted = expected[period]
            require(count == str(wanted["log_count"]) and tokens == ("" if wanted["token_total"] is None else str(wanted["token_total"])),
                    "reconciliation XLSX counts or Token did not match (unknown Token must be empty)")
            fees[(granularity, period)] = Decimal(fee)
            require(fees[(granularity, period)].is_finite() and fees[(granularity, period)] > 0,
                    "reconciliation XLSX fee is invalid")
            seen.add(period)
        report(f"reconciliation_{'rebuilt' if rebuilt else 'legacy'}_{granularity}", "pass", totals=expected)
    if baseline_fees is not None:
        require(fees == baseline_fees, "reconciliation XLSX fees changed during Token rebuild")
    return fees


def run_task(gateway, name, request, wait_seconds, worker_name, *, path=BACKFILL_PATH, task_type=TASK_TYPE):
    created = json_object(gateway.request("POST", path, payload=request), "system task creation")
    task = created.get("data")
    require(created.get("success") is True and isinstance(task, dict),
            f"{name}: system task was rejected, check the staging root token and rebuild settings")
    task_id = task.get("task_id")
    require(isinstance(task_id, str) and re.fullmatch(r"systask_[A-Za-z0-9_-]{1,56}", task_id),
            f"{name}: system task ID was invalid")
    report(f"{name}_queued", "pass", task_id=task_id)
    deadline = time.monotonic() + wait_seconds
    while True:
        task = gateway.api_data(f"/api/system-task/{task_id}", {})
        require(task.get("task_id") == task_id and task.get("type") == task_type,
                f"{name}: returned a different system task")
        status = task.get("status")
        if status in ("succeeded", "failed"):
            if worker_name:
                require(str(task.get("locked_by", "")).startswith(worker_name + "-"),
                        f"{name}: task executed on a node other than the dedicated worker")
            return task
        require(status in ("pending", "running"), f"{name}: unexpected system task status")
        remaining = deadline - time.monotonic()
        require(remaining > 0, f"{name}: timed out waiting for {task_id}; inspect this task before retrying")
        time.sleep(min(0.5, remaining))


def check_task(gateway, name, fixture, wait_seconds, worker_name, rebuilt):
    req = fixture["manual_request"]
    task = run_task(gateway, name, req, wait_seconds, worker_name)
    result = task.get("result")
    status = "succeeded" if rebuilt else "failed"
    skipped = [] if rebuilt else [{"timestamp": req["start_timestamp"], "reason": fixture["skip_reason"]}]
    require(
        task.get("status") == status and isinstance(result, dict)
        and result.get("completed") is rebuilt and result.get("rebuilt_hours") == int(rebuilt)
        and result.get("unverified_logs") == 0 and result.get("next_start_timestamp") == req["end_timestamp"]
        and not result.get("pause_reason") and result.get("skipped_hours", []) == skipped,
        f"{name}: task did not finish with its expected result; inspect {task['task_id']}",
    )
    report(name, "pass", task_id=task["task_id"], task_status=status, rebuilt_hours=int(rebuilt),
           skipped_hours=skipped, worker=task.get("locked_by"))


def check_reconciliation_task(gateway, days, wait_seconds, worker_name):
    request = {"start_date": days[0]["day"], "end_date": days[1]["day"], "source_complete": True}
    task = run_task(gateway, "reconciliation", request, wait_seconds, worker_name,
                    path=RECONCILIATION_BACKFILL_PATH, task_type=RECONCILIATION_TASK_TYPE)
    result = task.get("result")
    require(task.get("status") == "failed" and isinstance(result, dict) and result.get("completed") is False
            and result.get("rebuilt_days") == 1 and not result.get("pause_reason"),
            "reconciliation did not rebuild the complete day and report the missing history")
    skipped = result.get("skipped_days")
    require(isinstance(skipped, list) and len(skipped) == 1 and skipped[0].get("date") == days[1]["day"],
            "reconciliation must skip only the day with missing raw logs")
    report("reconciliation_task", "pass", task_id=task["task_id"], rebuilt_days=1,
           skipped_days=skipped, worker=task.get("locked_by"))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--expected", type=Path, required=True, help="expected.json generated by history_fixture.py")
    parser.add_argument("--base-url", default="http://127.0.0.1:3000", help="staging gateway origin (default: %(default)s)")
    parser.add_argument("--allow-remote-staging", action="store_true", help="explicitly allow the supplied non-loopback HTTPS staging origin")
    parser.add_argument("--timeout", type=float, default=15, help="HTTP timeout in seconds (default: %(default)s)")
    parser.add_argument("--task-wait", type=float, default=180, help="terminal status deadline per task in seconds (default: %(default)s)")
    parser.add_argument("--worker-name", help="assert all rebuilds are executed by this dedicated worker NODE_NAME")
    parser.add_argument("--expect-load-pause", action="store_true",
                        help="verify both task types pause under sustained test traffic without publishing history")
    parser.epilog = (
        "Set LANMAAS_ADMIN_ACCESS_TOKEN to a staging root access token. "
        "Rebuilds apply to all users in each specified hour. Use dedicated fixture databases and fresh hours."
    )
    args = parser.parse_args()
    stage = "preflight"
    try:
        origin = parse_origin(args.base_url)
        require(is_loopback(origin.hostname) or args.allow_remote_staging and origin.scheme == "https",
                "use a loopback port-forward or explicitly allow an HTTPS staging endpoint")
        require(0 < args.timeout <= 120 and 0 < args.task_wait <= 900, "timeouts must be finite and within 120/900 seconds")
        token = os.environ.get("LANMAAS_ADMIN_ACCESS_TOKEN", "").strip()
        require(token and token.isascii() and not any(char.isspace() for char in token),
                "set LANMAAS_ADMIN_ACCESS_TOKEN to the staging root access token")
        spec = read_fixture(args.expected)
        complete, incomplete = spec["complete_hour"], spec["incomplete_hour"]
        start = complete["manual_request"]["start_timestamp"]
        second = incomplete["manual_request"]["start_timestamp"]
        end = incomplete["manual_request"]["end_timestamp"]
        query = {"username": spec["username"], "start_timestamp": start, "end_timestamp": end - 1}
        expected = {start: complete["old_bucket"], second: incomplete["old_bucket"]}
        gateway = Gateway(origin, args.timeout, None, token)
        stage = "baseline"
        check_dashboard(gateway, spec, query, expected, stage)
        stage = "isolated_hours"
        check_isolated_hours(gateway, spec, start, end, expected)
        stage = "reconciliation_baseline"
        baseline_fees = check_reconciliation(gateway, spec, rebuilt=False)
        if args.expect_load_pause:
            for stage, request, path, task_type, boundary, start_at, rebuilt_units in (
                ("dashboard_load_pause", complete["manual_request"], BACKFILL_PATH, TASK_TYPE,
                 "next_start_timestamp", start, "rebuilt_hours"),
                ("reconciliation_load_pause",
                 {"start_date": spec["reconciliation_days"][0]["day"], "end_date": spec["reconciliation_days"][0]["day"],
                  "source_complete": True}, RECONCILIATION_BACKFILL_PATH, RECONCILIATION_TASK_TYPE,
                 "next_start_date", spec["reconciliation_days"][0]["day"], "rebuilt_days"),
            ):
                task = run_task(gateway, stage, request, args.task_wait, args.worker_name, path=path, task_type=task_type)
                result = task.get("result")
                require(task.get("status") == "failed" and isinstance(result, dict) and result.get("completed") is False
                        and result.get(rebuilt_units) == 0 and result.get(boundary) == start_at
                        and result.get("pause_reason") == "log_rate_high",
                        f"{stage}: expected to pause without publishing progress; inspect {task['task_id']}")
                report(stage, "pass", task_id=task["task_id"], worker=task.get("locked_by"),
                       pause_reason=result["pause_reason"], next_start=start_at)
            check_dashboard(gateway, spec, query, expected, "after_load_pause")
            require(check_reconciliation(gateway, spec, rebuilt=False) == baseline_fees,
                    "reconciliation XLSX fees changed while tasks were paused")
            report("summary", "pass")
            return 0
        stage = "complete_hour"
        check_task(gateway, stage, complete, args.task_wait, args.worker_name, rebuilt=True)
        expected[start] = complete["rebuilt_bucket"]
        stage = "after_complete"
        check_dashboard(gateway, spec, query, expected, stage)
        stage = "incomplete_hour"
        check_task(gateway, stage, incomplete, args.task_wait, args.worker_name, rebuilt=False)
        stage = "after_incomplete"
        check_dashboard(gateway, spec, query, expected, stage)
        stage = "reconciliation_task"
        check_reconciliation_task(gateway, spec["reconciliation_days"], args.task_wait, args.worker_name)
        stage = "reconciliation_report"
        check_reconciliation(gateway, spec, rebuilt=True, baseline_fees=baseline_fees)
    except CheckFailed as error:
        report(stage, "fail", reason=str(error))
        return 1
    except (ValueError, OSError, http.client.HTTPException, AttributeError, InvalidOperation, KeyError, TypeError) as error:
        report(stage, "fail", reason=type(error).__name__)
        return 1
    report("summary", "pass")
    return 0


if __name__ == "__main__":
    sys.exit(main())
