#!/usr/bin/env python3
"""Generate MySQL fixtures for hourly and daily rebuilds in isolated staging databases."""

import argparse
from datetime import datetime, timedelta, timezone
import json
from pathlib import Path
import re
import time


HOUR = 3600
DAY = 24 * HOUR
BEIJING = timezone(timedelta(hours=8))
TAG = re.compile(r"[a-z0-9][a-z0-9-]{0,23}\Z")
USERNAME = re.compile(r"qa-[a-z0-9][a-z0-9-]{0,15}\Z")
MODEL = re.compile(r"[a-zA-Z0-9][a-zA-Z0-9_.-]{0,63}\Z")


def main_sql(args):
    return f"""-- Run on the isolated staging main database after migration.
START TRANSACTION;
INSERT INTO quota_data
    (user_id, username, model_name, created_at, use_group, token_id, channel_id,
     node_name, token_used, count, quota)
SELECT u.id, u.username, '{args.model}', seed.hour, 'default', 0, 0,
       'qa-history', seed.tokens, seed.requests, seed.quota
FROM users u
CROSS JOIN (
    SELECT {args.start} AS hour, 40 AS tokens, 1 AS requests, 42 AS quota
    UNION ALL SELECT {args.start + HOUR}, 260, 2, 84
) seed
WHERE u.id = {args.user_id} AND u.username = '{args.username}'
  AND NOT EXISTS (
      SELECT 1 FROM quota_data q
      WHERE q.created_at = seed.hour
  );
SELECT ROW_COUNT() AS imported_main_buckets;
COMMIT;
"""


def log_sql(args):
    return f"""-- Run on the isolated staging log database only after verifying the main fixture account.
START TRANSACTION;
INSERT INTO logs
    (type, user_id, username, model_name, created_at, quota, prompt_tokens,
     completion_tokens, request_id, upstream_request_id, `group`, other)
SELECT 2, {args.user_id}, '{args.username}', '{args.model}', seed.created_at, 42,
       seed.prompt_tokens, 30, seed.request_id, '', 'default', seed.other
FROM (
    SELECT {args.start} AS hour, {args.start + 1} AS created_at, 100 AS prompt_tokens,
        'qa-history-{args.run_id}-openai' AS request_id,
        '{{"usage_semantic":"openai","input_tokens_total":100,"cache_tokens":90}}' AS other
    UNION ALL SELECT {args.start}, {args.start + 2}, 10, 'qa-history-{args.run_id}-claude',
        '{{"usage_semantic":"anthropic","cache_tokens":90}}'
    UNION ALL SELECT {args.start + HOUR}, {args.start + HOUR + 1}, 10,
        'qa-history-{args.run_id}-partial', '{{"usage_semantic":"anthropic","cache_tokens":90}}'
) seed
WHERE NOT EXISTS (
    SELECT 1 FROM logs old
    WHERE old.type = 2 AND old.created_at >= {args.first_day} AND old.created_at < {args.first_day + 2 * DAY}
) AND NOT EXISTS (
    SELECT 1 FROM reconciliation_daily_summaries
    WHERE day_start IN ({args.first_day}, {args.first_day + DAY})
);
SELECT ROW_COUNT() AS imported_log_rows;

-- Legacy archive rows deliberately omit Token. The second day has lost one raw row.
INSERT INTO reconciliation_daily_summaries
    (day_start, user_id, username, model_name, log_count, quota)
SELECT seed.day_start, {args.user_id}, '{args.username}', '{args.model}', 2, 84
FROM (SELECT {args.first_day} AS day_start UNION ALL SELECT {args.first_day + DAY}) seed
WHERE NOT EXISTS (
    SELECT 1 FROM reconciliation_daily_summaries old
    WHERE old.day_start IN ({args.first_day}, {args.first_day + DAY})
) AND 3 = (
    SELECT COUNT(*) FROM logs
    WHERE type = 2 AND user_id = {args.user_id} AND request_id IN (
        'qa-history-{args.run_id}-openai', 'qa-history-{args.run_id}-claude', 'qa-history-{args.run_id}-partial'
    )
);
SELECT ROW_COUNT() AS imported_archived_days;

INSERT INTO reconciliation_archive_states (id, summary_start, archived_through, updated_at, revision)
SELECT 1, {args.first_day}, {args.first_day + DAY}, UNIX_TIMESTAMP(), 1
WHERE NOT EXISTS (SELECT 1 FROM reconciliation_archive_states WHERE id = 1)
  AND 2 = (SELECT COUNT(*) FROM reconciliation_daily_summaries
           WHERE day_start IN ({args.first_day}, {args.first_day + DAY})
             AND user_id = {args.user_id} AND model_name = '{args.model}');
SELECT ROW_COUNT() AS initialized_archive;
COMMIT;
"""


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--user-id", type=int, required=True, help="ID of an existing isolated test account")
    parser.add_argument("--username", required=True, help="matching account name with a qa- prefix")
    parser.add_argument("--run-id", required=True, help="unique test label, up to 24 lowercase letters, digits or hyphens")
    parser.add_argument("--model", default="deepseek-v4-validation")
    default_start = datetime.now(BEIJING).replace(hour=23, minute=0, second=0, microsecond=0) - timedelta(days=14)
    parser.add_argument("--start", type=int, default=int(default_start.timestamp()),
                        help="Unix timestamp of the first fixture hour at 23:00 Beijing time, defaults to fourteen days ago")
    parser.add_argument("--out", type=Path, required=True, help="a new output directory")
    args = parser.parse_args()
    if not 0 < args.user_id < 2**31 or not USERNAME.fullmatch(args.username):
        parser.error("use an existing qa- test account and its positive numeric ID")
    if not TAG.fullmatch(args.run_id) or not MODEL.fullmatch(args.model):
        parser.error("invalid run ID or model name")
    if args.start <= DAY or args.start % HOUR or args.start + 25 * HOUR > time.time() - 2 * HOUR:
        parser.error("choose two closed billing days ending at least two hours ago")
    if datetime.fromtimestamp(args.start, BEIJING).hour != 23:
        parser.error("--start must be 23:00 Beijing time so the two hours span consecutive days")
    args.first_day = args.start - 23 * HOUR

    end = args.start + 2 * HOUR
    scope = f"user_id = {args.user_id} AND username = '{args.username}' AND created_at >= {args.start} AND created_at < {end}"
    expectations = {
        "user_id": args.user_id, "username": args.username, "model": args.model,
        "source_request_ids": [f"qa-history-{args.run_id}-{case}" for case in ("openai", "claude", "partial")],
        "reconciliation_days": [
            {"day": datetime.fromtimestamp(args.first_day, BEIJING).date().isoformat(),
             "log_count": 2, "quota": 84, "token_total": 260},
            {"day": datetime.fromtimestamp(args.first_day + DAY, BEIJING).date().isoformat(),
             "log_count": 2, "quota": 84, "token_total": None},
        ],
        "complete_hour": {
            "manual_request": {"start_timestamp": args.start, "end_timestamp": args.start + HOUR, "source_complete": True},
            "old_bucket": {"records": 1, "quota": 42, "token_total": 40},
            "rebuilt_bucket": {"records": 2, "quota": 84, "token_total": 260},
        },
        "incomplete_hour": {
            "manual_request": {"start_timestamp": args.start + HOUR, "end_timestamp": end, "source_complete": True},
            "old_bucket": {"records": 2, "quota": 84, "token_total": 260},
            "skip_reason": "source_does_not_cover_existing_usage",
        },
    }
    try:
        args.out.mkdir(parents=True)
    except FileExistsError:
        parser.error("output directory already exists")
    (args.out / "seed-main.sql").write_text(main_sql(args), encoding="utf-8")
    (args.out / "seed-logs.sql").write_text(log_sql(args), encoding="utf-8")
    (args.out / "check-main.sql").write_text(
        f"SELECT id, created_at, count, quota, token_used FROM quota_data WHERE {scope} ORDER BY created_at;\n"
        f"SELECT created_at, count, quota, token_used FROM dashboard_rebuilt_quota_data WHERE {scope} ORDER BY created_at;\n",
        encoding="utf-8",
    )
    (args.out / "check-logs.sql").write_text(
        f"SELECT request_id, created_at, quota, prompt_tokens, completion_tokens FROM logs WHERE type = 2 AND {scope} ORDER BY created_at;\n",
        encoding="utf-8",
    )
    (args.out / "check-archive.sql").write_text(
        f"SELECT day_start, user_id, username, model_name, log_count, quota FROM reconciliation_daily_summaries "
        f"WHERE user_id = {args.user_id} AND day_start IN ({args.first_day}, {args.first_day + DAY}) ORDER BY day_start;\n",
        encoding="utf-8",
    )
    (args.out / "check-ledger.sql").write_text(
        f"SELECT id, quota, used_quota, request_count FROM users WHERE id = {args.user_id};\n"
        f"SELECT id, user_id, remain_quota, used_quota FROM tokens WHERE user_id = {args.user_id} ORDER BY id;\n",
        encoding="utf-8",
    )
    (args.out / "expected.json").write_text(json.dumps(expectations, indent=2) + "\n", encoding="utf-8")
    print(args.out.resolve())


if __name__ == "__main__":
    main()
