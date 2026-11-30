#!/usr/bin/env python3
"""Send fixed-rate normal requests to an isolated gateway and mock model."""

import argparse
from collections import Counter
from concurrent.futures import ThreadPoolExecutor
import http.client
import math
import os
import re
import secrets
import time

from verify import CASES, CheckFailed, Gateway, check_dedicated_channel, is_loopback, parse_origin, report, require


def invoke(gateway, model, run_id, index, scheduled):
    case = CASES[index % 4]
    request_id = gateway.invoke(case, model, f"lanmaas-validation:{case.name}:{run_id}-{index}")
    return request_id, round((time.monotonic() - scheduled) * 1000, 3)


def collect_completed(jobs, results, errors):
    for job in jobs:
        try:
            request_id, latency = job.result()
        except (CheckFailed, OSError, http.client.HTTPException) as error:
            errors[str(error) if isinstance(error, CheckFailed) else type(error).__name__] += 1
            continue
        if request_id in results:
            errors["duplicate request ID"] += 1
        results[request_id] = latency


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", required=True, help="loopback staging port-forward")
    parser.add_argument("--mock-base-url", required=True, help="test upstream origin configured on the channel")
    parser.add_argument("--model", default="deepseek-v4-validation")
    parser.add_argument("--label", required=True, help="measurement phase label")
    parser.add_argument("--rps", type=int, required=True, help="scheduled requests per second")
    parser.add_argument("--seconds", type=int, required=True)
    parser.add_argument("--concurrency", type=int, default=32, help="cap on outstanding requests")
    args = parser.parse_args()
    try:
        origin = parse_origin(args.base_url)
        mock = parse_origin(args.mock_base_url)
        require(is_loopback(origin.hostname), "use a dedicated loopback staging port-forward")
        require(origin.geturl().rstrip("/") != mock.geturl().rstrip("/"), "mock and gateway origins must differ")
        require(re.fullmatch(r"deepseek-v4-validation(?:-[a-z0-9-]{1,48})?", args.model),
                "use a dedicated deepseek-v4-validation model")
        require(1 <= args.rps <= 2000 and 1 <= args.seconds <= 900 and 1 <= args.concurrency <= 256,
                "supported limits are 2000 requests/s, 900 seconds and 256 outstanding requests")
        relay_token = os.environ["LANMAAS_RELAY_TOKEN"].strip()
        admin_token = os.environ["LANMAAS_ADMIN_ACCESS_TOKEN"].strip()
        require(relay_token and admin_token and relay_token != admin_token
                and not any(char.isspace() for char in relay_token + admin_token),
                "set distinct staging relay and administrator tokens")
        gateway = Gateway(origin, 10, relay_token, admin_token)
        check_dedicated_channel(gateway, args.model, mock.geturl().rstrip("/"))
    except (CheckFailed, AttributeError, KeyError, ValueError, OSError, TypeError, http.client.HTTPException) as error:
        report("load_preflight", "fail", reason=str(error) if isinstance(error, CheckFailed) else type(error).__name__)
        return 1

    run_id = secrets.token_hex(6)
    planned = args.rps * args.seconds
    errors = Counter()
    dropped = 0
    results = {}
    started = time.monotonic()
    report("load_started", "pass", label=args.label, scheduled=planned, rps=args.rps, utc_epoch=time.time())
    with ThreadPoolExecutor(max_workers=args.concurrency) as pool:
        active = set()
        for index in range(planned):
            scheduled = started + index / args.rps
            delay = scheduled - time.monotonic()
            if delay > 0:
                time.sleep(delay)
            done = {job for job in active if job.done()}
            collect_completed(done, results, errors)
            active.difference_update(done)
            if len(active) >= args.concurrency:
                dropped += 1
                continue
            active.add(pool.submit(invoke, gateway, args.model, run_id, index, scheduled))
        collect_completed(active, results, errors)

    elapsed = max(args.seconds, time.monotonic() - started)
    latency = sorted(results.values())
    passed = len(results) == planned and not errors and dropped == 0
    quantiles = {f"p{quantile}_ms": latency[math.ceil(len(latency) * quantile / 100) - 1] if latency else None
                 for quantile in (50, 95, 99)}
    report("load_finished", "pass" if passed else "fail", label=args.label, scheduled=planned,
           completed=len(results), errors=sum(errors.values()), errors_by_reason=dict(errors),
           dropped=dropped, elapsed_seconds=round(elapsed, 3),
           completed_rps=round(len(results) / elapsed, 2), **quantiles)
    for request_id in results:
        report("load_request", "pass", request_id=request_id)
    return int(not passed)


if __name__ == "__main__":
    raise SystemExit(main())
