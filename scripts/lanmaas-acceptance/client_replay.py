#!/usr/bin/env python3
"""Send synthetic model requests to a test Lanmaas gateway with a scoped relay key."""

import argparse
import http.client
from pathlib import Path
import re
import secrets
import time

from verify import CASES, CheckFailed, Gateway, is_loopback, json_object, parse_origin, report, require


MODEL = "deepseek-v4-validation-incident"
DEFAULT_CASES = ("claude-stream", "bailian-429", "bailian-504", "claude-bad-sse", "claude-non-sse", "client-cancel")
CASE_BY_NAME = {case.name: case for case in CASES}


def load_profile(path):
    with path.open("rb") as source:
        raw = source.read(8193)
    require(len(raw) <= 8192, "test profile is too large")
    profile = json_object(raw, "test profile")
    require(profile.get("model") == MODEL, f"test profile must use {MODEL}")
    base_url = profile.get("base_url")
    require(isinstance(base_url, str), "test profile has no gateway origin")
    try:
        origin = parse_origin(base_url)
    except ValueError as error:
        raise CheckFailed("test profile contains an invalid gateway origin") from error
    require(origin.scheme == "https" or is_loopback(origin.hostname), "use HTTPS for a test gateway on another host")
    relay_key = profile.get("relay_key")
    require(isinstance(relay_key, str) and re.fullmatch(r"(?:sk-)?[A-Za-z0-9]{1,250}", relay_key),
            "test profile has no valid relay key")
    expires_at = profile.get("expires_at")
    require(type(expires_at) is int and expires_at > time.time(), "test profile has expired")
    return origin, relay_key, expires_at


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--profile", type=Path, required=True, help="test profile supplied by the server operator")
    parser.add_argument("--case", choices=tuple(CASE_BY_NAME), action="append", help="run the selected case; repeat to select more")
    args = parser.parse_args()
    try:
        origin, relay_key, expires_at = load_profile(args.profile)
    except CheckFailed as error:
        report("preflight", "fail", reason=str(error))
        return 1
    except OSError as error:
        report("preflight", "fail", reason=type(error).__name__)
        return 1

    gateway = Gateway(origin, timeout=90, relay_token=relay_key, admin_token=None)
    run_id = secrets.token_hex(8)
    selected = tuple(dict.fromkeys(args.case or DEFAULT_CASES))
    failures = 0
    report("preflight", "pass", model=MODEL, run_id=run_id, expires_at=expires_at)
    for name in selected:
        case = CASE_BY_NAME[name]
        marker = f"lanmaas-validation:{name}:{run_id}"
        started = time.monotonic()
        try:
            require(expires_at > time.time(), "test profile has expired")
            request_id = gateway.invoke(case, MODEL, marker)
        except CheckFailed as error:
            reason = str(error)
        except (OSError, http.client.HTTPException) as error:
            reason = type(error).__name__
        except (AttributeError, KeyError, TypeError, ValueError):
            reason = "unexpected gateway response structure"
        else:
            evidence = {"client_action": "closed_after_first_text"} if case.cancel else {}
            report(name, "pass", http=case.status, request_id=request_id,
                   expected_upstream_request_id=f"mock-upstream-{name}-{run_id}",
                   elapsed_seconds=round(time.monotonic() - started, 3), **evidence)
            continue
        failures += 1
        report(name, "fail", reason=reason)
    report("summary", "fail" if failures else "pass", run_id=run_id, checks=len(selected), failed=failures)
    return int(failures > 0)


if __name__ == "__main__":
    raise SystemExit(main())
