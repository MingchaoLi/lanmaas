#!/usr/bin/env python3
"""Test streaming, client cancellation, and request validation through Lanmaas."""

import argparse
from contextlib import closing
import getpass
import http.client
import json
import os
import re
import time

from verify import CheckFailed, Gateway, ID_HEADER, MAX_RESPONSE_BYTES, is_loopback, json_object, parse_origin, report, require


TEST_ORIGIN = "https://lanmaas-test.t.lanxin.cn"
CASES = ("normal", "cancel", "bad-request")


def consume_stream(response, api, cancel):
    content_type = response.getheader("Content-Type", "").split(";", 1)[0].strip().lower()
    require(content_type == "text/event-stream", "gateway response is not SSE")
    saw_delta = False
    body_bytes = 0
    while True:
        line = response.readline(MAX_RESPONSE_BYTES + 1)
        require(line, "stream ended before a terminal event")
        body_bytes += len(line)
        require(body_bytes <= MAX_RESPONSE_BYTES, "stream exceeded the response size limit")
        if not line.startswith(b"data:"):
            continue
        data = line[5:].strip()
        if data == b"[DONE]":
            break
        frame = json_object(data, "SSE event")
        require(frame.get("type") != "error" and not frame.get("error"), "gateway sent an SSE error event")
        if api == "messages":
            if frame.get("type") == "message_stop":
                break
            delta = frame.get("delta") or {}
            generated = delta.get("text") or delta.get("thinking")
        else:
            deltas = [choice.get("delta") or {} for choice in frame.get("choices") or []]
            generated = any(delta.get("content") or delta.get("reasoning_content") for delta in deltas)
        if generated:
            saw_delta = True
            if cancel:
                return "closed_after_first_delta"
    require(saw_delta, "stream did not include a generated text or reasoning delta")
    require(not cancel, "stream completed before the client could cancel")
    return "stream_completed"


def run_case(gateway, api, model, case):
    path = "/v1/messages" if api == "messages" else "/v1/chat/completions"
    expected_status = 400 if case == "bad-request" else 200
    prompt = "Reply with one short sentence: Lanmaas streaming check."
    max_tokens = 128
    if case == "cancel":
        prompt = "Start immediately with a numbered list of 200 distinct short English sentences, one per line."
        max_tokens = 768
    body = {
        "model": model,
        "messages": [] if case == "bad-request" else [{"role": "user", "content": prompt}],
        "stream": case != "bad-request",
        "max_tokens": max_tokens,
    }
    headers = {
        "Authorization": f"Bearer {gateway.relay_token}",
        "Content-Type": "application/json",
        "Accept": "text/event-stream, application/json",
        "Connection": "close",
    }
    if api == "messages":
        headers["anthropic-version"] = "2023-06-01"
    result = {"expected_http": expected_status}
    started = time.monotonic()
    try:
        with closing(gateway.connect()) as connection:
            connection.request("POST", path, json.dumps(body), headers=headers)
            with connection.getresponse() as response:
                result["http"] = response.status
                request_id = response.getheader(ID_HEADER, "")
                if re.fullmatch(r"[A-Za-z0-9._:-]{1,64}", request_id):
                    result["request_id"] = request_id
                require(response.status == expected_status, f"expected HTTP {expected_status}, got {response.status}")
                require("request_id" in result, "gateway did not return a Lanmaas request ID")
                if case == "bad-request":
                    result["client_action"] = "sent_empty_messages"
                else:
                    result["client_action"] = consume_stream(response, api, case == "cancel")
        status = "pass"
    except CheckFailed as error:
        status, result["reason"] = "fail", str(error)
    except (OSError, http.client.HTTPException, ValueError, AttributeError, TypeError) as error:
        status, result["reason"] = "fail", type(error).__name__
    report(case, status, elapsed_seconds=round(time.monotonic() - started, 3), **result)
    return status == "pass"


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default=TEST_ORIGIN, help="test Lanmaas origin; default: %(default)s")
    parser.add_argument("--model", required=True, help="a working model alias allowed by the test Lanmaas key")
    parser.add_argument("--api", choices=("chat", "messages"), default="chat")
    parser.add_argument("--case", choices=CASES, action="append", help="repeat to select cases; default: all three")
    args = parser.parse_args()
    try:
        origin = parse_origin(args.base_url)
        require(origin.scheme == "https" or is_loopback(origin.hostname), "remote test gateways require HTTPS")
        model = args.model.strip()
        require(model and len(model) <= 128, "supply a test Lanmaas model alias")
        key = os.environ.get("LANMAAS_TEST_KEY", "").strip()
        if not key:
            key = getpass.getpass("测试环境 Lanmaas API Key: ").strip()
        require(re.fullmatch(r"(?:sk-)?[A-Za-z0-9]{1,250}", key), "use an ordinary Lanmaas model API key")
    except (CheckFailed, OSError, ValueError) as error:
        report("preflight", "fail", reason=str(error) if isinstance(error, CheckFailed) else type(error).__name__)
        return 1
    gateway = Gateway(origin, timeout=60, relay_token=key, admin_token=None)
    selected = tuple(dict.fromkeys(args.case or CASES))
    failed = sum(not run_case(gateway, args.api, model, case) for case in selected)
    report("summary", "fail" if failed else "pass", model=model, api=args.api, checks=len(selected), failed=failed)
    return int(failed != 0)


if __name__ == "__main__":
    raise SystemExit(main())
