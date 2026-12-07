#!/usr/bin/env python3
"""Exercise a dedicated Lanmaas test route and write a JSON Lines report."""

import argparse
from contextlib import closing
from dataclasses import dataclass
import http.client
import ipaddress
import json
import os
import re
import secrets
import sys
import time
from urllib.parse import urlencode, urlsplit


CONSUME_LOG = 2
ERROR_LOG = 5
MAX_RESPONSE_BYTES = 1_048_576
ID_HEADER = "X-Oneapi-Request-Id"
SUCCESS_TEXT = "lanmaas-validation-ok"


class CheckFailed(Exception):
    """A check failed without exposing the server's response or credentials."""


@dataclass(frozen=True)
class Case:
    name: str
    path: str
    stream: bool = False
    status: int = 200
    usage_issue: str = ""
    cancel: bool = False


CHAT = "/v1/chat/completions"
CLAUDE = "/v1/messages"
CASES = (
    Case("chat-ok", CHAT),
    Case("chat-stream", CHAT, stream=True),
    Case("claude-ok", CLAUDE),
    Case("claude-stream", CLAUDE, stream=True),
    Case("bailian-429", CHAT, status=429),
    Case("bailian-504", CLAUDE, status=504),
    Case("claude-bad-sse", CLAUDE, stream=True, status=500),
    Case("claude-non-sse", CLAUDE, stream=True, status=502),
    Case("invalid-usage", CHAT, status=500, usage_issue="invalid_usage_fields"),
    Case("oversized-code", CHAT, status=429),
    Case("client-cancel", CHAT, stream=True, cancel=True),
)


def require(condition, message):
    if not condition:
        raise CheckFailed(message)


def report(case, status, **fields):
    print(json.dumps({"case": case, "status": status, **fields}, ensure_ascii=False), flush=True)


def parse_origin(raw):
    url = urlsplit(raw)
    require(
        url.scheme in ("http", "https")
        and url.hostname
        and url.username is None
        and url.password is None
        and url.path in ("", "/")
        and not url.query
        and not url.fragment,
        "URL must be an HTTP or HTTPS origin without a path, query, or credentials",
    )
    require(url.port != 0, "URL port must be positive")
    return url


def is_loopback(host):
    if host.lower() == "localhost":
        return True
    try:
        return ipaddress.ip_address(host).is_loopback
    except ValueError:
        return False


def json_object(raw, name):
    try:
        value = json.loads(raw)
    except (TypeError, ValueError, RecursionError) as error:
        raise CheckFailed(f"{name} did not contain valid JSON") from error
    require(isinstance(value, dict), f"{name} must be a JSON object")
    return value


def read_body(response):
    payload = response.read(MAX_RESPONSE_BYTES + 1)
    require(len(payload) <= MAX_RESPONSE_BYTES, "response exceeded the validation size limit")
    return payload


class Gateway:
    def __init__(self, origin, timeout, relay_token, admin_token):
        self.origin = origin
        self.timeout = timeout
        self.relay_token = relay_token
        self.admin_token = admin_token

    def connect(self):
        factory = http.client.HTTPSConnection if self.origin.scheme == "https" else http.client.HTTPConnection
        return factory(self.origin.hostname, self.origin.port, timeout=self.timeout)

    def get(self, path, query, bearer=None):
        return self.request("GET", path, query=query, bearer=bearer)

    def request(self, method, path, *, query=None, payload=None, bearer=None):
        target = f"{path}?{urlencode(query)}" if query else path
        headers = {
            "Authorization": f"Bearer {bearer or self.admin_token}",
            "Accept": "application/json, application/x-ndjson",
        }
        body = None
        if payload is not None:
            headers["Content-Type"] = "application/json"
            body = json.dumps(payload)
        with closing(self.connect()) as connection:
            connection.request(method, target, body=body, headers=headers)
            with connection.getresponse() as response:
                require(response.status == 200, f"{method} {path} returned HTTP {response.status}")
                return read_body(response)

    def api_data(self, path, query, bearer=None):
        response = json_object(self.get(path, query, bearer), path)
        require(response.get("success") is True, f"{path} rejected the request")
        require(isinstance(response.get("data"), dict), f"{path} did not return data")
        return response["data"]

    def export(self, query, path="/api/log/export"):
        body = self.get(path, query)
        rows = [json_object(line, "export row") for line in body.splitlines() if line.strip()]
        require(bool(rows), "export did not return an ending record")
        end = rows.pop()
        require(end.get("success") is True, "export did not end successfully")
        require(end.get("data") == {"count": len(rows)}, "export count did not match its rows")
        return rows

    def invoke(self, case, model, marker):
        request = {
            "model": model,
            "messages": [{"role": "user", "content": marker}],
            "max_tokens": 50,
            "stream": case.stream,
        }
        if case.path == CHAT and case.stream:
            request["stream_options"] = {"include_usage": True}
        with closing(self.connect()) as connection:
            connection.request("POST", case.path, json.dumps(request), headers={
                "Authorization": f"Bearer {self.relay_token}",
                "Content-Type": "application/json",
                "Accept": "text/event-stream, application/json",
                "anthropic-version": "2023-06-01",
                "Connection": "close",
            })
            with connection.getresponse() as response:
                require(response.status == case.status, f"expected HTTP {case.status}, got {response.status}")
                request_id = response.getheader(ID_HEADER, "")
                require(bool(re.fullmatch(r"[A-Za-z0-9._:-]{1,64}", request_id)), "missing or invalid Lanmaas request ID")
                if case.status >= 400:
                    read_body(response)
                elif case.stream:
                    verify_stream(response, case)
                else:
                    result = json_object(read_body(response), "relay response")
                    if case.path == CHAT:
                        choices = result.get("choices") or []
                        require(bool(choices) and (choices[0].get("message") or {}).get("content") == SUCCESS_TEXT,
                                "Chat response text differed from the mock fixture")
                    else:
                        blocks = result.get("content") or []
                        require(any(block.get("text") == SUCCESS_TEXT for block in blocks),
                                "Claude response text differed from the mock fixture")
                    verify_usage(result.get("usage"), case.path)
                return request_id


def verify_usage(usage, path):
    require(isinstance(usage, dict), "relay response did not provide usage")
    if path == CHAT:
        details = usage.get("prompt_tokens_details")
        require(isinstance(details, dict), "Chat usage omitted cache details")
        actual = (usage.get("prompt_tokens"), usage.get("completion_tokens"),
                  usage.get("total_tokens"), details.get("cached_tokens"))
        require(actual == (100, 30, 130, 90), "Chat usage differs from 100 input, 30 output, 130 total, 90 cached")
    else:
        actual = (usage.get("input_tokens"), usage.get("output_tokens"), usage.get("cache_read_input_tokens"))
        require(actual == (10, 30, 90), "Claude usage differs from 10 uncached input, 30 output, 90 cached")


def verify_stream(response, case):
    content_type = response.getheader("Content-Type", "")
    require(content_type.split(";", 1)[0].strip() == "text/event-stream", "expected an SSE response")
    usage = {}
    terminal = False
    text = []
    size = 0
    while True:
        line = response.readline(MAX_RESPONSE_BYTES + 1)
        if not line:
            break
        size += len(line)
        require(size <= MAX_RESPONSE_BYTES, "stream exceeded the validation size limit")
        if not line.startswith(b"data:"):
            continue
        payload = line[5:].strip()
        if payload == b"[DONE]":
            terminal = True
            break
        frame = json_object(payload, "SSE frame")
        if case.path == CHAT:
            for choice in frame.get("choices") or []:
                delta = choice.get("delta") or {}
                if isinstance(delta, dict) and isinstance(delta.get("content"), str):
                    text.append(delta["content"])
                    if case.cancel and SUCCESS_TEXT in "".join(text):
                        return
            if isinstance(frame.get("usage"), dict):
                usage.update(frame["usage"])
        elif frame.get("type") == "message_start":
            usage.update((frame.get("message") or {}).get("usage") or {})
        elif frame.get("type") == "message_delta":
            usage.update(frame.get("usage") or {})
        elif frame.get("type") == "content_block_delta":
            delta_text = (frame.get("delta") or {}).get("text")
            if isinstance(delta_text, str):
                text.append(delta_text)
        elif frame.get("type") == "message_stop":
            terminal = True
            break
    require(SUCCESS_TEXT in "".join(text), "stream did not deliver the mock fixture text")
    require(not case.cancel, "test client did not disconnect before the stream completed")
    require(terminal, "stream did not send the normal termination event")
    verify_usage(usage, case.path)


def check_dedicated_channel(gateway, model, mock_url):
    data = gateway.api_data("/api/channel/search", {
        "model": model, "status": "enabled", "p": 1, "page_size": 100,
    })
    channels = data.get("items")
    require(isinstance(channels, list) and data.get("total") == len(channels), "test channel search returned an incomplete result")
    exact = [channel for channel in channels if model in {item.strip() for item in channel.get("models", "").split(",")}]
    require(len(exact) == 1, "exactly one enabled channel must serve the dedicated test model")
    channel = exact[0]
    require(channel.get("type") == 17, "the test model must use a dedicated Bailian channel")
    require((channel.get("base_url") or "").rstrip("/") == mock_url, "test channel Base URL differs from the supplied mock origin")
    require(isinstance(channel.get("id"), int) and channel["id"] > 0, "test channel did not provide its ID")
    return channel["id"]


def wait_for_log(gateway, request_id, wait_seconds):
    deadline = time.monotonic() + wait_seconds
    while True:
        data = gateway.api_data("/api/log/", {"p": 1, "page_size": 20, "request_id": request_id})
        rows = data.get("items")
        require(isinstance(rows, list), "log listing did not return items")
        if data.get("total") != 0:
            require(data.get("total") == len(rows) == 1, "expected exactly one log record for this request")
            return rows[0]
        remaining = deadline - time.monotonic()
        require(remaining > 0, "request ID did not appear in the log by the deadline")
        time.sleep(min(0.25, remaining))


def check_log(row, case, model, marker, request_id, upstream_id, proxy_id, channel, expected_quota):
    require(row.get("request_id") == request_id, "log holds a different Lanmaas request ID")
    require(row.get("upstream_request_id") == upstream_id, "log holds a different or missing upstream request ID")
    require(row.get("model_name") == model and row.get("channel") == channel, "log points to a different model or channel")
    require(row.get("is_stream") is case.stream, "log stream flag differed")
    other = json_object(row.get("other"), "log metadata")
    admin = other.get("admin_info")
    require(isinstance(admin, dict), "log does not contain administrator metadata")
    require(admin.get("upstream_request_id_source") == "response.request_id", "primary ID does not identify its response origin")
    require(
        {"source": "X-Request-Id", "id": proxy_id} in (admin.get("upstream_request_id_alternates") or []),
        "proxy response ID was not kept as an alternate",
    )
    require(marker not in row.get("other", "") and marker not in (row.get("content") or ""), "log unexpectedly includes the synthetic user prompt")
    quota = row.get("quota")
    require(type(quota) is int and quota >= 0, "log quota must be a nonnegative integer")
    if case.status >= 400:
        require(row.get("type") == ERROR_LOG and quota == 0, "failed relay must produce one nonbillable error log")
        require(other.get("status_code") == case.status, "error log HTTP status differed")
        if case.name in {"claude-bad-sse", "claude-non-sse"}:
            require(other.get("error_code") == "bad_response_body", "Claude stream format error was misclassified")
        issue = admin.get("upstream_usage_issue") or {}
        require(issue.get("code", "") == case.usage_issue, "usage-anomaly classification differed")
        if case.usage_issue:
            require("prompt_tokens" in (issue.get("fields") or []), "usage anomaly did not identify its malformed field")
        if case.name == "oversized-code":
            require(other.get("error_code") == "bad_response", "oversized provider error code was not normalized")
            require("oversized-error-oversized-error-" not in row["other"], "log metadata retained the oversized upstream value")
            for event in admin.get("request_policy") or []:
                require(len(event.get("error_code") or "") <= 128, "request policy retained an oversized error code")
    else:
        require(row.get("type") == CONSUME_LOG, "successful or interrupted stream must produce one consumption log")
        if case.cancel:
            require((other.get("stream_status") or {}).get("end_reason") == "client_gone", "canceled stream was not logged as client_gone")
            billing_path = admin.get("usage_billing_path") or ""
            require(admin.get("local_count_tokens") is True or billing_path == "local" or billing_path.endswith("-estimated"),
                    "canceled stream was not marked as estimated")
        else:
            require(quota == expected_quota, f"expected quota {expected_quota}, got {quota}")
            require(row.get("completion_tokens") == 30 and other.get("cache_tokens") == 90, "log did not preserve completion and cache counts")
            recorded_input = row.get("prompt_tokens")
            expected_input = 100 if case.path == CHAT else 10
            require(recorded_input == expected_input, f"expected {expected_input} recorded input tokens")
    return quota


def check_captured_anomaly(gateway, case, args, query, channel, marker, owner_token):
    listing = "/api/log/anomalies"
    expected = case.status >= 400 or case.cancel
    deadline = time.monotonic() + args.log_wait
    while True:
        result = gateway.api_data(listing, query)
        if result.get("total") or not expected or time.monotonic() >= deadline:
            break
        time.sleep(0.15)
    matches = result.get("items") or []
    require(result.get("total") == len(matches) == int(expected), "captured anomaly listing did not match the relay outcome")
    exported = gateway.export(query, f"{listing}/export")
    require(exported == matches and all("payload" not in row for row in exported),
            "anomaly export must match the list and omit report bodies")
    if not expected:
        return

    row = matches[0]
    require(all(row.get(field) == value for field, value in query.items()) and row.get("channel_id") == channel,
            "captured anomaly is missing correlation IDs or has the wrong channel")
    require(row.get("upstream_request_id_source") == "response.request_id", "captured anomaly omitted upstream ID source")
    if case.usage_issue:
        require(row.get("issue_code") == case.usage_issue and "prompt_tokens" in (row.get("affected_fields") or []),
                "captured anomaly omitted the malformed usage field")
    if case.cancel:
        require(row.get("stream_end_reason") == "client_gone", "capture did not keep the stream termination reason")
    if not args.verify_payload:
        return

    detail_path = f"{listing}/{row['id']}"
    payload = gateway.api_data(detail_path, {}).get("payload")
    require(isinstance(payload, dict), "root could not view the captured report")
    for stage in ("client_request", "upstream_request", "upstream_response", "client_response"):
        require(isinstance(payload.get(stage), dict) and isinstance(payload[stage].get("headers"), dict),
                f"captured report is missing {stage} headers")
    for stage in ("client_request", "upstream_request"):
        require(marker in (payload[stage].get("body") or ""), f"captured report is missing the original {stage} text")
    require(query["upstream_request_id"] in (payload["upstream_response"].get("body") or ""),
            "captured report is missing the upstream response body")
    if case.name in {"claude-bad-sse", "claude-non-sse"}:
        require(payload["upstream_response"].get("status_code") == 200 and payload["client_response"].get("status_code") == case.status,
                "capture did not distinguish the upstream success status from the gateway error")
    if case.name == "claude-bad-sse":
        frame = (payload.get("upstream_anomaly_frame") or {}).get("body") or ""
        require(json_object(frame, "offending Claude SSE frame").get("message") == "Synthetic malformed message",
                "capture did not preserve the offending Claude message")
    if case.name == "claude-non-sse":
        headers = {key.lower(): value for key, value in payload["upstream_response"]["headers"].items()}
        require(headers.get("content-length") == ["356"], "upstream did not return a 356-byte body")
    require(gateway.relay_token not in json.dumps(payload), "captured report exposes the relay token")
    if owner_token:
        try:
            gateway.api_data(detail_path, {}, owner_token)
        except CheckFailed:
            pass
        else:
            raise CheckFailed("ordinary account could access a raw captured report")


def run_case(gateway, case, args, channel, run_id, owner_token):
    marker = f"lanmaas-validation:{case.name}:{run_id}"
    upstream_id = f"mock-upstream-{case.name}-{run_id}"
    proxy_id = f"mock-proxy-{case.name}-{run_id}"
    started = time.monotonic()
    request_id = gateway.invoke(case, args.model, marker)
    elapsed = time.monotonic() - started
    row = wait_for_log(gateway, request_id, args.log_wait)
    quota = check_log(row, case, args.model, marker, request_id, upstream_id, proxy_id, channel, args.expected_quota)
    query = {"request_id": request_id, "upstream_request_id": upstream_id}
    exported = gateway.export(query)
    require(len(exported) == 1, "ordinary export did not include exactly one ID-correlated record")
    check_log(exported[0], case, args.model, marker, request_id, upstream_id, proxy_id, channel, args.expected_quota)
    if case.usage_issue or case.status >= 400:
        anomaly = gateway.export(dict(query, upstream_usage_issue_only="true"))
        require(len(anomaly) == bool(case.usage_issue), "usage-anomaly export included the wrong set of records")
        if anomaly:
            check_log(anomaly[0], case, args.model, marker, request_id, upstream_id, proxy_id, channel, args.expected_quota)
    check_captured_anomaly(gateway, case, args, query, channel, marker, owner_token)
    if owner_token:
        own = gateway.api_data("/api/log/self", query, owner_token)
        matches = own.get("items") or []
        require(own.get("total") == len(matches) == 1 and matches[0].get("request_id") == request_id,
                "request owner could not find their own usage log")
        details = json_object(matches[0].get("other"), "owner log metadata")
        require("admin_info" not in details, "request owner received administrator-only log metadata")
    notes = {"stream_end_reason": "client_gone", "usage_source": "estimated"} if case.cancel else {}
    report(case.name, "pass", http=case.status, request_id=request_id, upstream_request_id=upstream_id,
           elapsed_seconds=round(elapsed, 3), quota=quota, **notes)


def check_audit(gateway, request_id):
    data = gateway.api_data("/api/audit", {"request_id": request_id, "p": 1, "page_size": 20})
    matches = [row for row in data.get("items") or []
               if row.get("request_id") == request_id and row.get("success") is True]
    require(bool(matches), "successful audit record was not found for the supplied request ID")
    report("audit", "pass", request_id=request_id, count=len(matches))


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", default="http://127.0.0.1:3000", help="gateway HTTP origin (default: %(default)s)")
    parser.add_argument("--allow-remote-staging", action="store_true", help="allow a non-loopback HTTPS staging origin")
    parser.add_argument("--mock-base-url", required=True, help="must match the dedicated channel's Base URL")
    parser.add_argument("--model", default="deepseek-v4-validation", help="dedicated test model (default: %(default)s)")
    parser.add_argument("--expected-quota", type=int, default=42, help="quota for each normal request (default: %(default)s)")
    parser.add_argument("--timeout", type=float, default=15, help="HTTP timeout in seconds (default: %(default)s)")
    parser.add_argument("--log-wait", type=float, default=10, help="seconds to wait for a usage log (default: %(default)s)")
    parser.add_argument("--case", choices=[case.name for case in CASES], action="append", help="run only the selected cases; repeat to add cases")
    parser.add_argument("--audit-request-id", help="verify a successful audit event from a controlled UI or API action")
    parser.add_argument("--verify-payload", action="store_true", help="also validate captured reports using a root access token")
    parser.epilog = (
        "Set LANMAAS_RELAY_TOKEN and LANMAAS_ADMIN_ACCESS_TOKEN. Optionally set "
        "LANMAAS_OWNER_ACCESS_TOKEN to check the ordinary request owner's view. Output omits response bodies and credentials."
    )
    args = parser.parse_args()
    try:
        origin = parse_origin(args.base_url)
        mock = parse_origin(args.mock_base_url)
        require(is_loopback(origin.hostname) or args.allow_remote_staging and origin.scheme == "https",
                "use a loopback port-forward or explicitly allow an HTTPS staging endpoint")
        require(origin.geturl().rstrip("/") != mock.geturl().rstrip("/"), "mock and gateway origins must differ")
        require(bool(re.fullmatch(r"deepseek-v4-validation(?:-[a-z0-9-]{1,48})?", args.model)),
                "model must be a dedicated deepseek-v4-validation alias")
        require(args.expected_quota > 0 and 0 < args.timeout <= 120 and 0 <= args.log_wait <= 120,
                "expected quota must be positive and timeouts must be within 120 seconds")
        if args.audit_request_id is not None:
            require(bool(re.fullmatch(r"[A-Za-z0-9._:-]{1,64}", args.audit_request_id)), "invalid audit request ID")
        relay_token = os.environ.get("LANMAAS_RELAY_TOKEN", "").strip()
        admin_token = os.environ.get("LANMAAS_ADMIN_ACCESS_TOKEN", "").strip()
        owner_token = os.environ.get("LANMAAS_OWNER_ACCESS_TOKEN", "").strip()
        require(relay_token and admin_token and relay_token != admin_token, "set distinct relay and administrator token environment variables")
        require(not owner_token or owner_token not in (relay_token, admin_token), "owner access token must be distinct from the relay and administrator tokens")
        require(not any(char.isspace() for char in relay_token + admin_token + owner_token), "token environment variables must contain just the token")
        gateway = Gateway(origin, args.timeout, relay_token, admin_token)
        channel = check_dedicated_channel(gateway, args.model, mock.geturl().rstrip("/"))
    except CheckFailed as error:
        report("preflight", "fail", reason=str(error))
        return 1
    except (ValueError, OSError, http.client.HTTPException) as error:
        report("preflight", "fail", reason=type(error).__name__)
        return 1
    except (AttributeError, KeyError, TypeError):
        report("preflight", "fail", reason="unexpected channel response structure")
        return 1

    run_id = secrets.token_hex(8)
    report("preflight", "pass", run_id=run_id, model=args.model, channel_id=channel, expected_quota=args.expected_quota)
    selected = [case for case in CASES if not args.case or case.name in args.case]
    failures = 0
    for case in selected:
        try:
            run_case(gateway, case, args, channel, run_id, owner_token)
        except CheckFailed as error:
            report(case.name, "fail", reason=str(error))
            failures += 1
        except (OSError, http.client.HTTPException) as error:
            report(case.name, "fail", reason=type(error).__name__)
            failures += 1
        except (AttributeError, IndexError, KeyError, TypeError):
            report(case.name, "fail", reason="unexpected response structure")
            failures += 1
    if args.audit_request_id:
        try:
            check_audit(gateway, args.audit_request_id)
        except CheckFailed as error:
            report("audit", "fail", reason=str(error))
            failures += 1
        except (OSError, http.client.HTTPException) as error:
            report("audit", "fail", reason=type(error).__name__)
            failures += 1
        except (AttributeError, KeyError, TypeError):
            report("audit", "fail", reason="unexpected audit response structure")
            failures += 1
    checks = len(selected) + bool(args.audit_request_id)
    report("summary", "fail" if failures else "pass", run_id=run_id, checks=checks, failed=failures)
    return int(bool(failures))


if __name__ == "__main__":
    sys.exit(main())
