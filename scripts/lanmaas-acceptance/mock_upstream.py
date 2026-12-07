#!/usr/bin/env python3
"""Synthetic Chat Completions and Claude Messages upstream for Lanmaas acceptance."""

import argparse
import json
import re
import select
import socket
import time
from http import HTTPStatus
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer


CHAT_PATHS = {"/compatible-mode/v1/chat/completions", "/v1/chat/completions"}
CLAUDE_PATHS = {"/apps/anthropic/v1/messages", "/v1/messages"}
CASES = {
    "chat-ok": ("chat", False),
    "chat-stream": ("chat", True),
    "claude-ok": ("claude", False),
    "claude-stream": ("claude", True),
    "bailian-429": ("chat", False),
    "bailian-504": ("claude", False),
    "claude-bad-sse": ("claude", True),
    "claude-non-sse": ("claude", True),
    "invalid-usage": ("chat", False),
    "oversized-code": ("chat", False),
    "client-cancel": ("chat", True),
}
MARKER = re.compile(r"lanmaas-validation:([a-z0-9-]+):([a-z0-9][a-z0-9-]{0,47})")
MAX_REQUEST_BYTES = 64 * 1024
SUCCESS_TEXT = "lanmaas-validation-ok"
CHAT_USAGE = {
    "prompt_tokens": 100,
    "completion_tokens": 30,
    "total_tokens": 130,
    "prompt_tokens_details": {"cached_tokens": 90},
}
CLAUDE_USAGE = {"input_tokens": 10, "output_tokens": 30, "cache_read_input_tokens": 90}


def json_bytes(value):
    return json.dumps(value, separators=(",", ":")).encode("utf-8")


def frame(data, event=None):
    event_line = b"" if event is None else b"event: " + event.encode("ascii") + b"\n"
    return event_line + b"data: " + json_bytes(data) + b"\n\n"


def read_marker(payload):
    messages = payload.get("messages")
    if not isinstance(messages, list):
        return None
    for message in reversed(messages):
        if not isinstance(message, dict) or message.get("role") != "user":
            continue
        content = message.get("content")
        if isinstance(content, str):
            texts = [content]
        elif isinstance(content, list):
            texts = [item.get("text") for item in content if isinstance(item, dict) and item.get("type") == "text"]
        else:
            return None
        for text in reversed(texts):
            if isinstance(text, str):
                match = MARKER.fullmatch(text.strip())
                if match:
                    return match.groups()
        return None
    return None


def chat_frames(model, upstream_id, response_id):
    fields = {"id": response_id, "object": "chat.completion.chunk", "model": model}
    first = frame({
        **fields, "request_id": upstream_id,
        "choices": [{"index": 0, "delta": {"role": "assistant", "content": SUCCESS_TEXT}, "finish_reason": None}],
    })
    second = frame({**fields, "choices": [{"index": 0, "delta": {"content": "\n"}, "finish_reason": None}]})
    final = frame({**fields, "choices": [{"index": 0, "delta": {}, "finish_reason": "stop"}]})
    usage = frame({**fields, "choices": [], "usage": CHAT_USAGE})
    return first + second, final + usage + b"data: [DONE]\n\n"


def claude_frames(model, upstream_id, response_id):
    events = (
        ("message_start", {
            "request_id": upstream_id,
            "message": {
                "id": response_id, "type": "message", "role": "assistant", "model": model, "content": [],
                "stop_reason": None, "stop_sequence": None, "usage": {**CLAUDE_USAGE, "output_tokens": 0},
            },
        }),
        ("content_block_start", {"index": 0, "content_block": {"type": "text", "text": ""}}),
        ("content_block_delta", {"index": 0, "delta": {"type": "text_delta", "text": SUCCESS_TEXT}}),
        ("content_block_stop", {"index": 0}),
        ("message_delta", {"delta": {"stop_reason": "end_turn", "stop_sequence": None}, "usage": {"output_tokens": 30}}),
        ("message_stop", {}),
    )
    return b"".join(frame({"type": name, **fields}, name) for name, fields in events)


class UpstreamHandler(BaseHTTPRequestHandler):
    protocol_version = "HTTP/1.1"

    def setup(self):
        super().setup()
        self.connection.settimeout(12)

    def log_message(self, *_args):
        # Request paths and bodies need not appear in a test service's stdout.
        pass

    def send_body(self, status, body, content_type, proxy_id=None):
        self.send_response(status)
        self.send_header("Content-Type", content_type)
        self.send_header("Cache-Control", "no-store")
        if proxy_id:
            self.send_header("X-Request-Id", proxy_id)
        self.send_header("Content-Length", str(len(body)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.close_connection = True
        self.wfile.write(body)

    def send_json(self, status, value, proxy_id=None):
        self.send_body(status, json_bytes(value), "application/json", proxy_id)

    def do_GET(self):
        if self.path == "/healthz":
            self.send_json(HTTPStatus.OK, {"status": "ok", "cases": sorted(CASES)})
        else:
            self.send_json(HTTPStatus.NOT_FOUND, {"error": "unknown endpoint"})

    def do_POST(self):
        if self.path in CHAT_PATHS:
            protocol = "chat"
        elif self.path in CLAUDE_PATHS:
            protocol = "claude"
        else:
            self.send_json(HTTPStatus.NOT_FOUND, {"error": "unknown endpoint"})
            return

        try:
            size = int(self.headers.get("Content-Length", "0"))
            if not 0 < size <= MAX_REQUEST_BYTES:
                self.send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid request size"})
                return
            payload = json.loads(self.rfile.read(size))
        except (ValueError, RecursionError, socket.timeout):
            self.send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid request JSON"})
            return
        marker = read_marker(payload) if isinstance(payload, dict) else None
        if marker is None or marker[0] not in CASES:
            self.send_json(HTTPStatus.BAD_REQUEST, {"error": "use lanmaas-validation:<case>:<run-id> as user text"})
            return
        case, run_id = marker
        stream = payload.get("stream", False)
        if not isinstance(stream, bool) or CASES[case] != (protocol, stream):
            self.send_json(HTTPStatus.BAD_REQUEST, {"error": "case does not match route or stream option"})
            return
        model = payload.get("model")
        if not isinstance(model, str) or not model or len(model) > 128:
            self.send_json(HTTPStatus.BAD_REQUEST, {"error": "invalid model"})
            return

        upstream_id = f"mock-upstream-{case}-{run_id}"
        proxy_id = f"mock-proxy-{case}-{run_id}"
        response_id = f"{protocol}-response-{case}-{run_id}"
        print(f"{case} provider_request_id={upstream_id}", flush=True)
        try:
            self.send_case(case, model, upstream_id, proxy_id, response_id)
        except (BrokenPipeError, ConnectionResetError, socket.timeout):
            # The cancelled-client case deliberately tears down the connection.
            self.close_connection = True

    def send_case(self, case, model, upstream_id, proxy_id, response_id):
        if case in {"bailian-429", "oversized-code"}:
            code = "mock_rate_limit" if case == "bailian-429" else "oversized-error-" * 4096
            self.send_json(HTTPStatus.TOO_MANY_REQUESTS, {
                "request_id": upstream_id,
                "error": {"type": "rate_limit_error", "code": code, "message": "Synthetic rate limit"},
            }, proxy_id)
            return
        if case == "bailian-504":
            self.send_json(HTTPStatus.GATEWAY_TIMEOUT, {
                "request_id": upstream_id, "code": "ModelServiceError", "message": "wait to run timeout",
            }, proxy_id)
            return
        if case == "claude-bad-sse":
            if self.server.claude_bad_sse_delay:
                time.sleep(self.server.claude_bad_sse_delay)
            malformed = frame({"type": "message_start", "request_id": upstream_id, "message": "Synthetic malformed message"}, "message_start")
            self.send_body(HTTPStatus.OK, malformed, "text/event-stream", proxy_id)
            return
        if case == "claude-non-sse":
            payload = {"request_id": upstream_id, "message": "Synthetic JSON instead of SSE", "fixture_padding": ""}
            payload["fixture_padding"] = "." * (356 - len(json_bytes(payload)))
            self.send_body(HTTPStatus.OK, json_bytes(payload), "application/json", proxy_id)
            return
        if case in {"chat-stream", "client-cancel"}:
            prefix, suffix = chat_frames(model, upstream_id, response_id)
            if case == "client-cancel":
                self.send_cancel_stream(prefix, suffix, proxy_id)
            else:
                self.send_body(HTTPStatus.OK, prefix + suffix, "text/event-stream", proxy_id)
            return
        if case == "claude-stream":
            self.send_body(HTTPStatus.OK, claude_frames(model, upstream_id, response_id), "text/event-stream", proxy_id)
            return
        if case == "claude-ok":
            self.send_json(HTTPStatus.OK, {
                "id": response_id, "request_id": upstream_id, "type": "message", "role": "assistant", "model": model,
                "content": [{"type": "text", "text": SUCCESS_TEXT}], "stop_reason": "end_turn", "usage": CLAUDE_USAGE,
            }, proxy_id)
            return

        usage = CHAT_USAGE if case == "chat-ok" else {**CHAT_USAGE, "prompt_tokens": "invalid synthetic count"}
        self.send_json(HTTPStatus.OK, {
            "id": response_id, "request_id": upstream_id, "object": "chat.completion", "model": model,
            "choices": [{"index": 0, "message": {"role": "assistant", "content": SUCCESS_TEXT}, "finish_reason": "stop"}],
            "usage": usage,
        }, proxy_id)

    def send_cancel_stream(self, prefix, suffix, proxy_id):
        self.send_response(HTTPStatus.OK)
        self.send_header("Content-Type", "text/event-stream")
        self.send_header("Cache-Control", "no-store")
        self.send_header("X-Request-Id", proxy_id)
        self.send_header("Content-Length", str(len(prefix) + len(suffix)))
        self.send_header("Connection", "close")
        self.end_headers()
        self.close_connection = True
        self.wfile.write(prefix)
        self.wfile.flush()
        readable, _, _ = select.select([self.connection], [], [], self.server.cancel_wait)
        if not readable:
            self.wfile.write(suffix)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--host", default="127.0.0.1", help="bind address (default: 127.0.0.1)")
    parser.add_argument("--port", type=int, default=19081, help="listen port (default: 19081, 0 chooses a free port)")
    parser.add_argument("--cancel-wait", type=float, default=4.0, help="seconds the cancel case waits before finishing")
    parser.add_argument("--claude-bad-sse-delay", type=float, default=0.0, help="seconds before sending the malformed Claude SSE frame")
    args = parser.parse_args()
    if not 0 <= args.port <= 65535:
        parser.error("--port must be in [0, 65535]")
    if not 0.1 <= args.cancel_wait <= 30:
        parser.error("--cancel-wait must be in [0.1, 30]")
    if not 0 <= args.claude_bad_sse_delay <= 90:
        parser.error("--claude-bad-sse-delay must be in [0, 90]")
    with ThreadingHTTPServer((args.host, args.port), UpstreamHandler) as server:
        server.cancel_wait = args.cancel_wait
        server.claude_bad_sse_delay = args.claude_bad_sse_delay
        host, port = server.server_address
        print(f"Mock upstream listening on http://{host}:{port}", flush=True)
        try:
            server.serve_forever()
        except KeyboardInterrupt:
            pass


if __name__ == "__main__":
    main()
