#!/usr/bin/env python3
"""Run the Bailian incident replay against a test gateway port-forward."""

import argparse
import getpass
import http.client
import json
import os
from pathlib import Path
import re
import secrets
import subprocess
import sys
import time

from verify import CheckFailed, Gateway, is_loopback, json_object, parse_origin, report, require


MODEL = "deepseek-v4-validation-incident"
CHANNEL_NAME = "QA Bailian incident replay"
PRICING = {"ModelRatio": 1, "CompletionRatio": 1, "CacheRatio": 0.02}
CASES = ("claude-stream", "bailian-429", "bailian-504", "claude-bad-sse", "claude-non-sse", "client-cancel")


def change(gateway, method, path, payload=None):
    response = json_object(gateway.request(method, path, payload=payload), path)
    require(response.get("success") is True, f"{method} {path} rejected the change")
    return response.get("data")


def find_channel(gateway, mock_url, group):
    path = "/api/channel/search"
    query = {"p": 1, "page_size": 100}
    rows_by_id = {}
    for lookup in ({"model": MODEL}, {"keyword": CHANNEL_NAME}):
        data = gateway.api_data(path, {**query, **lookup})
        rows = data.get("items")
        require(isinstance(rows, list) and data.get("total") == len(rows), "test channel search returned incomplete results")
        for row in rows:
            models = {name.strip() for name in (row.get("models") or "").split(",")}
            if MODEL in models or row.get("name") == CHANNEL_NAME:
                require(type(row.get("id")) is int and row["id"] > 0, "test channel has no valid ID")
                rows_by_id[row["id"]] = (row, models)
    require(len(rows_by_id) <= 1, f"multiple channels use the reserved alias or name for {MODEL}")
    if not rows_by_id:
        return None
    row, models = next(iter(rows_by_id.values()))
    require(
        row.get("name") == CHANNEL_NAME and models == {MODEL} and row.get("type") == 17 and
        row.get("status") == 1 and row.get("auto_ban") == 0 and row.get("group") == group and
        (row.get("base_url") or "").rstrip("/") == mock_url and not row.get("model_mapping") and
        not row.get("status_code_mapping") and not (row.get("channel_info") or {}).get("is_multi_key"),
        f"existing channel #{row['id']} conflicts with the dedicated test fixture",
    )
    return row["id"]


def ensure_pricing(gateway):
    path = "/api/option/model_pricing"
    data = gateway.api_data(path, {"model": MODEL})
    rows = data.get("entries")
    require(isinstance(rows, list) and len(rows) == 1 and rows[0].get("model_name") == MODEL,
            "pricing lookup did not return exactly the requested test model")
    entry = rows[0]
    configured = entry.get("configured")
    require(isinstance(configured, dict), "test model pricing state was not returned")
    if configured == PRICING:
        return
    require(not configured, f"{MODEL} already has different pricing")
    version = entry.get("version")
    require(isinstance(version, str) and version, "test model pricing version is missing")
    change(gateway, "PATCH", path, {"changes": [{
        "model_name": MODEL, "expected_version": version, "pricing": PRICING,
    }]})


def pin_token(key, channel_id):
    match = re.fullmatch(r"(sk-[A-Za-z0-9]+|[A-Za-z0-9]+)(?:-([1-9][0-9]*))?", key)
    require(match is not None, "expected an admin-owned relay key, optionally pinned to the mock channel")
    require(match.group(2) in (None, str(channel_id)), "relay key is pinned to a different channel")
    return f"{match.group(1)}-{channel_id}"


def ensure_fixture(gateway, mock_url, group):
    channel_id = find_channel(gateway, mock_url, group)
    ensure_pricing(gateway)
    if channel_id is None:
        change(gateway, "POST", "/api/channel/", {"mode": "single", "channel": {
            "name": CHANNEL_NAME, "type": 17, "key": "qa-mock-" + secrets.token_hex(16),
            "base_url": mock_url, "models": MODEL, "group": group, "status": 1, "auto_ban": 0,
        }})
        channel_id = find_channel(gateway, mock_url, group)
        require(channel_id is not None, "new mock channel did not appear in the gateway")
    report("staging_fixture", "pass", model=MODEL, channel_id=channel_id, group=group)
    return channel_id


def create_relay_token(gateway, group, expires_at):
    name = "qa-incident-" + secrets.token_hex(8)
    change(gateway, "POST", "/api/token/", {
        "name": name, "remain_quota": 10000, "expired_time": expires_at,
        "group": group, "model_limits_enabled": True, "model_limits": MODEL,
        "allow_user_quota_query": False,
    })
    data = gateway.api_data("/api/token/search", {"keyword": name, "p": 1, "page_size": 5})
    rows = data.get("items")
    require(isinstance(rows, list) and len(rows) == data.get("total") == 1 and rows[0].get("name") == name,
            f"could not look up the expiring test key {name}")
    token_id = rows[0].get("id")
    require(type(token_id) is int and token_id > 0, "expiring test key has no valid ID")
    return token_id


def relay_token_key(gateway, token_id):
    data = change(gateway, "POST", f"/api/token/{token_id}/key")
    key = data.get("key")
    require(isinstance(key, str) and re.fullmatch(r"(?:sk-)?[A-Za-z0-9]+", key),
            "gateway did not return an unpinned test key")
    return key


def write_client_profile(path, profile):
    fd = os.open(path, os.O_WRONLY | os.O_CREAT | os.O_EXCL, 0o600)
    try:
        with os.fdopen(fd, "w", encoding="utf-8") as output:
            json.dump(profile, output, ensure_ascii=False, indent=2)
            output.write("\n")
    except BaseException:
        path.unlink()
        raise


def provision_client(args, gateway, mock_url):
    client_origin = parse_origin(args.client_url)
    require(client_origin.scheme == "https" or is_loopback(client_origin.hostname),
            "a remote test gateway needs HTTPS")
    profile_path = args.profile.expanduser().absolute()
    require(profile_path.parent.is_dir() and not os.path.lexists(profile_path),
            "choose a new profile filename in an existing directory")

    qa_token = os.environ.get("LANMAAS_QA_ACCESS_TOKEN", "").strip()
    if not qa_token:
        qa_token = getpass.getpass("测试环境普通 QA 账号的控制台访问令牌: ").strip()
    require(qa_token and not any(char.isspace() for char in qa_token),
            "provide the ordinary QA console token only")
    qa_gateway = Gateway(gateway.origin, gateway.timeout, None, qa_token)
    qa_user = qa_gateway.api_data("/api/user/self", {})
    # Only regular users enforce the model restriction even if someone appends
    # a channel selector to the transferred key.
    require(qa_user.get("role") == 1, "the transferred key must belong to a regular QA account")
    qa_quota = qa_user.get("quota")
    require(type(qa_quota) is int and qa_quota > 0, "the QA account needs available test quota")
    group = args.group or qa_user.get("group")
    require(isinstance(group, str) and group and "," not in group and group != "auto",
            "provide one explicit QA group")
    if group != qa_user.get("group"):
        allowed_groups = qa_gateway.api_data("/api/user/self/groups", {})
        require(group in allowed_groups, "the QA account cannot use this group")
    channel_id = ensure_fixture(gateway, mock_url, group)

    expires_at = int(time.time()) + args.ttl_minutes * 60
    token_id = create_relay_token(qa_gateway, group, expires_at)
    try:
        key = relay_token_key(qa_gateway, token_id)
        write_client_profile(profile_path, {
            "base_url": client_origin.geturl().rstrip("/"), "model": MODEL,
            "relay_key": key, "expires_at": expires_at, "token_id": token_id,
        })
    except BaseException:
        change(qa_gateway, "DELETE", f"/api/token/{token_id}")
        raise
    report("client_profile", "pass", path=str(profile_path), channel_id=channel_id,
           token_id=token_id, expires_at=expires_at)


def replay(args, gateway, mock_url, admin_token):
    channel_id = ensure_fixture(gateway, mock_url, args.group)

    token_id = None
    relay_key = os.environ.get("LANMAAS_RELAY_TOKEN", "").strip()
    require(relay_key != admin_token, "console access token cannot serve as the relay key")
    try:
        if not relay_key:
            token_id = create_relay_token(gateway, args.group, int(time.time()) + 900)
            relay_key = relay_token_key(gateway, token_id)
        relay_key = pin_token(relay_key, channel_id)
        verify_path = Path(__file__).with_name("verify.py")
        command = [sys.executable, str(verify_path), "--base-url", args.base_url,
                   "--mock-base-url", mock_url, "--model", MODEL, "--timeout", "90",
                   "--expected-quota", str(args.expected_quota), "--verify-payload"]
        for case in CASES:
            command.extend(("--case", case))
        return subprocess.run(command, env={
            **os.environ, "LANMAAS_RELAY_TOKEN": relay_key, "LANMAAS_ADMIN_ACCESS_TOKEN": admin_token,
        }, check=False).returncode
    finally:
        if type(token_id) is int and token_id > 0:
            change(gateway, "DELETE", f"/api/token/{token_id}")
            report("temporary_token_revoked", "pass", token_id=token_id)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--base-url", required=True, help="loopback origin of the test gateway port-forward")
    parser.add_argument("--mock-base-url", required=True, help="mock origin visible from the test gateway")
    parser.add_argument("--group", default="", help="authorized QA group; defaults to the QA user's group when creating a profile")
    parser.add_argument("--client-url", help="test gateway origin reachable from the other computer")
    parser.add_argument("--profile", type=Path, help="create this client profile instead of running locally")
    parser.add_argument("--ttl-minutes", type=int, default=60, help="minutes before the exported client key expires (5–240)")
    parser.add_argument("--expected-quota", type=int, default=42, help="expected quota for the normal control request")
    parser.epilog = ("Use a test Root console token via LANMAAS_ADMIN_ACCESS_TOKEN or the prompt. "
                     "LANMAAS_RELAY_TOKEN, if supplied, must be a model-limited admin-owned QA relay key.")
    args = parser.parse_args()
    try:
        origin = parse_origin(args.base_url)
        mock_url = parse_origin(args.mock_base_url).geturl().rstrip("/")
        require(is_loopback(origin.hostname) and origin.geturl().rstrip("/") != mock_url,
                "use a separate loopback port-forward for the test gateway")
        args.group = args.group.strip()
        require("," not in args.group and args.group != "auto" and args.expected_quota > 0,
                "use one explicit test group and a positive expected quota")
        require(bool(args.client_url) == bool(args.profile) and 5 <= args.ttl_minutes <= 240,
                "provide --client-url and --profile together, with TTL between 5 and 240 minutes")
        admin_token = os.environ.get("LANMAAS_ADMIN_ACCESS_TOKEN", "").strip()
        if not admin_token:
            admin_token = getpass.getpass("测试环境 Root 控制台访问令牌: ").strip()
        require(admin_token and not any(char.isspace() for char in admin_token),
                "provide the test Root console token only")
        gateway = Gateway(origin, 15, None, admin_token)
        if args.profile:
            provision_client(args, gateway, mock_url)
            return 0
        args.group = args.group or "default"
        return replay(args, gateway, mock_url, admin_token)
    except CheckFailed as error:
        report("staging_replay", "fail", reason=str(error))
    except (OSError, http.client.HTTPException) as error:
        report("staging_replay", "fail", reason=type(error).__name__)
    except (AttributeError, KeyError, TypeError, ValueError):
        report("staging_replay", "fail", reason="invalid origin or unexpected gateway API response")
    return 1


if __name__ == "__main__":
    sys.exit(main())
