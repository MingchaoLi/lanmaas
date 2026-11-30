#!/usr/bin/env python3
# -*- coding: utf-8 -*-
"""New API 平台统计只读测试，Python 3.8+，无需安装第三方包。

将示例域名替换为你部署的服务地址。
运行示例（令牌在提示后粘贴，不回显）：
  python3 platform_stats_probe.py --base-url https://new-api.example.com
  python3 platform_stats_probe.py --base-url https://new-api.example.com --hours 24
  python3 platform_stats_probe.py --base-url https://new-api.example.com \
      --start-date 2026-10-27 --end-date 2026-10-27
  python3 platform_stats_probe.py --base-url https://new-api.example.com \
      --start-date 2026-10-30 --end-date 2026-11-05 --export-dir ./weekly-export

也可通过 NEW_API_PAT 环境变量提供个人访问令牌，必须具备管理员 log:read 权限。
默认查最近一个完整小时，日期参数按北京时间且包含结束日期；测试上限为 7 天。
只发起一次 GET，不重试、不保存令牌、不打印原始明细、不执行数据库或配置写入。
--export-dir 导出两小时分段 CSV：区间内同一时段累加，以及逐日明细。
仅导出已完成的自然日；平均响应时间缺少同口径数据，留空而不是填 0。
服务可能按现有逻辑记录访问审计和令牌使用时间。

安全依据：https://cheatsheetseries.owasp.org/cheatsheets/REST_Security_Cheat_Sheet.html
"""

import argparse
import csv
import getpass
import json
import os
import socket
import ssl
import sys
import time
import warnings
from datetime import datetime, timedelta, timezone
from http.client import HTTPException
from pathlib import Path
from urllib.error import HTTPError, URLError
from urllib.parse import urlencode, urlsplit, urlunsplit
from urllib.request import HTTPRedirectHandler, HTTPSHandler, ProxyHandler, Request, build_opener


BEIJING = timezone(timedelta(hours=8))
MAX_RANGE_SECONDS = 7 * 86400
MAX_RESPONSE_BYTES = 8 * 1024 * 1024


class ProbeError(Exception):
    """适合直接向测试人员展示、不包含凭据的错误。"""


class NoRedirect(HTTPRedirectHandler):
    def redirect_request(self, req, fp, code, msg, headers, newurl):
        # 拒绝任何跳转，避免将 Authorization 转发到其他地址或登录页面。
        return None


def resolve_time_range(hours=None, start_date=None, end_date=None, now=None):
    if start_date is not None or end_date is not None:
        if not start_date or not end_date or hours is not None:
            raise ProbeError("日期参数必须成对提供，且不能同时使用 --hours。")
        try:
            start = int(datetime.strptime(start_date, "%Y-%m-%d").replace(tzinfo=BEIJING).timestamp())
            end = int((datetime.strptime(end_date, "%Y-%m-%d").replace(tzinfo=BEIJING)
                       + timedelta(days=1)).timestamp()) - 1
        except (ValueError, OverflowError, OSError):
            raise ProbeError("日期无效，请使用 YYYY-MM-DD，例如 2026-10-27。") from None
    else:
        hours = 1 if hours is None else hours
        if not 1 <= hours <= 168:
            raise ProbeError("--hours 必须为 1 到 168；默认 1 小时。")
        hour_boundary = int(time.time() if now is None else now) // 3600 * 3600
        start, end = hour_boundary - hours * 3600, hour_boundary - 1
    if start < 0 or end < start or end - start + 1 > MAX_RANGE_SECONDS:
        raise ProbeError("测试范围须为有效的非负时间区间，且最多 7 天；这是脚本保护限制。")
    return start, end


def build_statistics_url(base_url, start, end):
    if any(ord(char) < 33 or ord(char) > 126 for char in base_url):
        raise ProbeError("服务地址含空白或非 ASCII 字符，请使用完整 HTTPS 域名地址。")
    try:
        parts = urlsplit(base_url)
        valid_port = parts.port is None or parts.port > 0
    except ValueError:
        raise ProbeError("服务地址或端口无效。") from None
    if (not parts.hostname or not valid_port or parts.username is not None
            or parts.password is not None or parts.query or parts.fragment):
        raise ProbeError("请提供服务根地址，不要包含账号密码、查询参数或片段。")
    if parts.scheme != "https":
        if parts.scheme != "http" or parts.hostname not in ("127.0.0.1", "::1", "localhost"):
            raise ProbeError("远程服务必须使用 HTTPS；仅允许本机回环地址使用 HTTP。")
    path = parts.path.rstrip("/")
    if path.endswith("/api") or path.endswith("/api/data"):
        raise ProbeError("--base-url 请填服务根地址，不要追加 /api 或 /api/data/。")
    query = urlencode({"start_timestamp": start, "end_timestamp": end})
    return urlunsplit((parts.scheme, parts.netloc, path + "/api/data/", query, ""))


def fetch_statistics(url, token, timeout=30, ca_file=None, no_proxy=False, include_rows=False):
    if not token or any(ord(char) < 33 or ord(char) > 126 for char in token):
        raise ProbeError("令牌为空或含空白/控制字符；只粘贴令牌，不要带 Bearer 前缀。")
    if not 1 <= timeout <= 300:
        raise ProbeError("--timeout 必须为 1 到 300 秒。")
    try:
        context = ssl.create_default_context(cafile=ca_file)
    except (OSError, ssl.SSLError):
        raise ProbeError("无法加载可信 CA，请检查 --ca-file；不要关闭证书校验。") from None
    handlers = [HTTPSHandler(context=context), NoRedirect()]
    if no_proxy:
        handlers.append(ProxyHandler({}))
    opener = build_opener(*handlers)
    request = Request(url, headers={
        "Authorization": "Bearer " + token,
        "Accept": "application/json",
        "Accept-Encoding": "identity",
        "User-Agent": "NewAPI-Platform-Statistics-Probe/1.0",
    }, method="GET")
    started = time.monotonic()
    try:
        with opener.open(request, timeout=timeout) as response:
            status = response.status
            raw = response.read(MAX_RESPONSE_BYTES + 1)
    except HTTPError as error:
        status = error.code
        error.close()
        hints = {
            401: "鉴权失败：检查个人访问令牌、有效期及账号状态。",
            403: "权限不足：需要管理员账号及 log:read 权限。",
            404: "接口不存在：检查服务地址、部署版本和代理路径。",
            429: "触发限流：降低频率，稍后再试。",
            502: "上游/代理异常：请检查服务运行状态。",
            504: "代理等待超时：缩小查询范围并检查服务日志。",
        }
        message = hints.get(status, "接口返回 HTTP 错误，请结合服务日志排查。")
        if 300 <= status < 400:
            message = "已拒绝重定向以保护令牌；请确认最终服务地址及代理配置。"
        raise ProbeError("HTTP {}：{}".format(status, message)) from None
    except URLError as error:
        if isinstance(error.reason, ssl.SSLCertVerificationError):
            raise ProbeError("TLS 证书校验失败；检查域名、证书链，或用 --ca-file 提供公司可信 CA。") from None
        if isinstance(error.reason, (TimeoutError, socket.timeout)):
            raise ProbeError("连接或读取等待超时；请缩小范围，确认网络与代理。") from None
        raise ProbeError("无法连接服务；检查 DNS、VPN、端口、TLS 和代理，内网可尝试 --no-proxy。") from None
    except (TimeoutError, socket.timeout):
        raise ProbeError("连接或读取等待超时；请缩小范围，确认网络与代理。") from None
    except (HTTPException, OSError):
        raise ProbeError("连接中断或 HTTP 响应异常；请检查网络与代理。") from None
    if status != 200:
        raise ProbeError("HTTP {}：不是预期的成功响应。".format(status))
    if len(raw) > MAX_RESPONSE_BYTES:
        raise ProbeError("响应超过 8 MiB 保护上限；请缩小查询范围。")
    try:
        body = json.loads(raw)
    except (ValueError, UnicodeError):
        raise ProbeError("响应不是有效 JSON，可能被代理或登录页面拦截。") from None
    if not isinstance(body, dict) or body.get("success") is not True:
        # 不直接输出服务端错误原文，防止代理回显请求头、令牌或敏感明细。
        raise ProbeError("HTTP 200，但接口业务失败；请管理员核对相应时间的服务日志。")
    if "data" not in body:
        raise ProbeError("响应缺少 data 字段，不能视为零用量。")
    rows = [] if body["data"] is None else body["data"]
    if not isinstance(rows, list):
        raise ProbeError("data 不是数组，不能计算总量。")
    total_calls, total_tokens = 0, 0
    for row in rows:
        if not isinstance(row, dict) or any(
            type(row.get(field)) is not int or row[field] < 0
            for field in ("count", "token_used")
        ):
            raise ProbeError("统计行缺少有效的非负整数 count 或 token_used，已停止汇总。")
        total_calls += row["count"]
        total_tokens += row["token_used"]
    result = {
        "success": True,
        "http_status": status,
        "grouped_rows": len(rows),
        "total_calls": total_calls,
        "total_tokens": total_tokens,
        "elapsed_seconds": round(time.monotonic() - started, 3),
        "response_bytes": len(raw),
    }
    if include_rows:
        result["rows"] = rows
    return result


def build_two_hour_report(rows, start, end):
    """按北京时间汇总原始小时桶，不把查询耗时当作模型响应时间。"""
    if ((start + 8 * 3600) % 86400 != 0
            or (end + 1 + 8 * 3600) % 86400 != 0
            or not 0 < end - start + 1 <= MAX_RANGE_SECONDS):
        raise ProbeError("CSV 导出需要 1 到 7 个完整自然日，请使用开始和结束日期。")
    periods = ["{:02d}:00-{:02d}:00".format(hour, hour + 2) for hour in range(0, 24, 2)]
    weekly = [{"period": period, "total_calls": 0, "total_tokens": 0, "grouped_rows": 0}
              for period in periods]
    daily = []
    for day_start in range(start, end + 1, 86400):
        date = datetime.fromtimestamp(day_start, BEIJING).date().isoformat()
        daily.extend(dict(row, date=date) for row in weekly)
    for row in rows:
        timestamp = row.get("created_at")
        if type(timestamp) is not int or timestamp % 3600 != 0 or not start <= timestamp <= end:
            raise ProbeError("统计行的 created_at 缺失、不是整小时或超出请求范围，已停止导出。")
        if any(type(row.get(field)) is not int or row[field] < 0 for field in ("count", "token_used")):
            raise ProbeError("统计行缺少有效的非负整数 count 或 token_used，已停止导出。")
        day_index, within_day = divmod(timestamp - start, 86400)
        slot_index = within_day // 7200
        for bucket in (weekly[slot_index], daily[day_index * 12 + slot_index]):
            bucket["total_calls"] += row["count"]
            bucket["total_tokens"] += row["token_used"]
            bucket["grouped_rows"] += 1
    return weekly, daily


def export_statistics(directory, result, rows, start, end, source_url):
    """在新目录内保存两种视图及查询口径，拒绝覆盖已有导出。"""
    weekly, daily = build_two_hour_report(rows, start, end)
    first_day = datetime.fromtimestamp(start, BEIJING).date().isoformat()
    last_day = datetime.fromtimestamp(end, BEIJING).date().isoformat()
    period_note = "统计日期 {} 至 {}（北京时间）".format(first_day, last_day)
    directory = Path(directory)
    saved = []
    created_directory = False
    try:
        directory.mkdir(parents=True, exist_ok=False)
        created_directory = True
        for name, buckets, has_date in (("时段汇总.csv", weekly, False), ("每日明细.csv", daily, True)):
            path = directory / name
            with path.open("x", encoding="utf-8-sig", newline="") as output:
                saved.append(path)
                writer = csv.writer(output)
                header = ["时段", "Token使用量（万Token）", "接口调用次数", "平均响应时间(ms)", "备注"]
                writer.writerow((["日期"] if has_date else []) + header)
                for index, bucket in enumerate(buckets):
                    tokens = bucket["total_tokens"]
                    note = "平均响应时间未提供"
                    if not bucket["grouped_rows"]:
                        note += "；该时段无聚合记录，按0展示"
                    if index == 0:
                        note = period_note + "；次数为消费统计口径；" + note
                    values = [bucket["period"], "{}.{:04d}".format(tokens // 10000, tokens % 10000),
                              bucket["total_calls"], "", note]
                    writer.writerow(([bucket["date"]] if has_date else []) + values)
                tokens = result["total_tokens"]
                total = ["合计", "{}.{:04d}".format(tokens // 10000, tokens % 10000),
                         result["total_calls"], "", period_note + "；平均响应时间未提供"]
                writer.writerow(([""] if has_date else []) + total)
        metadata = dict(result)
        metadata.update(
            source_url=source_url,
            start_date=first_day,
            end_date=last_day,
            data_source="quota_data",
            aggregation="按北京时间每2小时分段，时段汇总将各日期相同时间段相加，不取日均",
            calls_definition="已记录的消费统计次数，不代表所有HTTP请求或包含全部失败请求",
            tokens_definition="token_used求和，万Token列除以10000，保留4位小数",
            avg_response_time_ms=None,
            latency_note="现有用量接口未提供耗时；性能接口缺少各桶请求数，不能准确合并加权均值",
            completeness_note="按接口已保存的聚合记录统计；空桶按0展示，不能据此证明没有漏记",
        )
        path = directory / "统计说明.json"
        with path.open("x", encoding="utf-8") as output:
            saved.append(path)
            json.dump(metadata, output, ensure_ascii=False, indent=2)
            output.write("\n")
    except OSError:
        # 只清理本次创建的文件，不让未完成报表被当作成功结果使用。
        for path in saved:
            try:
                path.unlink()
            except OSError:
                pass
        if created_directory:
            try:
                directory.rmdir()
            except OSError:
                pass
        raise ProbeError("导出失败：请使用尚不存在的目录，并确认磁盘空间及写入权限；未完成文件如有残留不可使用。") from None
    return [str(path.resolve()) for path in saved]


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--base-url", required=True, help="New API 服务根地址，例如 https://new-api.example.com")
    parser.add_argument("--hours", type=int, help="最近 N 个完整小时，默认 1，上限 168")
    parser.add_argument("--start-date", help="北京时间开始日期，YYYY-MM-DD")
    parser.add_argument("--end-date", help="北京时间结束日期，包含当天，须与 --start-date 同时使用")
    parser.add_argument("--timeout", type=int, default=30, help="连接/读取等待秒数，默认 30，最高 300；非整次硬超时")
    parser.add_argument("--ca-file", help="公司可信 CA 证书文件 PEM，始终校验证书与主机名")
    parser.add_argument("--no-proxy", action="store_true", help="忽略环境/系统代理，直接连接内网服务")
    parser.add_argument("--export-dir", help="导出12个两小时时段及每日明细的CSV；须指定起止日期及尚不存在的目录")
    args = parser.parse_args(argv)
    started = time.monotonic()
    try:
        start, end = resolve_time_range(args.hours, args.start_date, args.end_date)
        url = build_statistics_url(args.base_url, start, end)
        if args.export_dir:
            if not args.start_date or not args.end_date:
                raise ProbeError("导出时请同时指定 --start-date 和 --end-date，按完整自然日统计。")
            today_start = int(datetime.now(BEIJING).replace(hour=0, minute=0, second=0, microsecond=0).timestamp())
            if end >= today_start:
                raise ProbeError("导出只支持已结束的自然日，结束日期最晚为北京时间昨天。")
            if Path(args.export_dir).exists():
                raise ProbeError("导出目录已存在，请指定一个新目录，避免覆盖之前的结果。")
        print("目标接口：{}".format(url), file=sys.stderr)
        print("范围（北京时间）：{} 至 {}，全平台；仅查询一次。".format(
            datetime.fromtimestamp(start, BEIJING).isoformat(),
            datetime.fromtimestamp(end, BEIJING).isoformat(),
        ), file=sys.stderr)
        token = os.environ.get("NEW_API_PAT", "").strip()
        if not token:
            # 不能隐藏输入时停止，避免 getpass 回退到明文输入。
            with warnings.catch_warnings():
                warnings.simplefilter("error", getpass.GetPassWarning)
                token = getpass.getpass("粘贴管理员个人访问令牌（不会显示）：").strip()
        started = time.monotonic()
        result = fetch_statistics(url, token, args.timeout, args.ca_file, args.no_proxy,
                                  include_rows=bool(args.export_dir))
        rows = result.pop("rows", [])
        result.update(start_timestamp=start, end_timestamp=end, timezone="UTC+08:00")
        if args.export_dir:
            result["exported_files"] = export_statistics(args.export_dir, result, rows, start, end, url)
            print("已导出时段汇总、每日明细和统计说明；平均响应时间列留空。", file=sys.stderr)
        print(json.dumps(result, ensure_ascii=False, indent=2))
        print("total_calls=区间调用次数；total_tokens=区间 Token 总量；grouped_rows 不是调用次数。", file=sys.stderr)
        print("数据源为 quota_data，存在落库延迟；本结果不是平台全部历史总量。", file=sys.stderr)
        return 0
    except (EOFError, getpass.GetPassWarning):
        message = "当前终端无法安全输入令牌；请在交互终端运行，或安全配置 NEW_API_PAT。"
    except KeyboardInterrupt:
        message = "测试已取消。"
    except ProbeError as error:
        message = str(error)
    print(json.dumps({"success": False, "message": message,
                      "elapsed_seconds": round(time.monotonic() - started, 3)},
                     ensure_ascii=False, indent=2), file=sys.stderr)
    return 1


if __name__ == "__main__":
    sys.exit(main())
