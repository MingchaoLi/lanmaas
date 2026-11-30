"""平台统计探针的独立测试；仅使用本机临时 HTTP 服务和虚构令牌。"""

import contextlib
import csv
import io
import json
import tempfile
import threading
import unittest
from http.server import BaseHTTPRequestHandler, HTTPServer
from pathlib import Path
from unittest.mock import patch
from urllib.error import URLError

import platform_stats_probe as probe


class ProbeTests(unittest.TestCase):
    @classmethod
    def setUpClass(cls):
        cls.requests = []
        cls.status = 200
        cls.payload = {"success": True, "data": []}
        cls.location = "/redirect-target"

        class Handler(BaseHTTPRequestHandler):
            def do_GET(self):
                cls.requests.append((self.path, self.headers.get("Authorization")))
                raw = cls.payload if isinstance(cls.payload, bytes) else json.dumps(cls.payload).encode()
                self.send_response(cls.status)
                self.send_header("Content-Type", "application/json")
                if 300 <= cls.status < 400:
                    self.send_header("Location", cls.location)
                self.send_header("Content-Length", str(len(raw)))
                self.end_headers()
                self.wfile.write(raw)

            def log_message(self, *args):
                pass

        cls.server = HTTPServer(("127.0.0.1", 0), Handler)
        cls.thread = threading.Thread(target=cls.server.serve_forever, daemon=True)
        cls.thread.start()
        cls.base_url = "http://127.0.0.1:{}".format(cls.server.server_port)

    @classmethod
    def tearDownClass(cls):
        cls.server.shutdown()
        cls.server.server_close()
        cls.thread.join()

    def setUp(self):
        type(self).requests = []
        type(self).status = 200
        type(self).payload = {"success": True, "data": []}

    def test_time_boundaries_and_range_limits(self):
        self.assertEqual(probe.resolve_time_range(now=1793116850), (1793113200, 1793116799))
        self.assertEqual(probe.resolve_time_range(start_date="2026-10-27", end_date="2026-10-27"),
                         (1793030400, 1793116799))
        for kwargs in ({"hours": 0}, {"hours": 169}, {"start_date": "2026-10-27"},
                       {"hours": 1, "start_date": "2026-10-27", "end_date": "2026-10-27"},
                       {"start_date": "2026-10-28", "end_date": "2026-10-27"},
                       {"start_date": "2026-10-01", "end_date": "2026-10-08"}):
            with self.subTest(kwargs=kwargs), self.assertRaises(probe.ProbeError):
                probe.resolve_time_range(**kwargs)

    def test_url_security(self):
        self.assertEqual(probe.build_statistics_url("https://example.com/", 10, 20),
                         "https://example.com/api/data/?start_timestamp=10&end_timestamp=20")
        for url in ("http://example.com", "https://name:password@example.com",
                    "https://example.com/?token=x", "https://example.com/#secret",
                    "https://example.com:99999", "https://example.com/api/data/", "https://exa\nmple.com"):
            with self.subTest(url=url), self.assertRaises(probe.ProbeError):
                probe.build_statistics_url(url, 10, 20)

    def test_real_http_request_and_exact_large_totals(self):
        type(self).payload = {"success": True, "data": [
            {"count": 10, "token_used": 2 ** 53 + 1}, {"count": 5, "token_used": 8},
        ]}
        url = probe.build_statistics_url(self.base_url, 1793030400, 1793116799)
        result = probe.fetch_statistics(url, "nap_fake_test_only", no_proxy=True)
        self.assertEqual((result["total_calls"], result["total_tokens"], result["grouped_rows"]),
                         (15, 2 ** 53 + 9, 2))
        self.assertEqual(self.requests, [("/api/data/?start_timestamp=1793030400&end_timestamp=1793116799",
                                          "Bearer nap_fake_test_only")])

    def test_empty_and_null_are_zero(self):
        for rows in ([], None):
            type(self).payload = {"success": True, "data": rows}
            result = probe.fetch_statistics(self.base_url, "nap_fake", no_proxy=True)
            self.assertEqual((result["total_calls"], result["total_tokens"]), (0, 0))

    def test_failures_are_not_zero_or_secret_echoes(self):
        cases = [(401, {"message": "nap_fake_secret"}), (403, {}), (429, {}), (504, {}),
                 (200, {"success": False, "message": "nap_fake_secret"}), (200, b"<html>login</html>"),
                 (200, {"success": True}), (200, {"success": True, "data": {}}),
                 (200, {"success": True, "data": [{"count": True, "token_used": 2}]}),
                 (200, {"success": True, "data": [{"count": 1, "token_used": -1}]}),
                 (200, {"success": True, "data": [{"count": 1, "token_used": "2"}]})]
        for status, payload in cases:
            with self.subTest(status=status, payload=payload):
                type(self).status, type(self).payload = status, payload
                previous = len(self.requests)
                with self.assertRaises(probe.ProbeError) as caught:
                    probe.fetch_statistics(self.base_url, "nap_fake_secret", no_proxy=True)
                self.assertNotIn("nap_fake_secret", str(caught.exception))
                self.assertEqual(len(self.requests), previous + 1)

    def test_redirect_never_receives_authorization(self):
        type(self).status = 302
        type(self).location = self.base_url + "/redirect-target"
        with self.assertRaisesRegex(probe.ProbeError, "拒绝重定向"):
            probe.fetch_statistics(self.base_url, "nap_fake", no_proxy=True)
        self.assertEqual(len(self.requests), 1)

    def test_response_size_limit(self):
        type(self).payload = b" " * 129
        with patch.object(probe, "MAX_RESPONSE_BYTES", 128), self.assertRaisesRegex(probe.ProbeError, "响应超过"):
            probe.fetch_statistics(self.base_url, "nap_fake", no_proxy=True)

    def test_timeout_and_tls_failure_stop_without_retry(self):
        cases = [
            (TimeoutError(), "超时"),
            (URLError(TimeoutError()), "超时"),
            (URLError(probe.ssl.SSLCertVerificationError("fake certificate failure")), "证书校验失败"),
            (URLError("fake DNS failure"), "无法连接"),
        ]
        for error, message in cases:
            with self.subTest(error=type(error).__name__), patch.object(probe, "build_opener") as factory:
                factory.return_value.open.side_effect = error
                with self.assertRaisesRegex(probe.ProbeError, message):
                    probe.fetch_statistics("https://example.com/api/data/", "nap_fake", no_proxy=True)
                factory.return_value.open.assert_called_once()
                https_handler = next(handler for handler in factory.call_args.args
                                     if isinstance(handler, probe.HTTPSHandler))
                self.assertTrue(https_handler._context.check_hostname)
                self.assertEqual(https_handler._context.verify_mode, probe.ssl.CERT_REQUIRED)

    def test_invalid_input_and_insecure_prompt_send_no_request(self):
        for token, timeout in (("", 30), ("Bearer nap_fake", 30), ("nap_fake\r\n", 30),
                               ("nap_fake", 0), ("nap_fake", 301)):
            with self.subTest(timeout=timeout), self.assertRaises(probe.ProbeError):
                probe.fetch_statistics(self.base_url, token, timeout, no_proxy=True)
        output, errors = io.StringIO(), io.StringIO()
        with patch.dict("os.environ", {"NEW_API_PAT": ""}), \
                patch.object(probe.getpass, "getpass", side_effect=probe.getpass.GetPassWarning()), \
                contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors):
            code = probe.main(["--base-url", self.base_url, "--no-proxy"])
        self.assertEqual(code, 1)
        self.assertIn("无法安全输入令牌", errors.getvalue())
        self.assertEqual(self.requests, [])

    def test_cli_outputs_summary_without_token_or_prompt(self):
        output, errors = io.StringIO(), io.StringIO()
        with patch.dict("os.environ", {"NEW_API_PAT": "nap_fake_secret"}), \
                patch.object(probe.getpass, "getpass", side_effect=AssertionError("不应提示输入")), \
                contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors):
            code = probe.main(["--base-url", self.base_url, "--no-proxy", "--hours", "1"])
        self.assertEqual(code, 0)
        self.assertTrue(json.loads(output.getvalue())["success"])
        self.assertNotIn("nap_fake_secret", output.getvalue() + errors.getvalue())

    def test_cli_failure_exits_nonzero_without_false_totals(self):
        type(self).status = 403
        output, errors = io.StringIO(), io.StringIO()
        with patch.dict("os.environ", {"NEW_API_PAT": "nap_fake_secret"}), \
                contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors):
            code = probe.main(["--base-url", self.base_url, "--no-proxy"])
        self.assertEqual(code, 1)
        self.assertEqual(output.getvalue(), "")
        self.assertIn("403", errors.getvalue())
        self.assertNotIn("total_calls", errors.getvalue())
        self.assertNotIn("nap_fake_secret", errors.getvalue())

    def test_two_hour_buckets_follow_beijing_days_and_sum_models(self):
        start, end = probe.resolve_time_range(start_date="2026-10-30", end_date="2026-11-05")
        rows = [
            {"created_at": end - 3599, "count": 5, "token_used": 50005},
            {"created_at": start, "count": 1, "token_used": 10001, "model_name": "first"},
            {"created_at": start + 3600, "count": 2, "token_used": 20002, "model_name": "second"},
            {"created_at": start + 7200, "count": 3, "token_used": 30003},
            {"created_at": start + 86400, "count": 4, "token_used": 40004},
        ]
        weekly, daily = probe.build_two_hour_report(rows, start, end)
        self.assertEqual((len(weekly), len(daily)), (12, 84))
        self.assertEqual((weekly[0]["total_calls"], weekly[0]["total_tokens"]), (7, 70007))
        self.assertEqual((weekly[1]["total_calls"], weekly[1]["total_tokens"]), (3, 30003))
        self.assertEqual((weekly[11]["period"], weekly[11]["total_calls"]), ("22:00-24:00", 5))
        self.assertEqual((daily[0]["date"], daily[-1]["date"]), ("2026-10-30", "2026-11-05"))
        self.assertEqual((daily[0]["total_calls"], daily[12]["total_calls"]), (3, 4))
        for buckets in (weekly, daily):
            self.assertEqual(sum(row["total_calls"] for row in buckets), 15)
            self.assertEqual(sum(row["total_tokens"] for row in buckets), 150015)
        empty_weekly, empty_daily = probe.build_two_hour_report([], start, end)
        self.assertTrue(all(row["total_calls"] == row["total_tokens"] == row["grouped_rows"] == 0
                            for row in empty_weekly + empty_daily))

    def test_export_rejects_invalid_hour_buckets_and_ranges(self):
        start, end = probe.resolve_time_range(start_date="2026-10-30", end_date="2026-11-05")
        for timestamp in (None, True, str(start), start - 3600, end + 1, start + 1):
            with self.subTest(timestamp=timestamp), self.assertRaises(probe.ProbeError):
                probe.build_two_hour_report(
                    [{"created_at": timestamp, "count": 1, "token_used": 2}], start, end)
        for field, value in (("count", -1), ("count", True), ("token_used", "10")):
            row = {"created_at": start, "count": 1, "token_used": 2, field: value}
            with self.subTest(field=field, value=value), self.assertRaises(probe.ProbeError):
                probe.build_two_hour_report([row], start, end)
        for left, right in ((start + 3600, end), (start, end - 1), (start, end + 86400), (end, start)):
            with self.subTest(start=left, end=right), self.assertRaises(probe.ProbeError):
                probe.build_two_hour_report([], left, right)

    def test_cli_exports_exact_values_without_latency_or_credentials(self):
        start, end = probe.resolve_time_range(start_date="2000-10-30", end_date="2000-11-05")
        tokens = 2 ** 53 + 1
        type(self).payload = {"success": True, "data": [
            {"created_at": start, "count": 10, "token_used": tokens,
             "model_name": "=never_export_raw_model", "other": "nap_fake_secret"},
            {"created_at": end - 3599, "count": 3, "token_used": 10000},
        ]}
        output, errors = io.StringIO(), io.StringIO()
        with tempfile.TemporaryDirectory() as root:
            directory = Path(root) / "report"
            with patch.dict("os.environ", {"NEW_API_PAT": "nap_fake_secret"}), \
                    contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors):
                code = probe.main(["--base-url", self.base_url, "--no-proxy",
                                   "--start-date", "2000-10-30", "--end-date", "2000-11-05",
                                   "--export-dir", str(directory)])
            self.assertEqual(code, 0, errors.getvalue())
            summary = json.loads(output.getvalue())
            self.assertEqual(summary["total_calls"], 13)
            self.assertEqual(summary["total_tokens"], tokens + 10000)
            self.assertEqual(len(self.requests), 1)
            self.assertEqual(self.requests[0][0], "/api/data/?start_timestamp={}&end_timestamp={}".format(start, end))
            self.assertNotIn("rows", summary)
            self.assertEqual(len(summary["exported_files"]), 3)
            with (directory / "时段汇总.csv").open(encoding="utf-8-sig", newline="") as source:
                weekly = list(csv.DictReader(source))
            with (directory / "每日明细.csv").open(encoding="utf-8-sig", newline="") as source:
                daily = list(csv.DictReader(source))
            self.assertEqual((len(weekly), len(daily)), (13, 85))
            self.assertEqual(weekly[0]["Token使用量（万Token）"], "900719925474.0993")
            self.assertEqual(weekly[-1]["Token使用量（万Token）"], "900719925475.0993")
            self.assertEqual(weekly[-1]["接口调用次数"], "13")
            self.assertEqual(sum(int(row["接口调用次数"]) for row in weekly[:-1]), 13)
            self.assertEqual(sum(int(row["接口调用次数"]) for row in daily[:-1]), 13)
            self.assertTrue(all(row["平均响应时间(ms)"] == "" for row in weekly + daily))
            self.assertIn("无聚合记录", weekly[1]["备注"])
            metadata = json.loads((directory / "统计说明.json").read_text(encoding="utf-8"))
            self.assertEqual(metadata["start_date"], "2000-10-30")
            self.assertEqual(metadata["end_date"], "2000-11-05")
            self.assertEqual(metadata["data_source"], "quota_data")
            self.assertIsNone(metadata["avg_response_time_ms"])
            all_text = output.getvalue() + errors.getvalue()
            for path in directory.iterdir():
                all_text += path.read_text(encoding="utf-8-sig")
            self.assertNotIn("nap_fake_secret", all_text)
            self.assertNotIn("never_export_raw_model", all_text)

    def test_failed_or_invalid_responses_never_create_exports(self):
        for status, payload in ((403, {}), (200, {"success": True, "data": [
                {"count": 1, "token_used": 2}]})):
            with self.subTest(status=status), tempfile.TemporaryDirectory() as root:
                type(self).status, type(self).payload = status, payload
                directory = Path(root) / "report"
                output, errors = io.StringIO(), io.StringIO()
                with patch.dict("os.environ", {"NEW_API_PAT": "nap_fake_secret"}), \
                        contextlib.redirect_stdout(output), contextlib.redirect_stderr(errors):
                    code = probe.main(["--base-url", self.base_url, "--no-proxy",
                                       "--start-date", "2000-10-30", "--end-date", "2000-11-05",
                                       "--export-dir", str(directory)])
                self.assertEqual(code, 1)
                self.assertEqual(output.getvalue(), "")
                self.assertFalse(directory.exists())

    def test_export_requires_completed_dates_and_preserves_existing_output(self):
        with tempfile.TemporaryDirectory() as root:
            sentinel = Path(root) / "keep.txt"
            sentinel.write_text("previous report", encoding="utf-8")
            for dates in ([], ["--start-date", "2099-10-30", "--end-date", "2099-11-05"],
                          ["--start-date", "2000-10-30", "--end-date", "2000-11-05"]):
                output, errors = io.StringIO(), io.StringIO()
                with self.subTest(dates=dates), contextlib.redirect_stdout(output), \
                        contextlib.redirect_stderr(errors):
                    code = probe.main(["--base-url", self.base_url, "--export-dir", root] + dates)
                self.assertEqual(code, 1)
                self.assertEqual(output.getvalue(), "")
            self.assertEqual(sentinel.read_text(encoding="utf-8"), "previous report")
            self.assertEqual(self.requests, [])

    def test_partial_export_write_failure_cleans_up_new_files(self):
        start, end = probe.resolve_time_range(start_date="2000-10-30", end_date="2000-11-05")
        original_open = Path.open

        def fail_daily_file(path, *args, **kwargs):
            if path.name == "每日明细.csv":
                raise OSError("simulated full disk")
            return original_open(path, *args, **kwargs)

        with tempfile.TemporaryDirectory() as root:
            directory = Path(root) / "report"
            with patch.object(Path, "open", fail_daily_file), self.assertRaises(probe.ProbeError):
                probe.export_statistics(directory, {"total_calls": 0, "total_tokens": 0}, [],
                                        start, end, "https://example.com/api/data/")
            self.assertFalse(directory.exists())


if __name__ == "__main__":
    unittest.main()
