"""Exercise log safety, trace context, and failure paths with isolated state."""

import asyncio
from concurrent.futures import ThreadPoolExecutor
import errno
import json
import math
from pathlib import Path
import re
import tempfile
import threading
import unittest
from unittest.mock import patch
import warnings

if __package__:
    from . import pika_observability as obs
else:
    import pika_observability as obs


class ObservabilityTests(unittest.TestCase):
    def setUp(self):
        directory = tempfile.TemporaryDirectory()
        self.addCleanup(directory.cleanup)
        self.root = Path(directory.name)

    def logger(self, service="bridge", **kwargs):
        return obs.Observability(service, private_dir=self.root, **kwargs)

    def records(self, path):
        return [json.loads(line) for line in path.read_text().splitlines()]

    def test_record_schema_formatters_and_allowlisted_input(self):
        logger = self.logger()
        secret = "sk-fake0123456789abcdefghijkl"
        body = "private message text"
        record = logger.emit(
            "event.received",
            inputs={
                "token": secret,
                "message": body,
                "attachments": 2,
                "message_type": "text",
                "nested": {"password": body},
                "error_type": "token:secret",
                "bytes": float("nan"),
                "database": "bridge.sqlite",
                "elapsed_ms": 3.4,
            },
            event_id="evt-17",
            dispatch_id=secret,
            duration_ms=5,
        )
        self.assertRegex(record["ts"], r"^\d{4}-\d\d-\d\dT\d\d:\d\d:\d\d\.\d{3}Z$")
        self.assertRegex(record["src"], r"test_pika_observability\.py:\d+$")
        self.assertEqual(
            record["summary"],
            {"attachments": 2, "message_type": "text", "database": "bridge.sqlite", "elapsed_ms": 3.4},
        )
        self.assertEqual(record["event_id"], "evt-17")
        self.assertIsNone(record["dispatch_id"])
        self.assertEqual(self.records(logger.path), [record])
        for rendered in (obs.format_json(record), obs.format_human(record)):
            self.assertNotIn(secret, rendered)
            self.assertNotIn(body, rendered)
            self.assertIn("event.received", rendered)
        self.assertEqual(logger.emit(body, outcome=secret)["event"], "redacted")

    def test_nested_spans_use_monotonic_time_and_restore_context(self):
        logger = self.logger()
        with patch.object(obs.time, "monotonic_ns", side_effect=[0, 1_000_000, 6_000_000, 25_000_000]):
            with logger.span("outer", trace_id="trace-1", event_id="evt-17") as outer:
                with self.assertRaisesRegex(ValueError, "private body"):
                    with logger.span("inner"):
                        raise ValueError("private body")
        inner, outer_record = self.records(logger.path)
        self.assertEqual(
            (inner["trace_id"], inner["parent_span_id"], inner["event_id"]), ("trace-1", outer["span_id"], "evt-17")
        )
        self.assertEqual((inner["level"], inner["outcome"], inner["duration_ms"]), ("ERROR", "error", 5))
        self.assertEqual(outer_record["duration_ms"], 25)
        self.assertRegex(inner["src"], r"^test_pika_observability\.py:\d+$")
        self.assertIsNone(logger.emit("standalone")["trace_id"])
        self.assertNotIn("private body", logger.path.read_text())
        self.assertEqual(logger.histogram.snapshot()["5"], 1)

    def test_async_tasks_have_independent_trace_contexts(self):
        logger = self.logger()

        async def perform(trace_id):
            with logger.span("operation", trace_id=trace_id):
                await asyncio.sleep(0)
                return logger.emit("step")["trace_id"]

        async def work():
            return await asyncio.gather(perform("a"), perform("b"))

        self.assertEqual(asyncio.run(work()), ["a", "b"])

    def test_histogram_covers_bounds_and_infinity(self):
        histogram = obs.LatencyHistogram()
        for duration in (*obs.LATENCY_BUCKETS_MS, 30_001):
            histogram.observe(duration)
        self.assertEqual(
            list(histogram.snapshot().items()), list(zip(map(str, (*obs.LATENCY_BUCKETS_MS, "+Inf")), range(1, 14)))
        )
        with self.assertRaises(ValueError):
            histogram.observe(math.inf)

    def test_size_rotation_and_global_budget(self):
        logger = self.logger(max_log_bytes=700, total_log_bytes=2100)
        stale = self.root / "other.jsonl.3"
        stale.write_bytes(b"x" * 700)
        for i in range(12):
            logger.emit("step", inputs={"count": i})
        files = {path.name: info.st_size for path, info in obs.managed_logs(self.root)}
        self.assertEqual(set(files), {"bridge.jsonl", "bridge.jsonl.1", "bridge.jsonl.2"})
        self.assertLessEqual(sum(files.values()), 2100)
        self.assertLessEqual(max(files.values()), 700)
        self.assertEqual(self.records(logger.path)[-1]["summary"]["count"], 11)
        other = self.logger("sentinel", max_log_bytes=700, total_log_bytes=2100)
        for i in range(8):
            other.emit("step", inputs={"count": i})
        self.assertLessEqual(sum(info.st_size for _, info in obs.managed_logs(self.root)), 2100)
        self.assertEqual(self.records(other.path)[-1]["summary"]["count"], 7)

    def test_watchdog_rotates_without_managing_unrelated_jsonl_files(self):
        logger = self.logger("watchdog", max_log_bytes=700, total_log_bytes=2100)
        unmanaged = [self.root / name for name in ("deepseek_direct_usage.jsonl", "other.jsonl")]
        original = b'{"count":17}\n' * 200
        for path in unmanaged:
            path.write_bytes(original)

        for i in range(12):
            logger.emit("step", inputs={"count": i})

        archive = logger.path.with_name("watchdog.jsonl.1")
        self.assertTrue(self.records(archive))
        self.assertEqual(self.records(logger.path)[-1]["summary"]["count"], 11)
        managed = {path for path, _ in obs.managed_logs(self.root)}
        for path in unmanaged:
            self.assertNotIn(path, managed)
            self.assertEqual(path.read_bytes(), original)
            self.assertEqual(list(self.root.glob(path.name + ".*")), [])

    def test_concurrent_writers_serialize_append_and_rotation(self):
        def emit(i):
            self.logger(max_log_bytes=6000).emit("step", inputs={"count": i})

        with ThreadPoolExecutor(max_workers=4) as pool:
            list(pool.map(emit, range(40)))
        logs = list(obs.managed_logs(self.root))
        self.assertEqual(len(logs), 3)
        records = [record for path, _ in logs for record in self.records(path)]
        self.assertCountEqual([record["summary"]["count"] for record in records], range(40))

    def test_enospc_fallback_is_bounded_and_append_recovers(self):
        logger = self.logger(fallback_records=2)
        with patch.object(obs.os, "write", side_effect=OSError(errno.ENOSPC, "disk full")):
            for i in range(8):
                logger.emit("step", inputs={"count": i, "body": "private body"})
        self.assertEqual([json.loads(line)["summary"] for line in logger.fallback], [{"count": 6}, {"count": 7}])
        self.assertEqual(logger.path.stat().st_size, 0)
        logger.emit("recovered")
        self.assertEqual(self.records(logger.path)[0]["event"], "recovered")

    def test_lock_contention_falls_back_without_touching_the_active_log(self):
        logger = self.logger()
        with patch.object(obs, "LOCK_WAIT_SECONDS", 0), obs.log_lock(self.root):
            logger.emit("while_locked")
        self.assertFalse(logger.path.exists())
        self.assertEqual(json.loads(logger.fallback[0])["event"], "while_locked")
        logger.emit("after_unlock")
        self.assertEqual(self.records(logger.path)[0]["event"], "after_unlock")

    def test_active_legacy_logs_count_towards_the_append_budget(self):
        logger = self.logger(total_log_bytes=1024)
        legacy = self.root / "watchdog.log"
        legacy.write_bytes(b"x" * 950)
        logger.emit("over_budget")
        self.assertFalse(logger.path.exists())
        self.assertEqual(len(logger.fallback), 1)
        self.assertEqual(legacy.stat().st_size, 950)

    def test_append_at_64_mib_preserves_usage_archive(self):
        ledger = self.root / "deepseek_direct_usage.jsonl"
        archive = ledger.with_name(ledger.name + ".3")
        ledger.write_bytes(b'{"tokens":17}\n')
        archive.write_bytes(b'{"tokens":9}\n')
        with (self.root / "sentinel.jsonl").open("wb") as log:
            log.truncate(64 * 1024 * 1024)
        logger = self.logger()
        logger.emit("over_budget")
        self.assertEqual(len(logger.fallback), 1)
        self.assertFalse(logger.path.exists())
        self.assertEqual(ledger.read_bytes(), b'{"tokens":17}\n')
        self.assertEqual(archive.read_bytes(), b'{"tokens":9}\n')

    def test_short_write_rolls_back_partial_json_and_does_not_follow_symlinks(self):
        logger = self.logger()
        logger.emit("before")
        before = logger.path.read_bytes()
        write = obs.os.write
        with patch.object(obs.os, "write", side_effect=lambda fd, data: write(fd, data[:20])):
            logger.emit("partial")
        self.assertEqual(logger.path.read_bytes(), before)
        self.assertEqual(len(logger.fallback), 1)
        alias = self.logger("sentinel", max_log_bytes=512)
        alias.path.symlink_to(logger.path)
        alias.emit("should_fallback")
        self.assertTrue(alias.path.is_symlink())
        self.assertEqual(logger.path.read_bytes(), before)
        self.assertEqual(len(alias.fallback), 1)

    def test_thread_and_asyncio_hooks_are_restorable_and_omit_exception_messages(self):
        logger = self.logger()
        loop = asyncio.new_event_loop()
        self.addCleanup(loop.close)
        previous = threading.excepthook
        previous_loop = loop.get_exception_handler()
        restore = obs.install_exception_hooks(logger, loop=loop)
        self.addCleanup(restore)

        def fail():
            raise RuntimeError("private thread error")

        thread = threading.Thread(target=fail)
        thread.start()
        thread.join(timeout=2)
        self.assertFalse(thread.is_alive())
        loop.call_exception_handler({"exception": ValueError("private task error"), "message": "also private"})
        restore()
        self.assertIs(threading.excepthook, previous)
        self.assertIs(loop.get_exception_handler(), previous_loop)
        records = self.records(logger.path)
        self.assertEqual([item["event"] for item in records], ["thread.exception", "asyncio.exception"])
        self.assertEqual([item["summary"]["error_type"] for item in records], ["RuntimeError", "ValueError"])
        self.assertNotRegex(logger.path.read_text(), re.compile(r"private|Traceback"))

    def test_warning_dedup_is_limited_to_target_warning_and_sdk_path(self):
        target = "pkg_resources is deprecated as an API"
        seen = []
        with patch.object(warnings, "showwarning", side_effect=lambda *args: seen.append(args[:4])):
            restore = obs.install_lark_warning_deduplicator()
            try:
                warnings.showwarning(target, UserWarning, "/deps/lark_oapi/ws/client.py", 8)
                warnings.showwarning(target, UserWarning, "/deps/lark_oapi/another.py", 12)
                warnings.showwarning(target, UserWarning, "/deps/another_module.py", 8)
                warnings.showwarning("another warning", UserWarning, "/deps/lark_oapi/ws/client.py", 7)
                warnings.showwarning("another warning", UserWarning, "/deps/lark_oapi/ws/client.py", 7)
            finally:
                restore()
        self.assertEqual([item[0] for item in seen], [target, target, "another warning", "another warning"])

    def test_span_records_error_type_and_bound_context_without_leaking_body(self):
        logger = self.logger()

        class AnnotatedError(RuntimeError):
            def __init__(self, msg):
                super().__init__(msg)
                self.diagnostic = "http_502"
                self.status_code = 502

        with self.assertRaises(AnnotatedError):
            with logger.span("message", trace_id="trace-err-1"):
                obs.bind_context(message_id="om_123", ticket="t_abc")
                raise AnnotatedError("secret user text sk-fake0123456789abcdefghijkl")

        record = self.records(logger.path)[0]
        self.assertEqual(record["level"], "ERROR")
        self.assertEqual(record["outcome"], "error")
        self.assertEqual(record["trace_id"], "trace-err-1")
        self.assertEqual(record["message_id"], "om_123")
        self.assertEqual(record["ticket"], "t_abc")
        self.assertEqual(
            record["summary"],
            {"status_code": 502, "error_type": "AnnotatedError", "diagnostic": "http_502"},
        )
        raw = logger.path.read_text()
        self.assertNotIn("secret user text", raw)
        self.assertNotIn("sk-fake", raw)
        self.assertIsNone(obs.current_trace_id())

    def test_span_normalizes_transport_diagnostic_codes_without_relaxing_label_redaction(self):
        logger = self.logger()

        class TransportError(RuntimeError):
            def __init__(self, diagnostic):
                super().__init__("transport failed")
                self.diagnostic = diagnostic

        for raw_diag, expected_diag in (
            ("code=12345", "code:12345"),
            ("http=429", "http:429"),
            ("invalid_receipt:http=502", "invalid_receipt:http:502"),
            ("token=secret_value", None),
            ("code=abc", None),
        ):
            with self.subTest(diagnostic=raw_diag):
                with self.assertRaises(TransportError):
                    with logger.span("progress.card"):
                        raise TransportError(raw_diag)

        records = self.records(logger.path)
        self.assertEqual(
            [record["summary"].get("diagnostic") for record in records],
            ["code:12345", "http:429", "invalid_receipt:http:502", None, None],
        )

    def test_ticket_trace_cache_propagates_across_threads(self):
        logger = self.logger("bridge-progress")
        obs.remember_ticket_trace("t_cross_thread", "trace-cross-99")

        def worker():
            return logger.emit("progress.card.state", ticket="t_cross_thread", outcome="finished")

        with ThreadPoolExecutor(max_workers=1) as pool:
            record = pool.submit(worker).result(timeout=2)
        self.assertEqual(record["trace_id"], "trace-cross-99")


if __name__ == "__main__":
    unittest.main()
