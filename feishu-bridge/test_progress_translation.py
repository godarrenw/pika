from contextlib import nullcontext
from io import BytesIO
import json
import threading
import unittest
from unittest.mock import patch
from urllib.request import ProxyHandler

import deepseek_client
import progress_translation
from windows import NoRedirect


class ProgressTranslationTest(unittest.TestCase):
    def test_local_request_preserves_structure_and_unwraps_markdown(self):
        text = (
            "1. [ ] Verify `bridge.py` and SQLite WAL in Card 2.0\n"
            "2. [x] Read /tmp/reports/notes.md from https://example.com/test\n"
            "- Run git diff --check with Gemini 4 Hydrogen"
        )

        def request(req, *, timeout):
            self.assertEqual(req.full_url, "http://127.0.0.1:3425/v1/chat/completions")
            self.assertEqual(timeout, 3.0)
            payload = json.loads(req.data)
            self.assertEqual(payload["model"], "deepseek/deepseek-flash")
            protected = payload["messages"][1]["content"]
            for literal in (
                "`bridge.py`",
                "SQLite WAL",
                "Card 2.0",
                "/tmp/reports/notes.md",
                "https://example.com/test",
                "git diff --check",
                "Gemini 4 Hydrogen",
            ):
                self.assertNotIn(literal, protected)
            translated = (
                protected.replace("Verify", "核对")
                .replace(" and ", " 和 ")
                .replace(" in ", " 在 ")
                .replace("Read", "读取")
                .replace(" from ", " 来源 ")
                .replace("Run", "运行")
                .replace(" with ", " 使用 ")
            )
            output = {"choices": [{"message": {"content": f"```markdown\n{translated}\n```"}}]}
            return nullcontext(BytesIO(json.dumps(output).encode()))

        url = deepseek_client.MAGPIE_URL
        cached = deepseek_client._http_opener(url, {})
        with patch.object(deepseek_client.urllib.request, "build_opener") as build:
            build.return_value.open.side_effect = request
            result = progress_translation.translate(text)
            self.assertEqual(progress_translation.translate(text), result)
            self.assertEqual(build.call_count, 2)
        self.assertIs(deepseek_client._http_opener(url, {}), cached)
        proxy, redirects = build.call_args.args
        self.assertIsInstance(proxy, ProxyHandler)
        self.assertEqual(proxy.proxies, {})
        self.assertIsInstance(redirects, NoRedirect)
        self.assertIn("1. [ ] 核对 `bridge.py` 和 SQLite WAL", result)
        self.assertIn("2. [x] 读取 /tmp/reports/notes.md", result)
        self.assertIn("- 运行 git diff --check 使用 Gemini 4 Hydrogen", result)

    def test_async_cache_deduplicates_and_bypasses_mixed_text(self):
        entered, release, ready = (threading.Event() for _ in range(3))
        cache = progress_translation.TranslationCache(ready.set)
        self.addCleanup(cache.executor.shutdown)
        self.addCleanup(release.set)
        source = "Verify the latest build"

        def translate(text):
            entered.set()
            self.assertTrue(release.wait(2))
            return "核对最新构建"

        with patch.object(progress_translation, "translate", side_effect=translate) as magpie:
            for text in (
                "核对最新构建",
                "核对测试和文档 with build metadata",
                "核对 `running command verify build output` /tmp/docs.md https://example.com",
            ):
                self.assertEqual(cache.display(text), text)
            self.assertEqual(cache.display(source), source)
            self.assertTrue(entered.wait(2))
            self.assertEqual(cache.display(source), source)
            release.set()
            self.assertTrue(ready.wait(2))
            self.assertEqual(cache.display(source), "核对最新构建")
            magpie.assert_called_once_with(source)

    def test_failure_returns_original_and_is_cached(self):
        done = threading.Event()
        cache = progress_translation.TranslationCache(done.set)
        self.addCleanup(cache.executor.shutdown)
        with patch.object(progress_translation.urllib.request, "build_opener") as build:
            build.return_value.open.side_effect = TimeoutError()
            source = "Check the latest milestone"
            self.assertEqual(cache.display(source), source)
            self.assertTrue(done.wait(2))
            self.assertEqual(cache.display(source), source)
            self.assertFalse(cache.waiting(source))
            build.return_value.open.assert_called_once()
