"""Offline unit tests for gemini_decision client and backend routing."""

from __future__ import annotations

import base64
import http.client
import io
import json
import os
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch
import urllib.error
import urllib.request

if __package__:
    from . import event_watcher, gemini_decision, jev_client
else:
    import event_watcher
    import gemini_decision
    import jev_client


class GeminiDecisionTests(unittest.TestCase):
    def setUp(self):
        self.temp = tempfile.TemporaryDirectory()
        self.addCleanup(self.temp.cleanup)
        self.root = Path(self.temp.name)
        env_patcher = patch.dict(
            os.environ,
            {
                "PIKA_GEMINI_DECISION_URL": "",
                "PIKA_GEMINI_DECISION_MODEL": "",
            },
        )
        env_patcher.start()
        self.addCleanup(env_patcher.stop)

    def _providers_file(self, payload: dict) -> Path:
        path = self.root / "providers.json"
        path.write_text(json.dumps(payload), encoding="utf-8")
        return path

    def test_key_resolution_priority_and_disabled_skipping(self):
        providers_path = self._providers_file(
            {
                "providers": [
                    {"id": "google", "off": True, "key": "disabled-google-key"},
                    {
                        "id": "custom-g",
                        "decide": "https://generativelanguage.googleapis.com/v1beta",
                        "key": "",
                        "keys": [{"name": "off", "off": True, "key": "off-subkey"}, {"name": "ok", "key": "sub-key-1"}],
                    },
                ]
            }
        )
        with patch.dict(os.environ, {"GEMINI_API_KEY": "env-key-1", "PIKA_MAGPIE_PROVIDERS_FILE": str(providers_path)}):
            self.assertEqual(gemini_decision.resolve_google_api_key(), "env-key-1")

        with patch.dict(os.environ, {"GEMINI_API_KEY": "", "PIKA_MAGPIE_PROVIDERS_FILE": str(providers_path)}):
            self.assertEqual(gemini_decision.resolve_google_api_key(), "sub-key-1")

        primary_path = self._providers_file(
            {"providers": [{"id": "google", "key": "primary-key", "keys": [{"key": "backup"}]}]}
        )
        with patch.dict(os.environ, {"GEMINI_API_KEY": "", "PIKA_MAGPIE_PROVIDERS_FILE": str(primary_path)}):
            self.assertEqual(gemini_decision.resolve_google_api_key(), "primary-key")

        missing_path = self.root / "missing.json"
        with patch.dict(os.environ, {"GEMINI_API_KEY": "", "PIKA_MAGPIE_PROVIDERS_FILE": str(missing_path)}):
            self.assertIsNone(gemini_decision.resolve_google_api_key())

        broken_path = self.root / "broken.json"
        broken_path.write_text("{not-json", encoding="utf-8")
        with patch.dict(os.environ, {"GEMINI_API_KEY": "", "PIKA_MAGPIE_PROVIDERS_FILE": str(broken_path)}):
            self.assertIsNone(gemini_decision.resolve_google_api_key())

    def test_proxy_resolution_variants(self):
        with patch.dict(os.environ, {}, clear=False):
            os.environ.pop("PIKA_GOOGLE_PROXY", None)
            self.assertEqual(gemini_decision.resolve_google_proxy(), gemini_decision.DEFAULT_GOOGLE_PROXY)
        for direct_val in ("", "   ", "direct", "none", "OFF", "0"):
            with patch.dict(os.environ, {"PIKA_GOOGLE_PROXY": direct_val}):
                self.assertIsNone(gemini_decision.resolve_google_proxy(), msg=direct_val)
        with patch.dict(os.environ, {"PIKA_GOOGLE_PROXY": "http://127.0.0.1:7890"}):
            self.assertEqual(gemini_decision.resolve_google_proxy(), "http://127.0.0.1:7890")

    def test_sanitize_questions_strips_levels_and_unsupported_types(self):
        cleaned = gemini_decision.sanitize_questions_for_gemini(
            {
                "q_noul": {"type": "noul", "instructions": "yes or no", "levels": ["a", "b"], "criteria": {"x": "y"}},
                "q_choice": {
                    "type": "choice",
                    "instructions": "pick",
                    "levels": ["bad"],
                    "criteria": {"a": "opt a", "b": "opt b"},
                },
                "q_score": {"type": "score", "instructions": "rate", "criteria": ["low", "high"], "extra": 1},
                "q_bad_score": {"type": "score", "instructions": "too few", "criteria": ["only_one"]},
                "q_box": {"type": "box", "instructions": "find box"},
                "q_empty_choice": {"type": "choice", "instructions": "empty", "criteria": {}},
            }
        )
        self.assertEqual(
            cleaned,
            {
                "q_noul": {"type": "noul", "instructions": "yes or no"},
                "q_choice": {"type": "choice", "instructions": "pick", "criteria": {"a": "opt a", "b": "opt b"}},
                "q_score": {"type": "score", "instructions": "rate", "criteria": ["low", "high"]},
            },
        )

    def test_build_decision_input_text_and_multimodal_variants(self):
        state = {"sender": "同事", "text": "看附件"}
        plain = gemini_decision.build_decision_input(state)
        self.assertIsInstance(plain, str)
        self.assertEqual(json.loads(plain), state)

        img_path = self.root / "pic.png"
        img_bytes = b"\x89PNG\r\n\x1a\npayload"
        img_path.write_bytes(img_bytes)

        pdf_path = self.root / "doc.pdf"
        pdf_bytes = b"%PDF-1.4\n%%EOF\n"
        pdf_path.write_bytes(pdf_bytes)

        audio_path = self.root / "clip.wav"
        audio_bytes = b"RIFF0000WAVEfmt "
        audio_path.write_bytes(audio_bytes)

        diags = []
        parts = gemini_decision.build_decision_input(
            state,
            [
                img_path,
                str(pdf_path),
                {"path": str(audio_path)},
                {"inline_data": {"mime_type": "image/jpeg", "data": b"jpeg-raw"}},
                {
                    "file_data": {
                        "file_uri": "https://generativelanguage.googleapis.com/v1beta/files/123",
                        "mime_type": "video/mp4",
                    }
                },
                self.root / "does-not-exist.png",
                {"data": b"abc", "mime_type": "application/x-unknown"},
            ],
            diagnostic_fn=lambda ev, **kw: diags.append((ev, kw.get("error_type"))),
        )
        self.assertIsInstance(parts, list)
        self.assertEqual(parts[0], {"type": "text", "text": json.dumps(state, ensure_ascii=False)})
        self.assertEqual(
            parts[1], {"type": "image", "data": base64.b64encode(img_bytes).decode("ascii"), "mime_type": "image/png"}
        )
        self.assertEqual(
            parts[2],
            {"type": "document", "data": base64.b64encode(pdf_bytes).decode("ascii"), "mime_type": "application/pdf"},
        )
        self.assertEqual(
            parts[3], {"type": "audio", "data": base64.b64encode(audio_bytes).decode("ascii"), "mime_type": "audio/wav"}
        )
        self.assertEqual(
            parts[4],
            {"type": "image", "data": base64.b64encode(b"jpeg-raw").decode("ascii"), "mime_type": "image/jpeg"},
        )
        self.assertEqual(
            parts[5],
            {
                "type": "video",
                "uri": "https://generativelanguage.googleapis.com/v1beta/files/123",
                "mime_type": "video/mp4",
            },
        )
        self.assertEqual(len(parts), 6)
        self.assertEqual(
            diags,
            [("gemini.media_skipped", "missing_file"), ("gemini.media_skipped", "unsupported_mime")],
        )

    def test_decide_gemini_proxy_headers_and_error_redaction(self):
        diags = []
        secret_key = "AIzaSyntheticSecretValueNeverLogged"
        with (
            patch.dict(os.environ, {"GEMINI_API_KEY": secret_key, "PIKA_GOOGLE_PROXY": "http://127.0.0.1:6152"}),
            patch.object(gemini_decision.urllib.request, "ProxyHandler") as proxy_handler,
            patch.object(gemini_decision.urllib.request, "build_opener") as build_opener,
        ):
            opener = build_opener.return_value
            opener.open.return_value = io.BytesIO(
                json.dumps({"answers": {"needs_owner_action": {"noul": 0.2}}}).encode("utf-8")
            )
            res = gemini_decision.decide_gemini(
                {"text": "hi"},
                {"needs_owner_action": {"type": "noul", "instructions": "act?", "levels": ["ignored"]}},
                diagnostic_fn=lambda ev, **kw: diags.append((ev, kw)),
            )
            self.assertEqual(res["backend"], "gemini")
            proxy_handler.assert_called_once_with({"http": "http://127.0.0.1:6152", "https": "http://127.0.0.1:6152"})
            req = opener.open.call_args.args[0]
            self.assertEqual(req.full_url, gemini_decision.GEMINI_DECISION_URL)
            self.assertEqual(req.get_header("X-goog-api-key"), secret_key)
            sent_body = json.loads(req.data.decode("utf-8"))
            self.assertEqual(sent_body["model"], gemini_decision.GEMINI_DECISION_MODEL)
            self.assertNotIn("levels", sent_body["questions"]["needs_owner_action"])

            err_body = io.BytesIO(b'{"error": "bad"}')
            opener.open.side_effect = urllib.error.HTTPError(
                gemini_decision.GEMINI_DECISION_URL, 429, "rate limit", {}, err_body
            )
            self.assertIsNone(
                gemini_decision.decide_gemini(
                    {"text": "hi"},
                    {"needs_owner_action": {"type": "noul", "instructions": "act?"}},
                    diagnostic_fn=lambda ev, **kw: diags.append((ev, kw)),
                )
            )
            self.assertTrue(err_body.closed)

        with (
            patch.dict(os.environ, {"GEMINI_API_KEY": secret_key, "PIKA_GOOGLE_PROXY": ""}),
            patch.object(gemini_decision.urllib.request, "ProxyHandler") as proxy_handler,
            patch.object(gemini_decision.urllib.request, "build_opener") as build_opener,
        ):
            build_opener.return_value.open.side_effect = TimeoutError("timeout")
            self.assertIsNone(
                gemini_decision.decide_gemini(
                    {"text": "hi"},
                    {"needs_owner_action": {"type": "noul", "instructions": "act?"}},
                    diagnostic_fn=lambda ev, **kw: diags.append((ev, kw)),
                )
            )
            proxy_handler.assert_called_once_with({})

        serialized = json.dumps(diags)
        self.assertNotIn(secret_key, serialized)
        self.assertEqual(diags[0], ("gemini.http", {"http_status": 429}))
        self.assertEqual(diags[1], ("gemini.error", {"error_type": "TimeoutError"}))

    def test_backend_routing_auto_fallback_gemini_only_and_jev_only(self):
        questions = gemini_decision.build_triage_questions()
        jev_resp = {
            "answers": {
                "needs_owner_action": {"noul": 0.1},
                "category": {"choice": "casual_ack", "confidence": 0.9},
            }
        }
        gemini_resp = {
            "backend": "gemini",
            "answers": {
                "needs_owner_action": {"noul": 0.15},
                "is_resolved_delivery": {"noul": 0.92},
                "category": {"choice": "resolved_delivery", "confidence": 0.94},
            },
        }

        # 1. auto mode uses Gemini when key present and forwards media_parts + model at the network boundary
        img_part = {"type": "image", "mime_type": "image/png", "data": base64.b64encode(b"png").decode("ascii")}
        sent_auto: list[tuple[str, dict]] = []

        def fake_auto_open(req, *, timeout):
            sent_auto.append((req.full_url, json.loads(req.data.decode("utf-8"))))
            if req.full_url == gemini_decision.GEMINI_DECISION_URL:
                return io.BytesIO(json.dumps(gemini_resp).encode("utf-8"))
            raise AssertionError(f"unexpected url: {req.full_url}")

        with (
            patch.dict(os.environ, {"PIKA_DECISION_BACKEND": "auto", "GEMINI_API_KEY": "fake-key"}),
            patch.object(urllib.request, "build_opener") as build_opener,
        ):
            build_opener.return_value.open.side_effect = fake_auto_open
            out = jev_client.decide(
                {"text": "ok"},
                questions,
                timeout=2.0,
                model="gemini-decision-custom",
                media_parts=[img_part],
            )
            self.assertEqual(out["backend"], "gemini")
            self.assertEqual(len(sent_auto), 1)
            sent_url, sent_payload = sent_auto[0]
            self.assertEqual(sent_url, gemini_decision.GEMINI_DECISION_URL)
            self.assertEqual(sent_payload["model"], "gemini-decision-custom")
            self.assertIsInstance(sent_payload["input"], list)
            self.assertEqual(sent_payload["input"][1]["type"], "image")

        # 2. auto mode falls back cleanly to Jev on Gemini failure without leaking or breaking _diagnostic
        stderr_buf = io.StringIO()
        seen_urls: list[str] = []
        seen_bodies: list[dict] = []

        def fake_open(req, *, timeout):
            seen_urls.append(req.full_url)
            seen_bodies.append(json.loads(req.data.decode("utf-8")))
            if req.full_url == gemini_decision.GEMINI_DECISION_URL:
                raise urllib.error.HTTPError(
                    gemini_decision.GEMINI_DECISION_URL, 503, "unavailable", {}, io.BytesIO(b"err")
                )
            if req.full_url == jev_client.SYSTEMONE_URL:
                return io.BytesIO(json.dumps(jev_resp).encode("utf-8"))
            raise AssertionError(f"unexpected url: {req.full_url}")

        with (
            patch.dict(os.environ, {"PIKA_DECISION_BACKEND": "auto", "GEMINI_API_KEY": "fake-key"}),
            patch.object(jev_client, "diagnostic_hook", event_watcher._diagnostic),
            patch.object(urllib.request, "build_opener") as build_opener,
            patch("sys.stderr", stderr_buf),
        ):
            build_opener.return_value.open.side_effect = fake_open
            out = jev_client.decide(
                {"text": "ok"},
                questions,
                timeout=2.0,
                model="gemini-decision-custom",
                media_parts=[img_part],
            )
            self.assertEqual(out, jev_resp)
            self.assertEqual(seen_urls, [gemini_decision.GEMINI_DECISION_URL, jev_client.SYSTEMONE_URL])
            self.assertEqual(seen_bodies[0]["model"], "gemini-decision-custom")
            self.assertIsInstance(seen_bodies[0]["input"], list)
            self.assertEqual(seen_bodies[0]["input"][1]["type"], "image")
            self.assertEqual(seen_bodies[1]["model"], jev_client.JEV_MODEL)

        # 3. auto mode goes straight to Jev when no key exists
        missing = self.root / "none.json"
        with (
            patch.dict(
                os.environ,
                {"PIKA_DECISION_BACKEND": "auto", "GEMINI_API_KEY": "", "PIKA_MAGPIE_PROVIDERS_FILE": str(missing)},
            ),
            patch.object(gemini_decision, "decide_gemini") as g_mock,
            patch.object(jev_client, "_decide_jev", return_value=jev_resp) as j_mock,
        ):
            out = jev_client.decide({"text": "ok"}, questions)
            self.assertEqual(out, jev_resp)
            g_mock.assert_not_called()
            j_mock.assert_called_once()

        # 4. gemini mode never falls back to Jev
        with (
            patch.dict(os.environ, {"PIKA_DECISION_BACKEND": "gemini", "GEMINI_API_KEY": "fake-key"}),
            patch.object(gemini_decision, "decide_gemini", return_value=None) as g_mock,
            patch.object(jev_client, "_decide_jev") as j_mock,
        ):
            self.assertIsNone(jev_client.decide({"text": "ok"}, questions))
            g_mock.assert_called_once()
            j_mock.assert_not_called()

        # 5. jev mode skips Gemini even when GEMINI_API_KEY is present
        with (
            patch.dict(os.environ, {"PIKA_DECISION_BACKEND": "jev", "GEMINI_API_KEY": "fake-key"}),
            patch.object(gemini_decision, "decide_gemini") as g_mock,
            patch.object(jev_client, "_decide_jev", return_value=jev_resp) as j_mock,
        ):
            self.assertEqual(jev_client.decide({"text": "ok"}, questions), jev_resp)
            g_mock.assert_not_called()
            j_mock.assert_called_once()

    def test_url_validation_redirect_guard_incomplete_read_and_short_timeout(self):
        questions = {"needs_owner_action": {"type": "noul", "instructions": "act?"}}

        # Reject non-HTTPS non-loopback and non-HTTP schemes without calling build_opener
        for bad_url in (
            "http://example.com/v1beta/decisions",
            "http://127.0.0.1%2eexample.com/decisions",
            "ftp://example.com/decisions",
            "file:///etc/passwd",
        ):
            with patch.object(gemini_decision.urllib.request, "build_opener") as build_opener:
                self.assertIsNone(
                    gemini_decision.decide_gemini({"text": "hi"}, questions, url=bad_url, api_key="secret")
                )
                build_opener.assert_not_called()

        # Allow loopback HTTP
        for good_url in (
            "http://127.0.0.1:8080/decisions",
            "http://localhost:8080/decisions",
            "http://[::1]:8080/decisions",
        ):
            with patch.object(gemini_decision.urllib.request, "build_opener") as build_opener:
                build_opener.return_value.open.return_value = io.BytesIO(
                    json.dumps({"answers": {"needs_owner_action": {"noul": 0.1}}}).encode("utf-8")
                )
                res = gemini_decision.decide_gemini({"text": "hi"}, questions, url=good_url, api_key="secret")
                self.assertEqual(res["backend"], "gemini")

        # Redirect handler blocks HTTPS -> HTTP downgrade and unsafe targets
        handler = gemini_decision._SafeRedirectHandler()
        https_req = urllib.request.Request("https://generativelanguage.googleapis.com/v1beta/decisions", method="POST")
        for redirect_url in ("http://example.com/leak", "http://127.0.0.1:8080/downgrade", "file:///etc/passwd"):
            fp = io.BytesIO(b"")
            with self.assertRaises(urllib.error.URLError):
                handler.redirect_request(https_req, fp, 307, "Temporary Redirect", {}, redirect_url)
            self.assertTrue(fp.closed)

        # IncompleteRead on resp.read() returns None so auto can fall back to Jev
        class BrokenResp:
            def __enter__(self):
                return self

            def __exit__(self, *args):
                return False

            def read(self):
                raise http.client.IncompleteRead(b"partial")

        diags: list[tuple[str, dict]] = []
        with patch.object(gemini_decision.urllib.request, "build_opener") as build_opener:
            build_opener.return_value.open.return_value = BrokenResp()
            self.assertIsNone(
                gemini_decision.decide_gemini(
                    {"text": "hi"},
                    questions,
                    api_key="secret",
                    diagnostic_fn=lambda ev, **kw: diags.append((ev, kw)),
                )
            )
        self.assertEqual(diags, [("gemini.error", {"error_type": "IncompleteRead"})])

        # Sub-1s timeout in auto mode reserves fallback budget for Jev
        clock = [100.0]
        timeouts: list[tuple[str, float]] = []

        def fake_gemini(state, q, *, timeout, **kwargs):
            timeouts.append(("gemini", timeout))
            clock[0] += timeout
            return None

        def fake_jev(state, q, *, timeout, **kwargs):
            timeouts.append(("jev", timeout))
            return {
                "answers": {
                    "needs_owner_action": {"noul": 0.1},
                    "category": {"choice": "casual_ack", "confidence": 0.9},
                }
            }

        with (
            patch.dict(os.environ, {"PIKA_DECISION_BACKEND": "auto", "GEMINI_API_KEY": "fake-key"}),
            patch.object(jev_client.time, "monotonic", side_effect=lambda: clock[0]),
            patch.object(gemini_decision, "decide_gemini", side_effect=fake_gemini),
            patch.object(jev_client, "_decide_jev", side_effect=fake_jev),
        ):
            out = jev_client.decide({"text": "ok"}, questions, timeout=0.5)
            self.assertIsNotNone(out)
            self.assertEqual(len(timeouts), 2)
            self.assertLess(timeouts[0][1], 0.5)
            self.assertGreater(timeouts[1][1], 0.0)


if __name__ == "__main__":
    unittest.main()
