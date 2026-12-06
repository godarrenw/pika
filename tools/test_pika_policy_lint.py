"""Check the policy rules with isolated repositories and verify the worktree baseline."""

import hashlib
from pathlib import Path
import tempfile
import unittest
from unittest.mock import patch

if __package__:
    from . import pika_policy_lint as lint
else:
    import pika_policy_lint as lint

ROOT = Path(__file__).resolve().parents[1]


class PikaPolicyLintTest(unittest.TestCase):
    def _make_repo(self, files: dict[str, str]) -> Path:
        directory = tempfile.TemporaryDirectory(prefix="pika-lint-")
        self.addCleanup(directory.cleanup)
        tmp = Path(directory.name)
        (tmp / "feishu-bridge").mkdir(parents=True, exist_ok=True)
        (tmp / "tools").mkdir(parents=True, exist_ok=True)
        (tmp / "feishu-bridge" / "feishu_card.py").write_text(
            "MAX_TITLE_CHARS = 16\n\ndef card_config():\n    return {'update_multi': True, 'width_mode': 'compact'}\n",
            encoding="utf-8",
        )
        for rel, content in files.items():
            target = tmp / rel
            target.parent.mkdir(parents=True, exist_ok=True)
            target.write_text(content, encoding="utf-8")
        return tmp

    def test_live_repo_passes_code_and_strict_docs(self):
        report = lint.run_lint(ROOT, strict_docs=True)
        self.assertTrue(report["ok"], f"Unexpected violations: {report['violations']}")

    def test_p01_pin_api_blocked_but_resume_pins_table_allowed(self):
        bad = self._make_repo({"feishu-bridge/bad.py": "URL = '/open-apis/im/v1/pins'\n"})
        self.assertEqual([v["rule"] for v in lint.run_lint(bad, strict_docs=False)["violations"]], ["P01"])

        good = self._make_repo({"feishu-bridge/good.py": "SQL = 'SELECT marker FROM resume_pins'\n"})
        self.assertTrue(lint.run_lint(good, strict_docs=False)["ok"])

    def test_p02_fast_tier_blocked_but_defensive_check_allowed(self):
        bad = self._make_repo({"feishu-bridge/bad.py": "opts = {'serviceTier': 'priority'}\n"})
        self.assertEqual([v["rule"] for v in lint.run_lint(bad, strict_docs=False)["violations"]], ["P02"])

        bad_cli = self._make_repo({"tools/bad.py": "import subprocess\nsubprocess.run(['orca', 'bot', '--fast'])\n"})
        self.assertEqual([v["rule"] for v in lint.run_lint(bad_cli, strict_docs=False)["violations"]], ["P02"])

        good = self._make_repo(
            {
                "feishu-bridge/good.py": "def ok(opts):\n    return 'serviceTier' not in opts and 'fastMode' not in opts\n"
            }
        )
        self.assertTrue(lint.run_lint(good, strict_docs=False)["ok"])

    def test_p03_loopback_requires_proxy_bypass(self):
        bad = self._make_repo(
            {"tools/bad.py": "import urllib.request\nU = 'http://127.0.0.1:8460/ask'\nurllib.request.urlopen(U)\n"}
        )
        self.assertEqual([v["rule"] for v in lint.run_lint(bad, strict_docs=False)["violations"]], ["P03"])

        bad_curl = self._make_repo(
            {"tools/bad_curl.py": "import subprocess\nsubprocess.run(['curl', 'http://127.0.0.1:3425/v1/models'])\n"}
        )
        self.assertEqual([v["rule"] for v in lint.run_lint(bad_curl, strict_docs=False)["violations"]], ["P03"])

        good = self._make_repo(
            {
                "tools/good.py": (
                    "import urllib.request\n"
                    "U = 'http://127.0.0.1:8460/ask'\n"
                    "urllib.request.build_opener(urllib.request.ProxyHandler({})).open(U)\n"
                )
            }
        )
        self.assertTrue(lint.run_lint(good, strict_docs=False)["ok"])

    def test_p04_sqlite_timeout_and_wal_enforced(self):
        bad = self._make_repo({"tools/bad.py": "import sqlite3\nsqlite3.connect('a.db')\n"})
        self.assertEqual([v["rule"] for v in lint.run_lint(bad, strict_docs=False)["violations"]], ["P04"])

        bad_pragma = self._make_repo({"tools/bad_p.py": "SQL = 'PRAGMA journal_mode=DELETE'\n"})
        self.assertEqual([v["rule"] for v in lint.run_lint(bad_pragma, strict_docs=False)["violations"]], ["P04"])

        good = self._make_repo(
            {
                "tools/good.py": (
                    "import sqlite3\n"
                    "sqlite3.connect(':memory:')\n"
                    "sqlite3.connect('a.db', timeout=5.0)\n"
                    "def ro(p):\n"
                    "    uri = p + '?mode=ro'\n"
                    "    return sqlite3.connect(uri, uri=True)\n"
                )
            }
        )
        self.assertTrue(lint.run_lint(good, strict_docs=False)["ok"])

    def test_p05_no_blocking_io_inside_begin_immediate(self):
        bad = self._make_repo(
            {
                "tools/bad.py": (
                    "import subprocess\n"
                    "def f(db):\n"
                    "    with db:\n"
                    "        db.execute('BEGIN IMMEDIATE')\n"
                    "        subprocess.run(['echo', 'hi'])\n"
                )
            }
        )
        self.assertEqual([v["rule"] for v in lint.run_lint(bad, strict_docs=False)["violations"]], ["P05"])

        good = self._make_repo(
            {
                "tools/good.py": (
                    "import subprocess\n"
                    "def f(db):\n"
                    "    with db:\n"
                    "        db.execute('BEGIN IMMEDIATE')\n"
                    "        db.execute('UPDATE t SET x=1')\n"
                    "        db.commit()\n"
                    "        subprocess.run(['echo', 'hi'])\n"
                )
            }
        )
        self.assertTrue(lint.run_lint(good, strict_docs=False)["ok"])

    def test_p06_card_2_0_invariants(self):
        bad = self._make_repo({"feishu-bridge/bad.py": "card = {'schema': '2.0', 'elements': []}\n"})
        rules = {v["rule"] for v in lint.run_lint(bad, strict_docs=False)["violations"]}
        self.assertEqual(rules, {"P06"})

        good = self._make_repo(
            {
                "feishu-bridge/good.py": "card = {'schema': '2.0', 'config': {'update_multi': True}, 'body': {'elements': []}}\n"
            }
        )
        self.assertTrue(lint.run_lint(good, strict_docs=False)["ok"])

    def test_p07_doc_drift_and_secrets_and_p08_budget(self):
        bad = self._make_repo(
            {
                "skills/pika-ops/SKILL.md": "复杂任务用 gemini-4-neon。Canary 需六项全过。\n",
                "tools/patrol-automation-prompt.txt": "发送到 Pika 收件箱。token=sk-1234567890abcdefghij1234\n",
            }
        )
        report = lint.run_lint(bad, strict_docs=True, max_prompt_bytes=20)
        rules = {v["rule"] for v in report["violations"]}
        self.assertEqual(rules, {"P07", "P08"})
        self.assertGreaterEqual(len(report["violations"]), 5)

    def test_p09_busy_timeout_must_precede_wal(self):
        bad = self._make_repo(
            {
                "tools/bad.py": (
                    "def open_db(db):\n"
                    "    db.execute('PRAGMA journal_mode=WAL')\n"
                    "    db.execute('PRAGMA busy_timeout=5000')\n"
                )
            }
        )
        self.assertEqual([v["rule"] for v in lint.run_lint(bad, strict_docs=False)["violations"]], ["P09"])

        good = self._make_repo(
            {
                "tools/good.py": (
                    "def open_db(db):\n"
                    "    db.execute('PRAGMA busy_timeout=5000')\n"
                    "    db.execute('PRAGMA journal_mode=WAL')\n"
                )
            }
        )
        self.assertTrue(lint.run_lint(good, strict_docs=False)["ok"])

    def test_p10_forbids_hallucinated_model_ids(self):
        bad = self._make_repo({"tools/bad.py": "MODEL = 'gpt-5.4-mini'\nOTHER = 'gemini-4-pro'\n"})
        rules = [v["rule"] for v in lint.run_lint(bad, strict_docs=False)["violations"]]
        self.assertEqual(rules, ["P10", "P10"])

        good = self._make_repo(
            {"tools/good.py": "A = 'gemini-4-hydrogen'\nB = 'gemini-pro-orchestrator-neon'\nC = 'gpt-6.2-sol'\n"}
        )
        self.assertTrue(lint.run_lint(good, strict_docs=False)["ok"])

    def test_p11_forbids_bare_except_even_with_silence_exemption(self):
        repo = self._make_repo({"tools/check.py": "try:\n    work()\nexcept:  # pika-lint: allow-silent\n    raise\n"})
        report = lint.run_lint(repo, strict_docs=False)
        self.assertEqual([(v["rule"], v["line"]) for v in report["violations"]], [("P11", 3)])

    def test_p12_catches_silent_exception_including_qualified_and_tuple_handlers(self):
        repo = self._make_repo(
            {
                "tools/check.py": (
                    "try: work()\nexcept Exception: pass\n"
                    "try: work()\nexcept builtins.Exception as ignored: pass\n"
                    "try: work()\nexcept (ValueError, Exception): pass\n"
                    "try: work()\nexcept Exception:\n    pass\n    pass\n"
                )
            }
        )
        report = lint.run_lint(repo, strict_docs=False)
        self.assertEqual(
            [(v["rule"], v["line"]) for v in report["violations"]], [("P12", 2), ("P12", 4), ("P12", 6), ("P12", 8)]
        )

    def test_p12_allows_deliberate_exemptions_narrow_handlers_and_visible_handling(self):
        repo = self._make_repo(
            {
                "tools/check.py": (
                    "try: work()\nexcept Exception: pass  # pika-lint: allow-silent\n"
                    "try: work()\nexcept Exception:\n    # pika-lint: allow-silent best-effort cleanup\n    pass\n"
                    "try: work()\nexcept FileNotFoundError: pass\n"
                    "try: work()\nexcept Exception: log_failure()\n"
                )
            }
        )
        self.assertTrue(lint.run_lint(repo, strict_docs=False)["ok"])

    def test_p12_legacy_fingerprint_follows_moves_but_exempts_only_one_copy(self):
        block = "try: work()\nexcept Exception: pass"
        key = hashlib.sha256(block.encode()).hexdigest()[:16]
        rel = "tools/check.py"
        repo = self._make_repo({rel: "\n\n" + block + "\n" + block + "\n"})
        with patch.dict(lint._LEGACY_SILENT, {rel: (key,)}):
            report = lint.run_lint(repo, strict_docs=False)
        self.assertEqual([(v["rule"], v["line"]) for v in report["violations"]], [("P12", 6)])


if __name__ == "__main__":
    unittest.main()
