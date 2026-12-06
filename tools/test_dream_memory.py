import json
import tempfile
import unittest
from concurrent.futures import ThreadPoolExecutor
from pathlib import Path
from unittest.mock import patch

from tools import dream_memory

from tools.dream_memory import run_dream_consolidation


class DreamTests(unittest.TestCase):
    def setUp(self):
        temporary = tempfile.TemporaryDirectory()
        self.addCleanup(temporary.cleanup)
        root = Path(temporary.name)
        self.wiki = root / "wiki"
        self.memory = root / "MEMORY.md"
        self.memory.write_text("周一开会\n")

    def dream(self, sources, **kwargs):
        return run_dream_consolidation(
            sources=sources, wiki_dir=self.wiki, memory_md_path=self.memory, day="2026-12-05", **kwargs
        )

    def test_preview_multisource_and_supersession(self):
        samples = self.memory.parent / "samples.jsonl"
        samples.write_text(json.dumps({"after_text": "老师，我先核对。", "recipient_role": "advisor"}) + "\n")
        sources = dict(
            feishu=[
                dict(topic="项目", text="原定周一开会，现改为周二开会", id="a"),
                dict(topic="旧日", text="跳过", date="2026-12-04T10:01:00Z"),
            ],
            ideashell=[
                dict(topic="项目", fact="原定周一开会，现改为周二开会", id="b", timestamp="2026-12-04T17:00:00Z")
            ],
            open_loops=[
                dict(topic="项目", topic_summary="样品", status="closed", loop_id="done"),
                dict(topic="项目", topic_summary="报价", status="open"),
            ],
            style_examples=samples,
        )
        preview = self.dream(sources)
        self.assertFalse(self.wiki.exists())
        self.assertEqual(set(preview["pages"]), {"项目", "回复风格"})
        self.assertEqual(preview["stale_candidates"][0]["memory_matches"], [1])
        result = self.dream(sources, dry_run=False)
        page = Path(result["pages"]["项目"])
        text = page.read_text()
        self.assertEqual(text.count("原定周一"), 1)
        for expected in ["feishu#a", "ideashell#b", "已结项 · 样品", "2026-12-05"]:
            self.assertIn(expected, text)
        self.assertNotIn("报价", text)
        modified = page.stat().st_mtime_ns
        self.assertFalse(self.dream(sources, dry_run=False)["changed"])
        self.assertEqual(page.stat().st_mtime_ns, modified)
        self.assertEqual(self.memory.read_text(), "周一开会\n")

    def test_incremental_merge_and_protected_files(self):
        self.wiki.mkdir()
        page = self.wiki / "项目.md"
        page.write_text("# 项目\n\n负责人手记\n")

        def write(index):
            return self.dream({"feishu": [dict(topic="项目", text=str(index), id=index)]}, dry_run=False)

        with ThreadPoolExecutor(max_workers=3) as pool:
            list(pool.map(write, range(1, 4)))
        text = page.read_text()
        for expected in ["负责人手记", "feishu#1", "feishu#2", "feishu#3"]:
            self.assertIn(expected, text)
        (self.wiki / "链接.md").symlink_to(self.memory)
        with self.assertRaises(ValueError):
            self.dream({"feishu": [dict(topic="链接", text="危险覆盖")]}, dry_run=False)
        self.assertEqual(self.memory.read_text(), "周一开会\n")

    def test_unchanged_file_skips_parse_and_merge_and_detects_external_edits(self):
        source = self.memory.parent / "source.jsonl"
        record = dict(text="first", topic="topic", id=1)
        source.write_text(json.dumps(record) + "\n")
        inputs = {"events": source}
        page = Path(self.dream(inputs, dry_run=False)["pages"]["topic"])
        with (
            patch.object(dream_memory, "_read_jsonl", wraps=dream_memory._read_jsonl) as read,
            patch.object(dream_memory, "_merge", wraps=dream_memory._merge) as merge,
        ):
            self.assertEqual(self.dream(inputs, dry_run=False)["changed"], [])
            read.assert_not_called()
            merge.assert_not_called()
            page.write_text("# Manual edit\n")
            self.dream(inputs, dry_run=False)
            self.assertEqual(merge.call_count, 1)
            read.assert_not_called()
            self.assertIn("Manual edit", page.read_text())
            with source.open("a") as output:
                output.write(json.dumps({**record, "text": "second", "id": 2}) + "\n")
            self.dream(inputs, dry_run=False)
            self.assertEqual(read.call_count, 1)
            self.assertIn("second", page.read_text())

    def test_large_histories_cache_the_requested_window(self):
        start = 1796428800
        inputs = {}
        for idx in range(5):
            path = self.memory.parent / f"history-{idx}.jsonl"
            inputs[f"source-{idx}"] = path
            with path.open("w") as stream:
                if idx == 0:
                    stale = json.dumps(dict(text="x" * 4096, timestamp=start - 1))
                    for _ in range(512):
                        stream.write(stale + "\n")
                for offset in (1, 2):
                    stream.write(json.dumps(dict(text="fact", topic=f"slot-{offset}", timestamp=start + offset)) + "\n")
        self.assertGreater(inputs["source-0"].stat().st_size, 2 * 1024 * 1024)
        earlier = self.dream(inputs, since=start, until=start + 2)
        self.assertEqual(set(earlier["pages"]), {"slot-1"})
        with patch.object(dream_memory, "_read_jsonl", wraps=dream_memory._read_jsonl) as read:
            self.assertEqual(self.dream(inputs, since=start, until=start + 2), earlier)
            read.assert_not_called()
            later = self.dream(inputs, since=start + 2, until=start + 3)
            self.assertEqual(set(later["pages"]), {"slot-2"})
            self.assertEqual(read.call_count, 5)

    def test_review_candidates_only(self):
        result = self.dream(
            {
                "decisions": [
                    dict(topic="../x", text="旧条目", status="stale"),
                    dict(topic="../x", text="新条目", supersedes="旧条目"),
                ]
            },
            llm_fn=lambda _: ["待核实"],
            dry_run=False,
        )
        path = Path(result["pages"]["../x"])
        self.assertEqual(path.parent, self.wiki)
        self.assertNotIn("旧条目", path.read_text())
        self.assertEqual(result["stale_candidates"][-1]["evidence"], "llm_review")
        self.assertEqual(self.memory.read_text(), "周一开会\n")
