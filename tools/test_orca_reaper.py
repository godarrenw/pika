from contextlib import closing
from datetime import datetime
from pathlib import Path
import sqlite3
import tempfile
import unittest
from unittest.mock import patch

if __package__:
    from . import orca_reaper as r
else:
    import orca_reaper as r


class ReaperTests(unittest.TestCase):
    def setUp(self):
        tmp = tempfile.TemporaryDirectory()
        self.addCleanup(tmp.cleanup)
        self.root = Path(tmp.name)
        self.now = datetime.fromisoformat("2026-12-05T08:00:00+08:00").timestamp()
        self.workers, self.work, self.chats, self.releases, self.closes = [], [], [], [], []
        self.busy = {}
        for target, name, fn in [(r, "_cli", self.cli), (r.orca_runtime, "call", self.rpc)]:
            mock = patch.object(target, name, side_effect=fn)
            mock.start()
            self.addCleanup(mock.stop)

    def cli(self, *args):
        if args[:2] == ("orchestration", "worker-list"):
            return {"workers": self.workers}
        if args[:2] == ("bot", "work"):
            return {"items": self.work}
        if args[:2] == ("bot", "chats"):
            return {"chats": self.chats}
        self.assertEqual(args[:-1], ("orchestration", "worker-release", "--dispatch"))
        self.releases.append(args[-1])
        return {}

    def rpc(self, method, data, *, timeout):
        key = data["sessionId"]
        if method == "agentSession.history":
            return {"page": {"working": False, **self.busy.get(key, {})}}
        self.assertEqual(method, "agentSession.close")
        self.closes.append(key)
        return {}

    def sql(self, script):
        with closing(sqlite3.connect(self.root / "bridge.sqlite")) as db:
            db.executescript(script)

    def workers_cycle(self, **kwargs):
        return r.reap_workers(self.root, now=self.now, **kwargs)

    def chats_cycle(self, **kwargs):
        return r.reap_chats(self.root, now=self.now, **kwargs)

    def worker(self, key, state="succeeded", terminal="retained", age=3600):
        self.workers.append(dict(dispatchId=key, state=state, terminalState=terminal))
        self.work.append(dict(dispatchId=key, startedAt=(self.now - age) * 1000))

    def chat(self, key, age, **kwargs):
        self.chats.append(dict(id=key, lastActivityAt=(self.now - age) * 1000, **kwargs))

    def test_workers(self):
        for key in ("release", "open", "choice", "pin", "pr"):
            self.worker(key)
        self.work[-1]["pr"] = "https://example.org/pr"
        for state in ("ready", "working", "in_progress"):
            self.worker(state, state=state)
        self.worker("active", terminal="active")
        self.worker("recent", age=100)
        self.sql("""
            CREATE TABLE work(ticket,worker,owner_chat);
            INSERT INTO work VALUES ('o','dispatch:open','so'), ('c','dispatch:choice','sc'),
                ('p','dispatch:pin','sp');
            CREATE TABLE inbox(ticket,state);
            INSERT INTO inbox VALUES ('o','claimed'), ('c','done');
            CREATE TABLE choices(ticket,selected);
            INSERT INTO choices VALUES ('c',NULL);
            CREATE TABLE rooms(marker,session,room,started);
            INSERT INTO rooms VALUES ('m','sp','dm',0);
            CREATE TABLE resume_pins(marker,pinned_at);
            INSERT INTO resume_pins VALUES ('m',0);
        """)
        self.assertEqual(self.workers_cycle()["candidates"], ["release"])
        self.assertFalse(self.releases)
        self.assertFalse((self.root / "reaper.sqlite").exists())
        self.assertEqual(self.workers_cycle(dry_run=False)["released"], ["release"])
        self.workers = [self.workers[-1]]
        self.now += 899
        self.assertEqual(self.workers_cycle()["candidates"], [])
        self.now += 1
        self.assertEqual(self.workers_cycle()["candidates"], ["recent"])

    def test_long_worker_seen_running_gets_settlement_grace(self):
        self.worker("w", state="working", age=14400)
        self.assertEqual(self.workers_cycle(dry_run=False)["released"], [])
        self.workers[0]["state"] = "succeeded"
        self.assertEqual(self.workers_cycle(dry_run=False)["released"], [])
        self.now += 900
        self.assertEqual(self.workers_cycle(dry_run=False)["released"], ["w"])

    def test_conflicting_or_malformed_ownership_vetoes_cleanup(self):
        foreign_id = "12345678-1234-1234-1234-123456789abc"
        probes = (
            {"bot": {"name": "pika", "id": foreign_id}},
            {"owner": {"slug": "pika", "bot_id": foreign_id}},
            {"bot_id": foreign_id, "owner": {"name": "pika"}},
            {"name": "pika", "owner": {"bot": {"name": "pika", "botId": foreign_id}}},
            {"bot": "pika", "owner": {"unexpected": "pika"}},
            {"bot": "pika", "owner": {"name": "pika", "id": []}},
            {"bot": "pika", "owner": None},
            {"slug": "pika", "owner": ""},
        )
        for index, ownership in enumerate(probes):
            worker, work, chat = f"worker-{index}", f"work-{index}", f"chat-{index}"
            self.worker(worker)
            self.workers[-1].update(ownership)
            self.worker(work)
            self.work[-1].update(ownership)
            self.chat(chat, 8000, **ownership)
        matching = {"bot_id": r.windows.PIKA_ID, "owner": {"slug": "pika", "id": r.windows.PIKA_ID}}
        self.worker("pika-worker")
        self.workers[-1].update(matching)
        self.chat("pika-chat", 8000, **matching)
        self.assertEqual(self.workers_cycle(dry_run=False)["released"], ["pika-worker"])
        self.assertEqual(self.chats_cycle(dry_run=False)["closed"], ["pika-chat"])

    def test_done_worker_grace(self):
        self.worker("w")
        self.sql(f"""CREATE TABLE work(ticket,worker,owner_chat);
            INSERT INTO work VALUES ('t','dispatch:w','s');
            CREATE TABLE inbox(ticket,state);
            INSERT INTO inbox VALUES ('t','done');
            CREATE TABLE final_intents(ticket,reserved);
            INSERT INTO final_intents VALUES ('t',{self.now - 1799});""")
        self.assertEqual(self.workers_cycle()["candidates"], [])
        self.now += 1
        self.assertEqual(self.workers_cycle()["candidates"], ["w"])

    def test_chat_protections_and_thresholds(self):
        self.sql("""CREATE TABLE warm_windows(session,state);
            INSERT INTO warm_windows VALUES ('ready','ready'),('claimed','claimed'),
                ('retired','retired'),('early','retired');
            CREATE TABLE warm_launch(session);
            INSERT INTO warm_launch VALUES ('launch');
            CREATE TABLE rooms(marker,session,room,started);
            INSERT INTO rooms VALUES ('m','doc','doc_comment:123',0),
                ('choice','unselected','dm',0),('active','open','dm',0),('pin','pinned','dm',0);
            CREATE TABLE routes(ticket,marker);
            INSERT INTO routes VALUES ('c','choice'),('t','active');
            CREATE TABLE choices(ticket,selected);
            INSERT INTO choices VALUES ('c',NULL);
            CREATE TABLE inbox(ticket,state);
            INSERT INTO inbox VALUES ('t','sent');
            CREATE TABLE resume_pins(marker,pinned_at);
            INSERT INTO resume_pins VALUES ('pin',0);
        """)
        for key in ("ready", "claimed", "launch", "doc", "working", "queued", "prompt", "open", "unselected", "pinned"):
            self.chat(key, 8000)
        self.busy.update(
            working={"working": True}, queued={"queuedMessages": ["q"]}, prompt={"actionablePromptIds": ["a"]}
        )
        self.chat("home", 9000, home=True)
        self.chat("closed", 9000, closed=True)
        self.chat("retired", 300)
        self.chat("early", 299)
        self.chat("audit", 900, title="[Nerve] 巡检")
        self.chat("new_audit", 899, title="Automation")
        self.chat("old_dm", 7200)
        self.chat("new_dm", 7199)
        self.assertEqual(self.chats_cycle()["candidates"], ["retired", "audit", "old_dm"])
        self.assertFalse(self.closes)
        self.assertEqual(self.chats_cycle(dry_run=False, max_chats=2)["closed"], ["retired", "audit"])

    def test_rollover_reopen_and_idempotence(self):
        self.now = datetime.fromisoformat("2026-12-05T04:10:00+08:00").timestamp()
        self.chat("old", 1800)
        self.chat("new", 1799)
        self.assertEqual(self.chats_cycle(dry_run=False)["closed"], ["old"])
        self.assertEqual(self.chats_cycle(dry_run=False)["closed"], [])
        self.chats = self.chats[:1]
        self.chats[0]["lastActivityAt"] = self.now * 1000
        self.assertEqual(self.chats_cycle()["candidates"], [])
        self.now += 7200
        self.assertEqual(self.chats_cycle(dry_run=False)["closed"], ["old"])
        self.assertEqual(self.closes, ["old", "old"])


if __name__ == "__main__":
    unittest.main()
