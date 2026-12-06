"""Read Feishu delivery receipts shared by the Pika monitors."""

from contextlib import closing, contextmanager
from pathlib import Path
import sqlite3


if __package__:
    from . import private_config
else:
    import private_config


BRIDGE_DB = private_config.HOME / ".pika-feishu/bridge.sqlite"


def ensure_worker_index(db):
    if db.execute("SELECT 1 FROM sqlite_master WHERE name='worker_delivery_ticket'").fetchone():
        return
    columns = {row[1] for row in db.execute("PRAGMA table_info(work)")}
    if {"worker", "ticket"} <= columns:
        db.execute("CREATE INDEX IF NOT EXISTS worker_delivery_ticket ON work(worker,ticket)")


class WorkerDeliverySnapshot:
    """Query ticket receipts inside a caller's existing read transaction."""

    def __init__(self, db, tables=None):
        self.db = db
        if tables is None:
            tables = {row[0] for row in db.execute("SELECT name FROM sqlite_master WHERE type='table'")}
        self.receipts = tuple(name for name in ("final_intents", "sent_messages") if name in tables)
        self.available = {"work", "inbox"} <= tables and bool(self.receipts)

    def delivered(self, dispatch_id):
        if not (self.available and isinstance(dispatch_id, str)):
            return False
        key = dispatch_id.removeprefix("dispatch:")
        if not key:
            return False
        receipts = " OR ".join(
            f"EXISTS(SELECT 1 FROM {table} AS receipt WHERE receipt.ticket=w.ticket)" for table in self.receipts
        )
        # CROSS JOIN fixes the outer lookup on work.worker, even when inbox(state) exists.
        query = f"""
            SELECT 1 FROM work AS w CROSS JOIN inbox AS i ON i.ticket=w.ticket
            WHERE w.worker=? AND i.state='done' AND ({receipts}) LIMIT 1
        """
        return self.db.execute(query, ("dispatch:" + key,)).fetchone() is not None


@contextmanager
def read_delivery_snapshot(path):
    uri = Path(path).absolute().as_uri() + "?mode=ro"
    with closing(sqlite3.connect(uri, uri=True, timeout=2.0)) as db, db:
        db.execute("BEGIN")
        yield WorkerDeliverySnapshot(db)


def is_worker_delivered_in_feishu(dispatch_id, bridge_db_path=None):
    if not isinstance(dispatch_id, str) or not dispatch_id.removeprefix("dispatch:"):
        return False
    try:
        with read_delivery_snapshot(bridge_db_path or BRIDGE_DB) as snapshot:
            return snapshot.delivered(dispatch_id)
    except sqlite3.Error:
        return False
