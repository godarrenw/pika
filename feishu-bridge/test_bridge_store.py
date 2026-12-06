import sqlite3
from contextlib import closing

import pytest

import bridge
import bridge_store


def test_expired_claim_rolls_back_and_releases_ticket_for_retry(tmp_path, monkeypatch):
    monkeypatch.setattr(bridge, "PRIVATE", tmp_path)
    monkeypatch.setattr(bridge, "_store", bridge_store.ResidentStore())
    with closing(bridge.open_bridge(busy_timeout=0)) as retry:
        with retry:
            retry.execute("INSERT INTO inbox(ticket,mid,event,state) VALUES ('t','om_fixture','{}','queued')")

        now = 100.0
        monkeypatch.setattr(bridge_store.time, "monotonic", lambda: now)
        with bridge.resident_bridge(deadline=101.0) as worker:
            with pytest.raises(sqlite3.OperationalError, match="deadline exceeded"):
                with worker:
                    worker.execute("UPDATE inbox SET state='claimed' WHERE ticket='t'")
                    now = 101.0

            # The retrying worker can acquire the write lock before the first borrower returns.
            with retry:
                changed = retry.execute("UPDATE inbox SET state='claimed' WHERE ticket='t' AND state='queued'")
                assert changed.rowcount == 1

        with bridge.resident_bridge() as reader:
            assert reader.execute("SELECT mid,state FROM inbox").fetchall() == [("om_fixture", "claimed")]
