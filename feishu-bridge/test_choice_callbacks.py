"""Exercise choice consumption and card repair through the two callback entry points."""

from contextlib import closing
import json
import threading
import time
from unittest.mock import patch

import pytest

import bridge


CONFIRMED_ELEMENTS = [
    {"tag": "markdown", "content": "**选一项**"},
    {"tag": "hr"},
    {"tag": "div", "text": {"tag": "plain_text", "content": "已选择：乙（正在继续处理）"}},
]


@pytest.fixture
def db(tmp_path, monkeypatch):
    monkeypatch.setattr(bridge, "PRIVATE", tmp_path)
    with closing(bridge.open_bridge()) as conn:
        with conn:
            bridge.choices.schema(conn)
            conn.execute("INSERT INTO inbox(ticket,mid,event,state) VALUES ('ticket','om_origin','{}','await_choice')")
            conn.execute("""INSERT INTO choices VALUES
                ('first','ticket','fixture-chat','om_first','选一项','["甲","乙"]',NULL)""")
        try:
            yield conn
        finally:
            bridge.card_callbacks.flush_ack_logs()


def choice_event(index, event_id):
    return {
        "type": "card.action.trigger",
        "host": "im_message",
        "action_tag": "button",
        "operator_id": bridge.OWNER,
        "chat_id": "fixture-chat",
        "message_id": "om_first",
        "timestamp": str(time.time_ns() // 1_000_000 - 5000),
        "action_value": {"choice": "first", "index": index},
        "event_id": event_id,
    }


def test_handle_card_replays_never_patch_or_requeue_a_completed_ticket(db):
    click = choice_event(1, "original")
    start = time.time_ns() // 1_000_000
    with patch.object(bridge.progress, "replace_card") as replace:
        assert bridge.handle_card(db, click, start)
        assert not bridge.handle_card(db, click, start)
        with db:
            db.execute("UPDATE inbox SET state='done' WHERE ticket='ticket'")
        assert not bridge.handle_card(db, choice_event(0, "second-click"), start)

    (outbound,) = replace.call_args_list
    assert outbound.args[0] == "om_first"
    assert json.loads(outbound.args[1])["body"]["elements"] == CONFIRMED_ELEMENTS
    assert db.execute("SELECT state,selected FROM inbox JOIN choices USING(ticket)").fetchall() == [("done", 1)]
    assert db.execute("SELECT event_id FROM card_events ORDER BY event_id").fetchall() == [
        ("original",),
        ("second-click",),
    ]


def test_retry_repairs_first_card_without_consuming_the_next_choice_on_the_ticket(db):
    wake = threading.Event()
    with (
        patch.object(bridge._callbacks, "submit", side_effect=lambda fn: fn()),
        patch.object(bridge.progress, "replace_card", side_effect=[OSError("offline"), None]) as replace,
    ):
        first = bridge.receive_card(db, choice_event(1, "original"), 0, wake)
        assert wake.is_set()
        assert first["card"]["data"]["body"]["elements"] == CONFIRMED_ELEMENTS
        # A separate worker must see the accepted choice even though its card patch failed.
        with closing(bridge.open_bridge()) as worker, worker:
            assert worker.execute("SELECT state,selected FROM inbox JOIN choices USING(ticket)").fetchone() == (
                "queued",
                1,
            )
            worker.execute("UPDATE inbox SET state='await_choice' WHERE ticket='ticket'")
            worker.execute("""INSERT INTO choices VALUES
                ('next','ticket','fixture-chat','om_next','下一步','["丙","丁"]',NULL)""")
        wake.clear()
        retry = choice_event(0, "second-click")
        assert bridge.receive_card(db, dict(retry, message_id="om_next"), 0, wake) is None
        repaired = bridge.receive_card(db, retry, 0, wake)

    assert repaired == first
    assert not wake.is_set()
    assert db.execute("SELECT state FROM inbox WHERE ticket='ticket'").fetchone() == ("await_choice",)
    assert db.execute("SELECT nonce,selected FROM choices ORDER BY nonce").fetchall() == [("first", 1), ("next", None)]
    assert [call.args[0] for call in replace.call_args_list] == ["om_first", "om_first"]
    for call in replace.call_args_list:
        assert json.loads(call.args[1])["body"]["elements"] == CONFIRMED_ELEMENTS
