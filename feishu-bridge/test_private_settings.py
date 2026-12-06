"""Unset private identity pins must never authorize a request."""

from unittest.mock import patch

import bridge
import bridge_cli
import bridge_settings
import model_switch


def test_missing_owner_cannot_authorize_anonymous_messages_or_callbacks():
    with patch.multiple(bridge, OWNER="", DELEGATE="", BOT=""), patch.object(model_switch, "OWNER", ""):
        group_event = {
            "type": bridge.EVENT,
            "chat_type": "group",
            "chat_id": "oc_test",
            "sender_type": "user",
            "sender_id": "",
            "message_id": "om_test",
            "message_type": "text",
            "content": "/status",
            "mentions": [{"id": ""}],
        }
        assert not bridge.accepts(group_event, bridge.JOINED)
        assert not bridge.can_activate_topic(group_event)
        assert not bridge.accepts(dict(group_event, chat_type="p2p"), bridge.JOINED, owner_dm=True)
        assert not bridge.fresh_card_event({"operator_id": ""}, 0)
        assert bridge.resolve_sender_identity("")["requester_role"] == "topic_member"
        assert model_switch.parse_switch_request("/neon", sender_id="", allow_llm=False) is None


def test_optional_delegate_and_webhook_require_explicit_pins():
    with patch.object(bridge, "DELEGATE", ""), patch.object(bridge_settings, "HOOK_ID", ""):
        assert not bridge.can_activate_topic({"chat_type": "group", "sender_id": "", "mentions": [{"id": bridge.BOT}]})
        assert not bridge_cli.matches_hook("https://connector.orca.dev/hooks/wh_example?key=test")


def test_worker_cli_uses_private_deployment_settings_with_explicit_env_precedence(tmp_path):
    import json
    import os
    from pathlib import Path
    import subprocess
    import sys

    (tmp_path / "deploy").mkdir()
    (tmp_path / "deploy/pika.toml").write_text('[deployment]\n[environment]\nPIKA_WEBHOOK_ID = "wh_example"\n')
    private = tmp_path / ".pika-feishu"
    private.mkdir()
    (private / "bridge.json").write_text(json.dumps({"url": "https://connector.orca.dev/hooks/wh_example?key=test"}))
    env = dict(os.environ, PIKA_HOME=str(tmp_path))
    env.pop("PIKA_CONFIG", None)
    del env["PIKA_WEBHOOK_ID"]
    for override, expected in ((None, True), ("wh_different", False)):
        if override:
            env["PIKA_WEBHOOK_ID"] = override
        output = subprocess.check_output(
            [sys.executable, "-B", Path(bridge.__file__), "status"], env=env, text=True, timeout=10
        )
        assert json.loads(output)["bound"] is expected
