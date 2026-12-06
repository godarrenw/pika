"""A public checkout without private routing settings must never address a user."""

import os
import runpy
from unittest.mock import Mock, patch

import pytest

import approval_cards
import inbox_cards
import private_config
import sync_feishu_bot_menu as menu


def test_blank_id_and_name_never_match_incoming_messages():
    with patch.dict(os.environ, {}, clear=True):
        settings = runpy.run_path(private_config.__file__)
    assert not settings["OWNER_IDS"]
    assert not settings["OWNER_NAMES"]
    assert not settings["OWNER_MENTION"].search("@unrelated")


def test_missing_destinations_stop_before_reserving_or_delivering(tmp_path):
    sender = Mock()
    with pytest.raises(ValueError), patch.object(inbox_cards, "INBOX_CHAT_ID", ""):
        inbox_cards._post(None, "example", 0, False, sender)
    with pytest.raises(ValueError):
        approval_cards._send_message("--user-id", "", "example", runner=sender)
    with pytest.raises(ValueError):
        menu.delete_bot_menu(config_dir=tmp_path, owner_id="", cli_runner=sender)
    with patch.object(menu, "OWNER", ""):
        readiness = menu.inspect_menu_readiness(tmp_path)
    assert not readiness["local_handler_ready"]
    assert not readiness["synced"]
    sender.assert_not_called()
