"""A public checkout without private routing settings must never address a user."""

import os
import runpy
from unittest.mock import Mock, patch

import pytest

import approval_cards
import inbox_cards
import private_config
import sync_feishu_bot_menu as menu


def test_blank_id_and_name_never_match_incoming_messages(tmp_path):
    with patch.dict(os.environ, {"PIKA_HOME": str(tmp_path)}, clear=True):
        settings = runpy.run_path(private_config.__file__)
    assert not settings["OWNER_IDS"]
    assert not settings["OWNER_NAMES"]
    assert not settings["OWNER_MENTION"].search("@unrelated")


@pytest.mark.parametrize("source", ["default", "override", "relative", "disabled"])
def test_standalone_tools_load_private_settings_before_resolving_constants(tmp_path, monkeypatch, source):
    deploy = tmp_path / "deploy"
    deploy.mkdir()
    outside = tmp_path / "other-working-directory"
    outside.mkdir()
    monkeypatch.chdir(outside)
    config = tmp_path / "custom.toml" if source in ("override", "relative") else deploy / "pika.toml"
    config.write_text(
        '[environment]\nPIKA_OWNER_NAME = "Example Owner"\nPIKA_OWNER_ALIASES = "Example Alias"\n',
        encoding="utf-8",
    )
    env = {"PIKA_HOME": str(tmp_path), "PIKA_OWNER_NAME": "Explicit Owner"}
    if source == "override":
        env["PIKA_CONFIG"] = str(config)
    elif source == "relative":
        env["PIKA_CONFIG"] = config.name
    elif source == "disabled":
        env["PIKA_CONFIG"] = ""
    with patch.dict(os.environ, env, clear=True):
        settings = runpy.run_path(private_config.__file__)
    expected = ("Explicit Owner",) if source == "disabled" else ("Explicit Owner", "Example Alias")
    assert settings["OWNER_NAMES"] == expected


def test_recovery_generation_cannot_come_from_deployment_defaults(tmp_path):
    config = tmp_path / "runtime.toml"
    config.write_text('[environment]\nPIKA_WORK_GENERATION = "7"\n', encoding="utf-8")
    with (
        patch.dict(os.environ, {"PIKA_HOME": str(tmp_path), "PIKA_CONFIG": str(config)}, clear=True),
        pytest.raises(ValueError, match="set by each recovery command"),
    ):
        runpy.run_path(private_config.__file__)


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
