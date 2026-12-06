"""Run Pika's unittest module cleanups when collecting those suites with pytest."""

import os
from pathlib import Path
import tempfile
import unittest

import pytest


# Several modules resolve routing identities on import, before pytest fixtures run.
TEST_SETTINGS = dict(
    PIKA_FEISHU_APP_ID="cli_test_app",
    PIKA_BOT_OPEN_ID="ou_test_bot",
    PIKA_OWNER_OPEN_ID="ou_testowner",
    PIKA_DELEGATE_OPEN_ID="ou_test_delegate",
    PIKA_OWNER_DM_CHAT_ID="oc_testdm",
    PIKA_INBOX_CHAT_ID="oc_testinbox",
    PIKA_COMMAND_CHAT_ID="oc_testcommand",
    PIKA_AI_FEED_CHAT_ID="oc_testfeed",
    PIKA_BRAIN_OWNER_OPEN_ID="ou_test_brain_owner",
    PIKA_WEBHOOK_ID="wh_test_hook",
    PIKA_WINDOW_AUTOMATION_ID="00000000-0000-4000-8000-000000000001",
    PIKA_ORCA_BOT_ID="00000000-0000-4000-8000-000000000002",
    PIKA_OWNER_NAME="示例用户",
    PIKA_IMPORTANT_CONTACTS="示例同事,示老师,示老師",
    PIKA_EXCLUDED_CHAT_NAMES="测试订阅群",
    PIKA_BRAIN_PROFILE="test_brain",
    PIKA_KNOWN_BOTS="samplebot",
)


def pytest_configure(config):
    # Never inherit a developer's live Pika deployment when collecting modules.
    scratch = tempfile.TemporaryDirectory(prefix="pika-tests-")
    config.add_cleanup(scratch.cleanup)
    env = pytest.MonkeyPatch()
    config.add_cleanup(env.undo)
    for key in tuple(os.environ):
        if key.startswith("PIKA_"):
            env.delenv(key)
    env.setenv("HOME", scratch.name)
    root = Path(scratch.name) / "pika"
    root.mkdir()
    env.setenv("PIKA_HOME", str(root))
    env.setenv("PIKA_CONFIG", "")
    for key, value in TEST_SETTINGS.items():
        env.setenv(key, value)


@pytest.fixture(scope="module", autouse=True)
def unittest_module_cleanups():
    yield
    # pytest calls setUpModule/tearDownModule, but it leaves this unittest stack pending.
    unittest.doModuleCleanups()
