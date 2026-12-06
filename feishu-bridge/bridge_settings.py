"""Local paths and identity pins shared by bridge entry points."""

import os
from pathlib import Path

HOME = Path(os.environ.get("PIKA_HOME") or Path(__file__).resolve().parents[1]).expanduser().resolve()
PRIVATE = HOME / ".pika-feishu"
APP = os.environ.get("PIKA_FEISHU_APP_ID", "").strip()
BOT = os.environ.get("PIKA_BOT_OPEN_ID", "").strip()
OWNER = os.environ.get("PIKA_OWNER_OPEN_ID", "").strip()
OWNER_DM_CHAT = os.environ.get("PIKA_OWNER_DM_CHAT_ID", "").strip()
DELEGATE = os.environ.get("PIKA_DELEGATE_OPEN_ID", "").strip()
COMMAND_CHAT = os.environ.get("PIKA_COMMAND_CHAT_ID", "").strip()
WINDOW_AUTOMATION = os.environ.get("PIKA_WINDOW_AUTOMATION_ID", "").strip()
ORCA_BOT_ID = os.environ.get("PIKA_ORCA_BOT_ID", "").strip()
