"""Local paths and identity pins shared by bridge entry points."""

from __future__ import annotations

import os
from pathlib import Path
import re
import sys

_CHECKOUT = Path(__file__).resolve().parents[1]
if str(_CHECKOUT) not in sys.path:
    sys.path.insert(0, str(_CHECKOUT))
from tools.pika_deploy_config import load_runtime_environment

HOME = Path(os.environ.get("PIKA_HOME") or _CHECKOUT).expanduser().resolve()
load_runtime_environment(HOME)

PRIVATE = HOME / ".pika-feishu"
APP = os.environ.get("PIKA_FEISHU_APP_ID", "").strip()
BOT = os.environ.get("PIKA_BOT_OPEN_ID", "").strip()
OWNER = os.environ.get("PIKA_OWNER_OPEN_ID", "").strip()
OWNER_DM_CHAT = os.environ.get("PIKA_OWNER_DM_CHAT_ID", "").strip()
DELEGATE = os.environ.get("PIKA_DELEGATE_OPEN_ID", "").strip()
COMMAND_CHAT = os.environ.get("PIKA_COMMAND_CHAT_ID", "").strip()
WINDOW_AUTOMATION = os.environ.get("PIKA_WINDOW_AUTOMATION_ID", "").strip()
ORCA_BOT_ID = os.environ.get("PIKA_ORCA_BOT_ID", "").strip()
HOOK_ID = os.environ.get("PIKA_WEBHOOK_ID", "").strip()

_CHAT_ID_RE = re.compile(r"oc_[0-9a-zA-Z]+")


def parse_chat_id_set(raw: str | None) -> frozenset[str]:
    """Parse comma-separated Feishu chat IDs, ignoring invalid entries."""
    if not raw:
        return frozenset()
    return frozenset(item for item in (part.strip() for part in raw.split(",")) if _CHAT_ID_RE.fullmatch(item))


OPEN_MENTION_GROUPS: frozenset[str] = parse_chat_id_set(os.environ.get("PIKA_OPEN_MENTION_CHAT_IDS"))
OPEN_AUTO_TOPIC_GROUPS: frozenset[str] = parse_chat_id_set(os.environ.get("PIKA_OPEN_AUTO_TOPIC_CHAT_IDS"))
