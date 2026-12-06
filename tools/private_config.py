"""Deployment-specific settings shared by Pika's local tools."""

import json
import os
from pathlib import Path
import re

if __package__:
    from .pika_deploy_config import load_runtime_environment
else:
    from pika_deploy_config import load_runtime_environment


def directory(key, default):
    return Path(os.environ.get(key) or default).expanduser().absolute()


def values(key):
    return tuple(item.strip() for item in os.environ.get(key, "").split(",") if item.strip())


def names_pattern(names):
    """Match configured names literally, or nothing if the list is empty."""
    return "|".join(re.escape(name) for name in sorted(names, key=len, reverse=True)) or r"(?!)"


HOME = directory("PIKA_HOME", Path(__file__).resolve().parents[1])
load_runtime_environment(HOME)
WORKSPACE_ROOT = directory("PIKA_WORKSPACE_ROOT", Path.home() / "code")
BRAIN_ROOT = directory("PIKA_LARK_BRAIN_ROOT", WORKSPACE_ROOT / "lark-brain")
IDEASHELL_ROOT = directory("PIKA_IDEASHELL_ROOT", WORKSPACE_ROOT / "ideashell-pipeline")
OWNER_ID = os.environ.get("PIKA_OWNER_OPEN_ID", "").strip()
BRAIN_OWNER_ID = os.environ.get("PIKA_BRAIN_OWNER_OPEN_ID", "").strip()
OWNER_IDS = frozenset(filter(None, (OWNER_ID, BRAIN_OWNER_ID)))
OWNER_NAME = os.environ.get("PIKA_OWNER_NAME", "").strip()
OWNER_NAMES = tuple(filter(None, (OWNER_NAME, *values("PIKA_OWNER_ALIASES"))))
IMPORTANT_CONTACTS = values("PIKA_IMPORTANT_CONTACTS")
OWNER_MENTION = re.compile(rf"(?<![A-Za-z0-9_@])@(?:{names_pattern(OWNER_NAMES)}|我(?=$|[\s，。！!？?,.:：；;]))", re.I)


def workspace_aliases():
    path = os.environ.get("PIKA_WORKSPACE_ALIASES_FILE")
    if not path:
        return {}
    aliases = json.loads(Path(path).expanduser().read_text(encoding="utf-8"))
    if not isinstance(aliases, dict) or not all(
        isinstance(names, list) and all(isinstance(name, str) and name for name in names) for names in aliases.values()
    ):
        raise ValueError("Workspace aliases must map project names to lists of names")
    return aliases
