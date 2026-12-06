#!/usr/bin/env python3
"""Idempotently sync Pika's owner-only Feishu Bot Custom Menu (`POST /open-apis/bot/v3/bot_menu`)."""

from __future__ import annotations

import argparse
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys
import time

TOOLS_DIR = Path(__file__).resolve().parent
BRIDGE_DIR = TOOLS_DIR.parent / "feishu-bridge"
if str(BRIDGE_DIR) not in sys.path:
    sys.path.insert(0, str(BRIDGE_DIR))

import feishu_direct
import slash_router

if __package__:
    from . import private_config
    from .state_files import atomic_write_json, fsync_directory
else:
    import private_config
    from state_files import atomic_write_json, fsync_directory

CONFIG_DIR = private_config.HOME / ".pika-feishu"
OWNER = private_config.OWNER_ID
CLI = "/opt/homebrew/bin/lark-cli"
STATE_FILE = "bot_menu_state.json"


def load_app_id(config_dir: Path = CONFIG_DIR) -> str:
    for name in ("granted-scopes.json", "config.json", "direct_credentials.json"):
        path = config_dir / name
        if not path.is_file():
            continue
        try:
            data = json.loads(path.read_text(encoding="utf-8"))
        except (OSError, ValueError):
            continue
        if isinstance(data, dict):
            for key in ("appId", "app_id"):
                val = data.get(key)
                if isinstance(val, str) and val.startswith("cli_"):
                    return val
    return os.environ.get("PIKA_FEISHU_APP_ID", "").strip()


def menu_fingerprint(payload: dict) -> str:
    canonical = json.dumps(payload, ensure_ascii=False, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode("utf-8")).hexdigest()


def _read_state(state_path: Path) -> dict:
    if not state_path.is_file():
        return {}
    try:
        data = json.loads(state_path.read_text(encoding="utf-8"))
        return data if isinstance(data, dict) else {}
    except (OSError, ValueError):
        return {}


def _write_state(state_path: Path, state: dict) -> None:
    state_path.parent.mkdir(parents=True, exist_ok=True, mode=0o700)
    atomic_write_json(state_path, state, mode=0o600)


def _cli_request(method: str, payload: dict, config_dir: Path) -> dict:
    env = dict(
        os.environ,
        LARKSUITE_CLI_CONFIG_DIR=str(config_dir),
        PATH="/opt/homebrew/bin:" + os.environ.get("PATH", "/usr/bin:/bin"),
    )
    proc = subprocess.run(
        [
            CLI,
            "api",
            method,
            "/open-apis/bot/v3/bot_menu",
            "--params",
            json.dumps({"user_id_type": "open_id"}),
            "--data",
            json.dumps(payload, ensure_ascii=False),
            "--profile",
            "pika",
            "--as",
            "bot",
        ],
        env=env,
        capture_output=True,
        text=True,
        timeout=12,
        check=False,
    )
    raw = (proc.stdout or "").strip()
    if not raw:
        raise RuntimeError(f"lark-cli exited {proc.returncode}")
    parsed = json.loads(raw)
    if parsed.get("ok") is not True:
        err = parsed.get("error") or {}
        raise RuntimeError(err.get("message") or err.get("code") or "lark-cli api failed")
    return parsed.get("data") or {}


def sync_bot_menu(
    *,
    config_dir: Path = CONFIG_DIR,
    owner_id: str = OWNER,
    force: bool = False,
    dry_run: bool = False,
    direct_client=None,
    cli_runner=None,
) -> dict:
    """Idempotently push the owner-only per-user custom menu via Feishu Bot v3 API."""
    if not owner_id:
        raise ValueError("PIKA_OWNER_OPEN_ID is required to sync the owner menu")
    config_dir = Path(config_dir)
    app_id = load_app_id(config_dir)
    payload = slash_router.build_bot_menu_payload(owner_id)
    digest = menu_fingerprint({"app_id": app_id, **payload})
    state_path = config_dir / STATE_FILE
    state = _read_state(state_path)
    if not force and state.get("fingerprint") == digest and state.get("owner_id") == owner_id:
        return {
            "ok": True,
            "action": "unchanged",
            "app_id": app_id,
            "owner_id": owner_id,
            "fingerprint": digest,
            "items": [item["event_key"] for item in slash_router.BOT_MENU_SCHEMA["items"]],
        }
    if dry_run:
        return {
            "ok": True,
            "action": "dry_run",
            "app_id": app_id,
            "owner_id": owner_id,
            "fingerprint": digest,
            "payload": payload,
        }

    client = direct_client if direct_client is not None else feishu_direct.get_default_client(config_dir)
    data = None
    transport = "cli"
    if client is not None:
        try:
            data = client.set_bot_menu(owner_id, payload["bot_menu"], user_id_type="open_id")
            transport = "direct"
        except (feishu_direct.DirectUnavailable, feishu_direct.DirectFeishuError):
            data = None
    if data is None:
        runner = cli_runner or (lambda method, body: _cli_request(method, body, config_dir))
        data = runner("POST", payload)

    new_state = {
        "app_id": app_id,
        "owner_id": owner_id,
        "fingerprint": digest,
        "transport": transport,
        "synced_at": int(time.time()),
        "bot_menu_id": (data.get("bot_menu") or {}).get("bot_menu_id") if isinstance(data, dict) else None,
        "items": [item["event_key"] for item in slash_router.BOT_MENU_SCHEMA["items"]],
    }
    _write_state(state_path, new_state)
    return {
        "ok": True,
        "action": "synced",
        "transport": transport,
        "app_id": app_id,
        "owner_id": owner_id,
        "fingerprint": digest,
        "bot_menu_id": new_state["bot_menu_id"],
        "items": new_state["items"],
    }


def delete_bot_menu(
    *,
    config_dir: Path = CONFIG_DIR,
    owner_id: str = OWNER,
    direct_client=None,
    cli_runner=None,
) -> dict:
    if not owner_id:
        raise ValueError("PIKA_OWNER_OPEN_ID is required to delete the owner menu")
    config_dir = Path(config_dir)
    client = direct_client if direct_client is not None else feishu_direct.get_default_client(config_dir)
    transport = "cli"
    removed = False
    if client is not None:
        try:
            client.delete_bot_menu(owner_id, user_id_type="open_id")
            transport = "direct"
            removed = True
        except (feishu_direct.DirectUnavailable, feishu_direct.DirectFeishuError):
            removed = False
    if not removed:
        runner = cli_runner or (lambda method, body: _cli_request(method, body, config_dir))
        runner("DELETE", {"user_id": owner_id})
    try:
        (config_dir / STATE_FILE).unlink()
    except FileNotFoundError:
        pass
    else:
        fsync_directory(config_dir)
    return {"ok": True, "action": "deleted", "transport": transport, "owner_id": owner_id}


def inspect_menu_readiness(config_dir: Path = CONFIG_DIR) -> dict:
    config_dir = Path(config_dir)
    app_id = load_app_id(config_dir)
    schema = slash_router.BOT_MENU_SCHEMA
    items_check = []
    for item in schema.get("items", []):
        key = item["event_key"]
        routed = slash_router.route_bot_menu_event(key)
        items_check.append(
            {
                "name": item["name"],
                "event_key": key,
                "action_type": "event_key",
                "routed_command": routed.command if routed else None,
                "owner_only": bool(routed and routed.owner_only and not routed.allowed(sender_is_owner=False)),
            }
        )
    digest = menu_fingerprint({"app_id": app_id, **slash_router.build_bot_menu_payload(OWNER)}) if OWNER else None
    state = _read_state(config_dir / STATE_FILE)
    all_routed = all(i["routed_command"] and i["owner_only"] for i in items_check)
    return {
        "app_id": app_id,
        "owner_id": OWNER,
        "event_type": schema.get("event_type"),
        "ws_event_constant": getattr(feishu_direct, "MENU_EVENT", None),
        "local_handler_ready": bool(OWNER)
        and all_routed
        and getattr(feishu_direct, "MENU_EVENT", None) == schema.get("event_type"),
        "platform_api_supported": True,
        "endpoint": "POST /open-apis/bot/v3/bot_menu?user_id_type=open_id",
        "synced": bool(digest) and state.get("fingerprint") == digest,
        "synced_at": state.get("synced_at"),
        "items": items_check,
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Sync Pika owner-only Feishu bot custom menu")
    parser.add_argument("--check", action="store_true", help="Only inspect local wiring and sync state")
    parser.add_argument("--dry-run", action="store_true", help="Preview payload without sending API request")
    parser.add_argument("--force", action="store_true", help="Force re-upload even if fingerprint matches")
    parser.add_argument("--delete", action="store_true", help="Delete the owner custom menu")
    parser.add_argument("--json", action="store_true", dest="as_json")
    args = parser.parse_args(argv)

    if args.check:
        report = inspect_menu_readiness()
        ok = report["local_handler_ready"]
    elif args.delete:
        report = delete_bot_menu()
        ok = report["ok"]
    else:
        report = sync_bot_menu(force=args.force, dry_run=args.dry_run)
        ok = report["ok"]

    if args.as_json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        print(json.dumps(report, ensure_ascii=False))
    return 0 if ok else 1


if __name__ == "__main__":
    raise SystemExit(main())
