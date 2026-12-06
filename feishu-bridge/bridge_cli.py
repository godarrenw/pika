"""Command-line interface for bridge.py. Load the resident runtime on demand."""

import argparse
import os
import sys


ARTIFACT_COMMANDS = ("send-image", "send-file", "publish-doc")
HOOK_ID = os.environ.get("PIKA_WEBHOOK_ID", "").strip()
JOINED = "all_joined"


def matches_hook(url):
    import re
    from urllib.parse import urlsplit

    if not HOOK_ID or not isinstance(url, str) or not url.isascii() or re.search(r"[\x00-\x20\x7f\\]", url):
        return False
    try:
        target = urlsplit(url)
        host = target.hostname
    except ValueError:
        return False
    hosts = {
        "connector.orca.dev",
        "connector.onorca.dev",
        "hooks.orca.dev",
        "hooks.onorca.dev",
        "webhooks.orca.dev",
        "webhooks.onorca.dev",
    }
    parts = target.path.strip("/").split("/")
    return (
        target.scheme == "https"
        and host in hosts
        and target.netloc == host
        and not target.fragment
        and "%" not in target.path
        and parts.count(HOOK_ID) == 1
        and HOOK_ID in parts[-2:]
        and all(p not in ("", ".", "..") and (not p.startswith("wh_") or p == HOOK_ID) for p in parts)
        and (bool(target.query) or parts[-1] != HOOK_ID)
    )


class BundleAttachment(argparse.Action):
    def __call__(self, parser, namespace, values, option_string=None):
        items = list(getattr(namespace, self.dest, None) or ())
        items.append(dict(kind=option_string[2:], path=values))
        setattr(namespace, self.dest, items)


TICKET_COMMANDS = (
    "claim",
    "reply",
    "private",
    "owner-reply",
    "private-receipt",
    "update",
    "group-result",
    "recall",
    "attach",
    "updates",
    "preference",
    "follow",
    "choice",
    "dismiss",
)
COMMANDS = (
    "configure",
    "bind-url",
    "bind-from-panel",
    "set-group",
    "status",
    "listen",
    "clear-typing",
    "all-joined",
    "reply-bundle",
    "reply-doc-comment",
    *ARTIFACT_COMMANDS,
    *TICKET_COMMANDS,
)


def parse_args(argv=None):
    argv = sys.argv[1:] if argv is None else argv
    # The top-level help only needs command names. Argparse still formats it for
    # the caller's locale, terminal width and Python version.
    parser = argparse.ArgumentParser(prog="bridge.py")
    commands = parser.add_subparsers(dest="cmd", required=True, metavar="{" + ",".join(COMMANDS) + "}")
    if argv in (["-h"], ["--help"]):
        parser.print_help()
        parser.exit()
    for cmd in COMMANDS:
        route = commands.add_parser(cmd)
        if not argv or argv[0] != cmd:
            continue
        if cmd in ("configure", "set-group"):
            route.add_argument("group")
        elif cmd == "all-joined":
            route.add_argument("--owner-dm", action="store_true")
        elif cmd == "reply-bundle":
            route.add_argument("ticket")
            for option in ("--image", "--file"):
                route.add_argument(option, dest="attachments", action=BundleAttachment)
        elif cmd == "reply-doc-comment":
            from pathlib import Path

            route.add_argument("--file-token", required=True)
            route.add_argument("--file-type", required=True, choices=("bitable", "doc", "docx", "sheet"))
            route.add_argument("--comment-id", required=True)
            route.add_argument("--reply-id", required=True)
            body = route.add_mutually_exclusive_group(required=True)
            body.add_argument("--text")
            body.add_argument("--text-file", type=Path)
        elif cmd in ARTIFACT_COMMANDS:
            from pathlib import Path

            route.add_argument("ticket")
            route.add_argument("--final", action="store_true")
            route.add_argument("--dry-run", action="store_true")
            if cmd == "publish-doc":
                route.add_argument("--title", required=True)
                body = route.add_mutually_exclusive_group(required=True)
                body.add_argument("--body")
                body.add_argument("--body-file", type=Path)
                route.add_argument("--audience", choices=("group", "owner", "users"))
                route.add_argument("--users")
            else:
                route.add_argument("path", type=Path)
                if cmd == "send-file":
                    route.add_argument("--file-type", choices=("doc", "mp4", "opus", "pdf", "ppt", "stream", "xls"))
        elif cmd in TICKET_COMMANDS or cmd == "clear-typing":
            route.add_argument("ticket")
            if cmd in ("recall", "attach", "follow"):
                route.add_argument("argument")
            if cmd == "group-result":
                route.add_argument("--target-group")
                route.add_argument("--target-name")
    return parser.parse_args(argv)


def print_status(path, cfg, selector):
    import json

    print(
        json.dumps(
            {
                "transport": "orca-agent-send",
                "selector": selector,
                "bound": matches_hook(cfg.get("url")),
                "private_mode": path.exists() and (path.stat().st_mode & 0o7777) == 0o600,
                "group_configured": bool(cfg.get("group")),
                "all_joined": cfg.get("group") == JOINED,
                "owner_dm": cfg.get("owner_dm") is True,
            }
        )
    )


def main(argv=None):
    os.umask(0o077)
    args = parse_args(argv)
    from pathlib import Path

    checkout = Path(__file__).resolve().parents[1]
    home = Path(os.environ.get("PIKA_HOME") or checkout).expanduser()
    override = os.environ.get("PIKA_CONFIG")
    config = Path(override).expanduser() if override else home / "deploy/pika.toml"
    if override or config.is_file():
        # Workers run these commands independently of the installed LaunchAgents.
        sys.path.insert(0, str(checkout))
        from tools.pika_deploy_config import deployment_environment, read_toml

        for key, value in deployment_environment(read_toml(config)).items():
            os.environ.setdefault(key, value)
        global HOOK_ID
        HOOK_ID = os.environ.get("PIKA_WEBHOOK_ID", "").strip()
    if args.cmd == "status":
        import json

        path = home / ".pika-feishu" / "bridge.json"
        try:
            cfg = json.loads(path.read_text())
        except FileNotFoundError:
            cfg = {}
        print_status(path, cfg, "deepseek-flash")
        return
    import bridge

    return bridge.run_command(args)


def entrypoint():
    try:
        main()
    except (KeyboardInterrupt, BrokenPipeError):
        sys.exit(1)
    except Exception as exc:
        # HTTP and subprocess exceptions may contain credentials or message text.
        print(str(exc) if type(exc) is ValueError else type(exc).__name__, file=sys.stderr)
        sys.exit(1)


if __name__ == "__main__":
    entrypoint()
