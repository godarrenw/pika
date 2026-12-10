#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(CDPATH= cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd -P)"
REPO_ROOT="$(CDPATH= cd -- "$SCRIPT_DIR/../../../.." && pwd -P)"

usage() {
    cat <<'EOF'
Usage:
  pika-verify-sandbox.sh init <sandbox-dir>
  pika-verify-sandbox.sh doctor <sandbox-dir>
  pika-verify-sandbox.sh run <sandbox-dir> [--proof <prefix>] -- <command...>
  pika-verify-sandbox.sh cleanup <sandbox-dir>
EOF
}

resolve_abs() {
    python3 -c 'import os, sys; print(os.path.abspath(sys.argv[1]))' "$1"
}

require_sandbox() {
    local sandbox="$1"
    if [ -L "$sandbox" ] || [ ! -d "$sandbox" ]; then
        echo "Not a valid sandbox directory: $sandbox" >&2
        exit 2
    fi
    if [ -L "$sandbox/.pika-verify-sandbox" ] || [ ! -f "$sandbox/.pika-verify-sandbox" ]; then
        echo "Not an initialized pika verification sandbox: $sandbox" >&2
        exit 2
    fi
    if [ "$(cat "$sandbox/.pika-verify-sandbox")" != "$REPO_ROOT" ]; then
        echo "Sandbox belongs to a different checkout: $sandbox" >&2
        exit 2
    fi
}

cmd_init() {
    [ $# -eq 1 ] || { usage >&2; exit 2; }
    local raw_target="$1"
    python3 - "$raw_target" <<'PY'
import os, sys
raw = sys.argv[1]
abs_path = os.path.abspath(raw.rstrip("/") or "/")
if os.path.islink(abs_path):
    raise SystemExit(f"Refusing symlink sandbox path: {raw}")
if os.path.lexists(abs_path):
    if not os.path.isdir(abs_path):
        raise SystemExit(f"Sandbox path exists and is not a directory: {raw}")
    with os.scandir(abs_path) as it:
        if any(it):
            raise SystemExit(f"Sandbox directory must be empty: {raw}")
PY
    local sandbox
    sandbox="$(resolve_abs "$raw_target")"
    local py_bin="${PIKA_VERIFY_PYTHON:-}"
    if [ -z "$py_bin" ]; then
        py_bin="$(command -v python3)"
    fi
    if [ ! -x "$py_bin" ]; then
        echo "Python interpreter not executable: $py_bin" >&2
        exit 2
    fi
    mkdir -p "$sandbox"
    chmod 0700 "$sandbox"
    printf '%s\n' "$REPO_ROOT" > "$sandbox/.pika-verify-sandbox"
    mkdir -p "$sandbox/home" "$sandbox/launchagents" "$sandbox/root/.pika-feishu" \
        "$sandbox/root/memory/learnings" "$sandbox/root/memory/projects"
    chmod 0700 "$sandbox/root/.pika-feishu"

    for name in feishu-bridge tools deploy; do
        ln -sfn "$REPO_ROOT/$name" "$sandbox/root/$name"
    done

    python3 - "$sandbox" "$REPO_ROOT" "$py_bin" <<'PY'
import json, sys, tomllib
from pathlib import Path

sandbox, repo, py_bin = sys.argv[1:4]
cfg_path = Path(sandbox) / "pika.toml"
content = "\n".join([
    "[deployment]",
    f"python = {json.dumps(py_bin, ensure_ascii=False)}",
    f"launchagents_dir = {json.dumps(f'{sandbox}/launchagents', ensure_ascii=False)}",
    "min_free_mib = 128",
    "",
    "[environment]",
    'PIKA_FEISHU_APP_ID = "cli_verifyPikaApp"',
    'PIKA_BOT_OPEN_ID = "ou_verifyPikaBot"',
    'PIKA_OWNER_OPEN_ID = "ou_verifyPikaOwner"',
    'PIKA_OWNER_DM_CHAT_ID = "oc_verifyPikaDm"',
    'PIKA_COMMAND_CHAT_ID = "oc_verifyPikaCmd"',
    'PIKA_INBOX_CHAT_ID = ""',
    "",
])
tomllib.loads(content)
cfg_path.write_text(content, encoding="utf-8")
print(json.dumps({
    "status": "initialized",
    "sandbox": sandbox,
    "repo_root": repo,
    "pika_home": f"{sandbox}/root",
    "pika_config": str(cfg_path),
    "launchagents_dir": f"{sandbox}/launchagents",
    "python": py_bin,
}, indent=2))
PY
}

cmd_doctor() {
    [ $# -eq 1 ] || { usage >&2; exit 2; }
    local sandbox
    sandbox="$(resolve_abs "$1")"
    require_sandbox "$sandbox"
    python3 - "$sandbox" "$REPO_ROOT" <<'PY'
import json, os, stat, sys
from pathlib import Path

sandbox = Path(sys.argv[1])
repo_root = Path(sys.argv[2]).resolve()
pika_home = sandbox / "root"
private_dir = pika_home / ".pika-feishu"
config_path = sandbox / "pika.toml"
errors = []

if not config_path.is_file():
    errors.append("missing pika.toml")
if not (pika_home / "feishu-bridge" / "bridge.py").is_file():
    errors.append("missing bridged checkout entry point")
try:
    st = private_dir.lstat()
    if stat.S_ISLNK(st.st_mode) or not stat.S_ISDIR(st.st_mode):
        errors.append(".pika-feishu must be a real directory")
    elif (st.st_mode & 0o777) != 0o700:
        errors.append(f".pika-feishu mode is {st.st_mode & 0o777:04o}, expected 0700")
except FileNotFoundError:
    errors.append("missing .pika-feishu")

cfg_text = config_path.read_text(encoding="utf-8") if config_path.is_file() else ""
if "Library/LaunchAgents" in cfg_text:
    errors.append("pika.toml must not target ~/Library/LaunchAgents")
if str(repo_root / ".pika-feishu") in cfg_text:
    errors.append("pika.toml must not point at repo .pika-feishu")

payload = {
    "status": "ok" if not errors else "fail",
    "sandbox": str(sandbox),
    "pika_home": str(pika_home),
    "pika_config": str(config_path),
    "private_dir": str(private_dir),
    "errors": errors,
}
print(json.dumps(payload, indent=2))
raise SystemExit(1 if errors else 0)
PY
}

cmd_run() {
    [ $# -ge 3 ] || { usage >&2; exit 2; }
    local sandbox
    sandbox="$(resolve_abs "$1")"
    shift
    local proof=""
    if [ "${1:-}" = "--proof" ]; then
        [ $# -ge 4 ] || { usage >&2; exit 2; }
        proof="$(resolve_abs "$2")"
        shift 2
    fi
    [ "${1:-}" = "--" ] || { usage >&2; exit 2; }
    shift
    [ $# -ge 1 ] || { usage >&2; exit 2; }
    require_sandbox "$sandbox"
    (
        cd "$REPO_ROOT"
        for var in $(env | awk -F= '/^(PIKA_|LARKSUITE_)[A-Za-z0-9_]*=/{print $1}'); do
            unset "$var"
        done
        export HOME="$sandbox/home"
        export PIKA_HOME="$sandbox/root"
        export PIKA_CONFIG="$sandbox/pika.toml"
        export LARKSUITE_CLI_CONFIG_DIR="$sandbox/root/.pika-feishu"
        export PIKA_LAUNCHAGENTS_DIR="$sandbox/launchagents"
        export PIKA_FEISHU_APP_ID="cli_verifyPikaApp"
        export PIKA_BOT_OPEN_ID="ou_verifyPikaBot"
        export PIKA_OWNER_OPEN_ID="ou_verifyPikaOwner"
        export PIKA_OWNER_DM_CHAT_ID="oc_verifyPikaDm"
        export PIKA_COMMAND_CHAT_ID="oc_verifyPikaCmd"
        export PIKA_INBOX_CHAT_ID=""
        if [ -n "$proof" ]; then
            mkdir -p "$(dirname "$proof")"
            set +e
            "$@" >"${proof}.stdout" 2>"${proof}.stderr"
            rc=$?
            set -e
            printf '%s\n' "$rc" > "${proof}.exit"
            cat "${proof}.stdout"
            cat "${proof}.stderr" >&2
            exit "$rc"
        fi
        "$@"
    )
}

cmd_cleanup() {
    [ $# -eq 1 ] || { usage >&2; exit 2; }
    local sandbox
    sandbox="$(resolve_abs "$1")"
    require_sandbox "$sandbox"
    rm -rf -- "$sandbox"
}

[ $# -ge 1 ] || { usage >&2; exit 2; }
sub="$1"
shift
case "$sub" in
    init) cmd_init "$@" ;;
    doctor) cmd_doctor "$@" ;;
    run) cmd_run "$@" ;;
    cleanup) cmd_cleanup "$@" ;;
    *) usage >&2; exit 2 ;;
esac
