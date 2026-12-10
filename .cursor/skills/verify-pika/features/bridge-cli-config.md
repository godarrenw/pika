# Bridge CLI configuration

Bridge CLI configuration lets an operator bind a Feishu group ID into private state without starting the WebSocket daemon and inspect configuration readiness via `bridge.py status`.

## Sub-features

- `bridge-status-initial` reports unconfigured/unbound state before setup.
- `bridge-set-group` validates and writes `bridge.json` atomically with `0600` permissions.
- `bridge-status-configured` reflects `group_configured: true` and `private_mode: true` after `set-group`.

## How to get to it (user POV)

- Run `python3 feishu-bridge/bridge.py status` from the checkout to inspect binding and permission status.
- Run `python3 feishu-bridge/bridge.py set-group <chat_id>` to configure the target Feishu group.

## Driving it with pika-verify-sandbox.sh

Preconditions:

- `$SANDBOX` is initialized and `pika-verify-sandbox.sh doctor "$SANDBOX"` returned exit code `0`.
- `"$SANDBOX/root/.pika-feishu/bridge.json"` does not exist yet.

- **Initial status.** Check pre-configuration status. Run `.cursor/skills/verify-pika/scripts/pika-verify-sandbox.sh run "$SANDBOX" -- python3 feishu-bridge/bridge.py status > "$EVIDENCE/bridge-status-before.json" && cat "$EVIDENCE/bridge-status-before.json"`. Exit code `0` prints JSON with `"group_configured": false` and `"private_mode": false`.
- **Bind group.** Configure a synthetic Feishu group ID. Run `.cursor/skills/verify-pika/scripts/pika-verify-sandbox.sh run "$SANDBOX" -- python3 feishu-bridge/bridge.py set-group oc_verifyPikaGroup`. Exit code `0` creates `"$SANDBOX/root/.pika-feishu/bridge.json"`.
- **Verify persisted status.** Re-run status from the CLI. Run `.cursor/skills/verify-pika/scripts/pika-verify-sandbox.sh run "$SANDBOX" -- python3 feishu-bridge/bridge.py status > "$EVIDENCE/bridge-status-after.json" && cat "$EVIDENCE/bridge-status-after.json"`. Exit code `0` reports `"group_configured": true`, `"private_mode": true`, and `"all_joined": false`.
- **Independent on-disk check.** Inspect the file mode and stored JSON directly: run `python3 -c 'import json, os, stat; p=os.environ["SANDBOX"]+"/root/.pika-feishu/bridge.json"; print(oct(stat.S_IMODE(os.stat(p).st_mode)), json.loads(open(p).read()))'` (with `SANDBOX="$SANDBOX"` exported). It prints `0o600` and `{'group': 'oc_verifyPikaGroup'}`.

## Gotchas

- `bridge.py set-group` requires `oc_` followed strictly by `[0-9a-zA-Z]+` with no underscores after `oc_`.
- `bridge.py status` prints `selector: "deepseek-flash"` and reads `bridge_settings.PRIVATE`; `PIKA_HOME` must point at `"$SANDBOX/root"` so real `.pika-feishu/` is never touched.
