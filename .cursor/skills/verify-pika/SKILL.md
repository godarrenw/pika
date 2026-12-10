---
name: verify-pika
description: "Drive and verify Pika's bridge CLI, LaunchAgent deployment preview, doctor checks, card fixture gallery, and memory/project CLIs inside an isolated disposable sandbox without touching live .pika-feishu state or LaunchAgents. Use when asked to verify Pika CLI, card, doctor, or state behaviors end-to-end."
---

# Verify Pika

Drive Pika's user-facing operator and CLI surfaces inside a disposable sandbox so every run uses synthetic Feishu identifiers, an isolated `.pika-feishu` directory, and a temporary `HOME` without risking live daemon state or personal records.

## Launch

Pika's verified local surfaces are short-lived CLIs and dry-run/offline renderers; do not start `bridge.py listen` or touch live `~/Library/LaunchAgents`. Bootstrap an isolated sandbox once per verification run using `scripts/pika-verify-sandbox.sh`:

```sh
SANDBOX="$(mktemp -d "${TMPDIR:-/tmp}/pika-verify.XXXXXX")"
EVIDENCE="$(mktemp -d "${TMPDIR:-/tmp}/pika-evidence.XXXXXX")"
.cursor/skills/verify-pika/scripts/pika-verify-sandbox.sh init "$SANDBOX"
```

The sandbox creates:
- `"$SANDBOX/root/.pika-feishu"` (`0700`) and symlinks `feishu-bridge`, `tools`, `deploy` to this checkout so `PIKA_HOME="$SANDBOX/root"` resolves all scripts while keeping every state write inside `"$SANDBOX"`.
- `"$SANDBOX/pika.toml"` with synthetic identifiers (`cli_verifyPikaApp`, `ou_verifyPikaBot`, `ou_verifyPikaOwner`, `oc_verifyPikaDm`, `oc_verifyPikaCmd`) and `launchagents_dir = "$SANDBOX/launchagents"`.

If two verification runs execute concurrently, give each run a distinct `$SANDBOX` and `$EVIDENCE` directory; two runs never share state.

## Doctor

Run the sandbox preflight before driving any feature:

```sh
.cursor/skills/verify-pika/scripts/pika-verify-sandbox.sh doctor "$SANDBOX"
```

Ready means exit code `0` and JSON output with `"status": "ok"`, `"errors": []`, and `"pika_home": "$SANDBOX/root"`. If `doctor` fails, stop and fix the sandbox setup before running Pika commands.

## Drive

Run every Pika CLI inside the sandbox wrapper so `HOME`, `PIKA_HOME`, `PIKA_CONFIG`, `LARKSUITE_CLI_CONFIG_DIR`, `PIKA_LAUNCHAGENTS_DIR`, and synthetic `PIKA_*` identity variables stay isolated (inherited `PIKA_*` and `LARKSUITE_*` variables are cleared before execution):

```sh
.cursor/skills/verify-pika/scripts/pika-verify-sandbox.sh run "$SANDBOX" [--proof "$EVIDENCE/<name>"] -- <command...>
```

Passing `--proof "$EVIDENCE/<name>"` saves `.stdout`, `.stderr`, and `.exit` artifacts while preserving the command's real exit code.

Follow the mapped journeys in [`features/README.md`](features/README.md):
- [`features/bridge-cli-config.md`](features/bridge-cli-config.md) — group binding, `0600` private permissions, and `bridge.py status` JSON output.
- [`features/deploy-and-doctor.md`](features/deploy-and-doctor.md) — `deploy/bootstrap.sh --dry-run` and `tools/pika_doctor.py --json`.
- [`features/card-fixtures.md`](features/card-fixtures.md) — `scripts/card_fixtures/render_fixtures.py` Card 2.0 validation and gallery HTML/JSON generation.
- [`features/experience-and-project-state.md`](features/experience-and-project-state.md) — `tools/experience_learner.py` and `tools/project_state.py` isolation under `"$SANDBOX/root/memory"`.

## Evidence

- Store all proof files outside `"$SANDBOX"` inside `"$EVIDENCE"` so cleanup never deletes evidence.
- Capture both the command output (stdout/stderr + exit code) and a second independent check of persisted state (for example, `bridge.json` permissions/contents on disk after `bridge.py set-group`, or rendered JSON files after `render_fixtures.py`).
- Never relax a check when an external prerequisite (such as `lark_oapi` or installed plists in a fresh sandbox) fails; report the exact failing check name and status honestly.

## Cleanup

Tear down only the sandbox directory after capturing all evidence in `"$EVIDENCE"`:

```sh
.cursor/skills/verify-pika/scripts/pika-verify-sandbox.sh cleanup "$SANDBOX"
```

`cleanup` verifies the `.pika-verify-sandbox` sentinel before deleting `"$SANDBOX"` and never removes `"$EVIDENCE"` or anything outside `"$SANDBOX"`. Run `cleanup` after failed attempts as well.

## Helpers

- [`.cursor/skills/verify-pika/scripts/pika-verify-sandbox.sh`](scripts/pika-verify-sandbox.sh): executable wrapper exposing `init`, `doctor`, `run`, and `cleanup`.

## Boundaries

- Never invoke `deploy/bootstrap.sh` without `--dry-run`, `launchctl kickstart`, or `bridge.py listen` against a live machine without explicit owner approval.
- Never point `PIKA_HOME`, `PIKA_CONFIG`, or `--root` at the live checkout's `.pika-feishu/` or `memory/` directories.
