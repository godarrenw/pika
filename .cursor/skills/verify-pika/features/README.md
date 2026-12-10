# Pika verification map

This directory is the maintained source for verifying Pika's user-facing CLI, deployment preview, diagnostic, card fixture, and isolated state behaviors. Read this index before driving Pika, then follow the matching feature file.

## Baseline preconditions

- Initialize a disposable sandbox `$SANDBOX` and separate evidence directory `$EVIDENCE` using `.cursor/skills/verify-pika/scripts/pika-verify-sandbox.sh init "$SANDBOX"`.
- Run `.cursor/skills/verify-pika/scripts/pika-verify-sandbox.sh doctor "$SANDBOX"` and require `"status": "ok"` and exit code `0`.
- Keep all commands inside `.cursor/skills/verify-pika/scripts/pika-verify-sandbox.sh run "$SANDBOX" -- ...`.
- Never run against live `.pika-feishu/`, live `memory/`, or `~/Library/LaunchAgents`.

## Driving conventions

- Treat every command and flag literally.
- Store command transcripts, JSON reports, and rendered card artifacts under `$EVIDENCE`, never inside `$SANDBOX`.
- Verify mutations from an independent second read (for example `stat` + JSON read on disk, or `bridge.py status`, or `validate_card`).
- Remove `$SANDBOX` with `pika-verify-sandbox.sh cleanup "$SANDBOX"` after each run while preserving `$EVIDENCE`.

## Proof and skip reporting

- Record stdout, stderr, exit code, and the resulting on-disk artifact or second-view output for every sub-feature.
- Report an unreachable prerequisite (such as `lark_oapi` absent in the host Python or uninstalled plists during a dry-run) with the exact command and diagnostic; never mark a failing or skipped check as passed.

## Feature entry contract

Each feature file starts with an H1 title and one summary paragraph, followed by exactly four H2 sections in order: `Sub-features`, `How to get to it (user POV)`, `Driving it with pika-verify-sandbox.sh`, and `Gotchas`.

## Features

- [Bridge CLI configuration](./bridge-cli-config.md) covers `set-group` and `status` persistence and `0600` private permissions.
- [Deploy preview and doctor](./deploy-and-doctor.md) covers `deploy/bootstrap.sh --dry-run` and `tools/pika_doctor.py --json`.
- [Card fixture gallery](./card-fixtures.md) covers `render_fixtures.py` Card 2.0 validation and desktop/mobile HTML preview generation.
- [Experience and project state CLIs](./experience-and-project-state.md) covers `experience_learner.py` and `project_state.py` under isolated `memory/` storage.
