# Deploy preview and doctor

Deploy preview and doctor let an operator inspect generated LaunchAgent plists without installing them and run read-only health diagnostics against a deployment root and TOML config.

## Sub-features

- `bootstrap-dry-run` previews all three LaunchAgent plist destinations and `ProgramArguments` without writing plists or calling `launchctl`.
- `doctor-json` runs runtime, disk, private-directory permission, and LaunchAgent checks and emits structured JSON.

## How to get to it (user POV)

- Run `deploy/bootstrap.sh --dry-run --root <root> --config <pika.toml>` to preview LaunchAgent installation.
- Run `python3 tools/pika_doctor.py --root <root> --config <pika.toml> --json` to inspect deployment health.

## Driving it with pika-verify-sandbox.sh

Preconditions:

- `$SANDBOX` is initialized and `pika-verify-sandbox.sh doctor "$SANDBOX"` returned exit code `0`.
- No files exist in `"$SANDBOX/launchagents"`.

- **Dry-run bootstrap.** Preview LaunchAgent rendering without modifying disk or `launchctl`. Run `.cursor/skills/verify-pika/scripts/pika-verify-sandbox.sh run "$SANDBOX" --proof "$EVIDENCE/bootstrap-dry-run" -- deploy/bootstrap.sh --dry-run --root "$SANDBOX/root" --config "$SANDBOX/pika.toml"`. Exit code `0` prints three plist lines (`local.pika.feishu.plist`, `local.pika.sentinel.plist`, `local.pika.watchdog.plist`) inside `"$SANDBOX/launchagents"`, writes `.stdout`/`.stderr`/`.exit` proof files, and leaves `"$SANDBOX/launchagents"` empty.
- **Verify no side effects.** Confirm `"$SANDBOX/launchagents"` has zero files via `ls -A "$SANDBOX/launchagents"`.
- **Run doctor.** Execute read-only diagnostics. Run `.cursor/skills/verify-pika/scripts/pika-verify-sandbox.sh run "$SANDBOX" --proof "$EVIDENCE/doctor" -- python3 tools/pika_doctor.py --root "$SANDBOX/root" --config "$SANDBOX/pika.toml" --json` (expect exit code `1` before plists are installed, because `local.pika.*` plist files do not exist in `"$SANDBOX/launchagents"`).
- **Inspect doctor report.** Check `"$EVIDENCE/doctor.stdout"` contains checks for `python`, `sqlite`, `lark_oapi`, `urllib3`, `disk`, `private_permissions`, `sqlite_quick_check`, and the three `local.pika.*` entries, with `private_permissions` reporting `"status": "ok"`.

## Gotchas

- `pika_doctor.py` exits `1` when any check reports `"fail"`. In a dry-run-only sandbox where plists were not installed, the three `local.pika.*` plist checks report `"fail"` while runtime/disk/private checks report `"ok"` (or `"fail"` on `lark_oapi`/`urllib3` if the configured Python lacks those packages).
- Passing `--live` to `pika_doctor.py` queries `launchctl print` for the user's real GUI domain; omit `--live` during isolated verification.
