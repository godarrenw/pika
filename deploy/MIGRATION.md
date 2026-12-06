# Move Pika to a clean Mac

Budget **4 minutes 30 seconds** for the cutover. Before starting the clock, prepare the checkout, Python environment, authenticated Lark command-line tool (`lark-cli`), Orca, and a private backup on the target Mac. Run from a Terminal in the target user's macOS desktop session.

| Stage | Budget | Success check |
| --- | ---: | --- |
| Restore state and select Python | 1:15 | State is private and the selected Python imports both packages |
| Preview and install | 1:00 | All three LaunchAgents are loaded |
| Check the deployment and send a test message | 2:15 | Doctor exits `0` and Feishu receives a reply |

## Prepare Python

Select a Python 3.11 or newer build with a fixed SQLite library. Install the packages into a virtual environment if you staged a base interpreter. The commands use Python 3.13 as an example.

```sh
python3.13 -m venv "$HOME/.venvs/pika"
PIKA_PYTHON="$HOME/.venvs/pika/bin/python"
"$PIKA_PYTHON" -m pip install lark-oapi urllib3
"$PIKA_PYTHON" -B -c 'import lark_oapi, sqlite3, urllib3; print(sqlite3.sqlite_version)'
```

Use SQLite 3.51.3 or newer, or a release with the fix for corruption in write-ahead logging. [SQLite fix and backports](https://www.sqlite.org/wal.html#walresetbug)

## Restore state and select Python

Before taking the final copy, stop any loaded Pika jobs on the source and target. In each installation's macOS desktop session, run `launchctl bootout "gui/$(id -u)/<label>"` for each loaded job. Use the labels `local.pika.feishu`, `local.pika.sentinel`, and `local.pika.watchdog`. Unloading the bridge stops Feishu intake and recovery polling for that installation.

Restore the private `deploy/pika.toml`, `MEMORY.md`, `memory/` and `.pika-feishu/` backups at the checkout root, including `bridge.json` and the SQLite sidecar files. When migrating from a deployment with hardcoded IDs, populate the private environment settings from the source configuration before cutover. Use mode `0700` for state directories and `0600` for files. If the source used Keychain, provision credentials for the target user before cutover. The bridge currently invokes `lark-cli` at `/opt/homebrew/bin/lark-cli`.

When upgrading from schema 20261211, take a consistent private database snapshot while the jobs are stopped. Keep both installations stopped during the state restore.

## Preview and install

The dry run leaves the jobs stopped. The install starts the target jobs and resumes Feishu intake and recovery polling. Leave the source jobs stopped.

```sh
export PIKA_PYTHON
deploy/bootstrap.sh --dry-run
deploy/bootstrap.sh
```

The default configuration uses the current checkout, the selected Python, and the user's `Library/LaunchAgents` directory. To change the deployment settings, copy `deploy/pika.example.toml`, edit the copy, and pass `--config "$config"` to both bootstrap and doctor. Rerunning bootstrap leaves matching jobs loaded. On a failed install it restores the prior plists and loaded jobs. If macOS also rejects the rollback, bootstrap prints the recovery directory.

## Verify the target

```sh
"$PIKA_PYTHON" -B tools/pika_doctor.py --live --json
```

Run this check and the smoke test after the target jobs have started. Exit `0` means the checks passed, `1` means a deployment check failed, and `2` means the arguments or configuration are invalid. `--live` compares installed and loaded arguments. Send one test message to the Feishu bot and look for its reply to verify that credentials and event delivery work.

For a bridge that fails the smoke test, use the bridge log (`.pika-feishu/listener.log`) and doctor output to diagnose it. If the target cannot take traffic, unload its three jobs as described above and follow the recovery steps below.

## Rollback and recovery

If you abandon the move before starting the target jobs, resume the source using its current state. Restore the pre-upgrade snapshot only if both installations are stopped and you can confirm that no standalone Pika commands or in-flight Orca work changed state or accepted new work since the snapshot.

Once any target job has started, use the current state for recovery. Existing work can still send Feishu drafts or submit Orca commands, including compaction. An accepted smoke-test message also counts as new work even if it received no reply.

Stop the jobs before moving or repairing state. Use a bridge release that supports the current database schema. If you move back to the source Mac, carry back the complete private state. Include `MEMORY.md`, `memory/`, and the full `.pika-feishu/` directory with `bridge.sqlite`, the inbox card and draft state in `nerve_state.sqlite`, the approval state in `patrol_state.sqlite`, and any SQLite sidecars. Carry over changes to the private configuration and any state stored outside the checkout, using paths and credentials for the destination Mac.

Keep both sets of jobs and standalone Pika commands stopped during the copy. Before restarting the source jobs, confirm that no standalone Pika command or in-flight Orca work wrote state or accepted additional work since the copy. Check Orca history, queues, and Feishu delivery receipts for unresolved work. Reconcile any later changes into the source state before restarting its jobs.
