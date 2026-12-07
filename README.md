# Pika

Pika connects a Feishu bot to Orca on macOS. When the designated Feishu user mentions the bot in a configured group, the bridge sends the request to an Orca conversation. It records the conversation and chat in SQLite so it can deliver the reply back to that group. The sentinel watches project deadlines, Orca workers and service health. If connected to a local Feishu or recording archive, it can post messages that need a reply as interactive cards in a designated inbox group. The watchdog checks service health and can restart the bridge when it stops receiving events.

## What stays private

Git contains the bridge, tools, tests and deployment templates. Each installation keeps its personal instructions and project notes in `memory/`, its bot profile, conversation database and logs in `.pika-feishu/`, and its service settings in `deploy/pika.toml`. Git ignores all three and the installed `local.*.plist` files.

When opening an existing private deployment to the public, export the reviewed commit with `git archive HEAD` and initialize a **new repository** from that snapshot. Making the original repository public also exposes private files in earlier commits, branches and tags.

## Set up on macOS

Install Orca and make `lark-cli` available at `/opt/homebrew/bin/lark-cli`. From the checkout, create a private bot profile directory and a Python environment.

```sh
umask 077
mkdir -p .pika-feishu
python3.13 -m venv "$HOME/.venvs/pika"
. "$HOME/.venvs/pika/bin/activate"
python -m pip install lark-oapi urllib3
cp deploy/pika.example.toml deploy/pika.toml
```

In `deploy/pika.toml`, set `deployment.python` to the virtual environment's Python. Under `[environment]`, enter the app ID, the bot's open ID and the Feishu open ID of the person authorized to start conversations. Get both open IDs in the context of the same app. Leave the optional chat IDs empty for a single-group setup.

The `set-group` command below selects the group where Pika listens. The person identified by `PIKA_OWNER_OPEN_ID` and an optional delegate identified by `PIKA_DELEGATE_OPEN_ID` can start a Feishu thread by mentioning the bot. Other members can ask questions in that thread without mentioning it again. Use `PIKA_COMMAND_CHAT_ID` for a group where the owner can give instructions without a mention. Use `PIKA_INBOX_CHAT_ID` for a group that receives review cards. In either group, the bridge accepts requests only from the configured owner. An empty inbox ID disables inbox-card delivery.

Enable long-connection events on the Feishu app, subscribe to incoming messages (`im.message.receive_v1`) and grant the bot permission to receive mentions and send replies. Add it to your group. Initialize the local CLI profile named `pika` with that app's credentials. If the CLI stores the secret in Keychain, also create `.pika-feishu/direct_credentials.json` with fields `app_id` and `app_secret` and permissions `0600` so the bridge can open its WebSocket.

```sh
LARKSUITE_CLI_CONFIG_DIR="$PWD/.pika-feishu" lark-cli config init --name pika
python feishu-bridge/bridge.py set-group '<your Feishu group chat ID>'
deploy/bootstrap.sh --dry-run
```

When the preview shows the intended checkout and Python, run `deploy/bootstrap.sh` to start the bridge, sentinel and watchdog. Bootstrap sets `PIKA_HOME` to that checkout. Commands such as `bridge.py reply` also read `deploy/pika.toml` there, so replies from Orca use the same identities. Explicit environment variables take precedence for standalone commands. If you keep the TOML elsewhere, pass its path to bootstrap with `--config` and set `PIKA_CONFIG` to that path for bridge reply and status commands.

Run `python tools/pika_doctor.py --live` and check for exit code 0. As the owner, mention the bot in the group and check that its reply arrives there. For a move from another Mac, follow the [migration guide](deploy/MIGRATION.md).

## Local CI

With Python 3.13 active, run these commands from the checkout.

```sh
python -m pip install ruff==0.15.10 mypy==1.15.0 pytest==9.0.3
ruff check
ruff format --check
mypy
python3 scripts/ratchets/run_all.py
python3 scripts/check_changed.py
pytest
```

The checks in `run_all.py` enforce repository rules, including scanning tracked production code, docs and configuration for private identifiers and credentials, and preventing new flaky sleep or sub-second wall-clock timing assertions in tests. The changed-file check selects affected tests using the merge base with `origin/main`, falling back to `HEAD`. Use `--base=<branch>` to select a different base.

To enable the optional repo-local pre-commit hook on a trusted checkout (runs `ruff`, `mypy`, and `scripts/ratchets/run_all.py` against an isolated snapshot of the Git index without altering working-tree files or global git config):

```sh
python3 scripts/check_changed.py --install-hooks
# Refuses to overwrite existing core.hooksPath or custom .git/hooks/* unless --force is passed.
# If --force replaced an existing local core.hooksPath, run the rollback command printed by the installer;
# otherwise disable anytime with: git config --local --unset core.hooksPath
```

You can also run the staged index check manually with `python3 scripts/check_changed.py --staged`.
