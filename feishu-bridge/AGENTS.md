# Feishu bridge

Run these commands from the worktree root with Python 3.13.

```sh
python3 scripts/check_changed.py
ruff check feishu-bridge
ruff format --check feishu-bridge
pytest feishu-bridge
```

The preflight runs changed tests and tests that directly import a changed
module. With no `origin/main`, it compares against `HEAD`. Use
`python3 scripts/check_changed.py --base=main` to include committed branch work.
Run the bridge suite when an event, callback, or persisted field changes meaning
for callers further up the chain.

- Name modules after what they own, such as `card_callbacks.py`. New files named
  `utils.py`, `helpers.py`, `common.py`, or `misc.py` fail the filename check.
- Build interactive cards with the shared Card 2.0 functions. Check the payload
  and replay behavior described in [Feishu card compatibility](../docs/agents-md-refs/feishu-card-compat.md).
- Use a temporary private directory and SQLite database in tests. Replace Feishu
  transport at the send boundary. See [test anti-patterns](../docs/agents-md-refs/test-antipatterns.md).
- Work in an isolated checkout. Restarting a live LaunchAgent requires explicit
  owner approval. Keep real credentials, database files, and chat IDs out of fixtures.
