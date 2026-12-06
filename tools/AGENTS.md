# Pika tools

Run these commands from the worktree root with Python 3.13.

```sh
python3 scripts/check_changed.py
ruff check tools
ruff format --check tools
pytest tools
```

When a tool changes a database row or callback consumed by the bridge, also run
the bridge test that exercises that handoff. To check committed branch work in
a checkout without `origin/main`, use `python3 scripts/check_changed.py --base=main`.

- Name a module after its job, such as `state_backup.py`. New files named
  `utils.py`, `helpers.py`, `common.py`, or `misc.py` fail the filename check.
- Give subprocess calls an explicit timeout. Surface failures callers need to
  act on and include the operation in the diagnostic.
- When a legacy module drops to 500 lines or fewer, retire its old ceiling with
  `python3 scripts/ratchets/check_max_lines_ratchet.py --prune`.
- Use temporary deployment roots and stub the external runner when testing
  patrol, delivery, or LaunchAgent operations. See [test anti-patterns](../docs/agents-md-refs/test-antipatterns.md).
- Keep verification in the worktree. Restarting a live LaunchAgent requires
  explicit owner approval, including through a bootstrap or recovery command.
