# Experience and project state CLIs

Experience and project state CLIs let Pika distill and recall working lessons in JSONL and inspect project tracking records stored under a specified root's `memory/` subtree.

## Sub-features

- `experience-distill-and-recall` appends a sanitized lesson to `<root>/memory/learnings/lessons.jsonl` and retrieves it via keyword recall.
- `project-state-dashboard` reads `<root>/memory/projects/*.json` and prints dashboard and list summaries without mutating live `memory/`.

## How to get to it (user POV)

- Run `python3 tools/experience_learner.py --root <root> distill ...` and `recall <query>`.
- Run `python3 tools/project_state.py --root <root> list` and `dashboard`.

## Driving it with pika-verify-sandbox.sh

Preconditions:

- `$SANDBOX` is initialized and `pika-verify-sandbox.sh doctor "$SANDBOX"` returned exit code `0`.
- `"$SANDBOX/root/memory/learnings"` and `"$SANDBOX/root/memory/projects"` exist and are empty.

- **Distill a synthetic lesson.** Run `.cursor/skills/verify-pika/scripts/pika-verify-sandbox.sh run "$SANDBOX" -- python3 tools/experience_learner.py --root "$SANDBOX/root" distill --domain verification --trigger "run isolated cli test" --lesson "pass --root to keep lessons inside sandbox" --tag sandbox > "$EVIDENCE/lesson-distill.json" && cat "$EVIDENCE/lesson-distill.json"`. Exit code `0` prints the created lesson JSON and appends one line to `"$SANDBOX/root/memory/learnings/lessons.jsonl"`.
- **Recall from a fresh command.** Run `.cursor/skills/verify-pika/scripts/pika-verify-sandbox.sh run "$SANDBOX" -- python3 tools/experience_learner.py --root "$SANDBOX/root" recall "isolated cli sandbox" --format json > "$EVIDENCE/lesson-recall.json" && cat "$EVIDENCE/lesson-recall.json"`. Exit code `0` returns the distilled record in JSON.
- **Inspect project dashboard.** Run `.cursor/skills/verify-pika/scripts/pika-verify-sandbox.sh run "$SANDBOX" -- python3 tools/project_state.py --root "$SANDBOX/root" dashboard > "$EVIDENCE/project-dashboard.txt" && cat "$EVIDENCE/project-dashboard.txt"`. Exit code `0` prints the empty sandbox dashboard (`项目看板 · 0 个项目`) without touching live `memory/`.

## Gotchas

- `--root` is a top-level flag BEFORE the subcommand (`experience_learner.py --root <dir> recall ...`, not `recall ... --root <dir>`).
- Both tools resolve paths relative to `<root>/memory/...`; pass `"$SANDBOX/root"`, not `"$SANDBOX/root/memory"`, otherwise records land in `<root>/memory/memory/...`.
- `experience_learner.py` rejects text matching credential or absolute path heuristics (`contains_credentials`); keep synthetic lessons free of path-like or token-like strings.
