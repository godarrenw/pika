"""New Python files have a 500-line budget; older large files have individual ceilings."""

if __package__:
    from .ratchet_baseline import run_check
else:
    from ratchet_baseline import run_check

LIMIT = 500


def line_count(path):
    # Count physical lines, including a final line without a newline.
    with path.open(encoding="latin-1") as source:
        return sum(1 for _ in source)


def check(root, files, baseline):
    for name in files:
        lines = line_count(root / name)
        limit = baseline.get(name, LIMIT)
        if lines > limit:
            yield f"{name}: {lines} lines exceeds the ceiling of {limit}. Split out a focused module."


def prune(root, files, baseline):
    return {name: limit for name, limit in baseline.items() if name in files and line_count(root / name) > LIMIT}


if __name__ == "__main__":
    raise SystemExit(run_check("max-lines", check, prune=prune))
