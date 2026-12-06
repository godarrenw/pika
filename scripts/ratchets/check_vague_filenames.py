"""Reject new Python modules with catch-all names."""

from pathlib import Path

if __package__:
    from .ratchet_baseline import run_check
else:
    from ratchet_baseline import run_check

VAGUE_NAMES = {"utils.py", "helpers.py", "common.py", "misc.py"}


def check(root, files, baseline):
    for name in files:
        if Path(name).name in VAGUE_NAMES and name not in baseline:
            yield f"{name}: choose a filename that describes the module's responsibility"


if __name__ == "__main__":
    raise SystemExit(run_check("vague-filenames", check))
