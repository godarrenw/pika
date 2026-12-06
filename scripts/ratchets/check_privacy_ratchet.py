"""Reject private files and identifying values in the Git index and working tree."""

import os
from pathlib import Path
import subprocess
import sys

if __package__:
    from .ratchet_baseline import git
else:
    from ratchet_baseline import git


# Git grep uses extended regular expressions. Check for home directories on any Mac.
PATTERNS = {
    "Feishu ID": r"(ou|oc|on)_[[:xdigit:]]{16,}",
    "personal home path": r"/Users/[[:alnum:]_.-]+",
    "Feishu app ID": r"cli_[[:xdigit:]]{16,}",
    "API token": r"(^|[^[:alnum:]_])(sk-|gh[op]_)[[:alnum:]_][[:alnum:]_-]*",
}
NON_TEST = (
    ".",
    ":(exclude,glob)**/test_*.py",
    ":(exclude,glob)**/*_test.py",
    ":(exclude,glob)**/tests/**",
    ":(exclude,glob)**/conftest.py",
)
PRIVATE_PATHS = ("memory/", ".pika-feishu/", "deploy/pika.toml", ":(glob)**/local.*.plist")


def scan(root):
    errors = set()
    for name in git("ls-files", "-z", "--", *PRIVATE_PATHS, cwd=root).split(b"\0"):
        if name:
            errors.add(f"{os.fsdecode(name)}: private file is tracked")

    for rule, pattern in PATTERNS.items():
        # A staged secret may differ from a clean working copy, or vice versa.
        for flags in (["--cached"], []):
            result = subprocess.run(
                ["git", "grep", *flags, "--no-textconv", "-IlzE", "-e", pattern, "--", *NON_TEST],
                cwd=root,
                stdout=subprocess.PIPE,
                timeout=30,
            )
            if result.returncode not in (0, 1):
                result.check_returncode()
            for name in result.stdout.split(b"\0"):
                if name:
                    errors.add(f"{os.fsdecode(name)}: {rule}")
    return sorted(errors)


def main():
    try:
        root = Path(os.fsdecode(git("rev-parse", "--show-toplevel")).rstrip("\n"))
        errors = scan(root)
    except (OSError, subprocess.SubprocessError) as error:
        print(f"FAIL privacy: {error}", file=sys.stderr)
        return 1
    for message in errors:
        print(message, file=sys.stderr)
    print(f"{'FAIL' if errors else 'PASS'} privacy ({len(errors)} violations)", flush=True)
    return int(bool(errors))


if __name__ == "__main__":
    sys.exit(main())
