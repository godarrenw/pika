"""Run every ratchet, reporting all failures before exiting."""

from pathlib import Path
import subprocess
import sys

CHECKS = (
    "check_privacy_ratchet.py",
    "check_max_lines_ratchet.py",
    "check_bare_except_ratchet.py",
    "check_subprocess_timeout_ratchet.py",
    "check_vague_filenames.py",
    "check_flaky_test_ratchet.py",
)


def main():
    directory = Path(__file__).resolve().parent
    failed = 0
    for script in CHECKS:
        try:
            result = subprocess.run([sys.executable, directory / script], timeout=180)
            failed += result.returncode != 0
        except subprocess.TimeoutExpired:
            print(f"FAIL {script} timed out", file=sys.stderr)
            failed += 1
    print(f"{len(CHECKS) - failed}/{len(CHECKS)} ratchets passed")
    return int(bool(failed))


if __name__ == "__main__":
    raise SystemExit(main())
