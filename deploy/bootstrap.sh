#!/bin/bash
set -euo pipefail

repo_root="$(CDPATH= cd -- "$(dirname -- "${BASH_SOURCE[0]}")/.." && pwd -P)"
exec "${PIKA_PYTHON:-python3}" -B "$repo_root/tools/pika_launchagents.py" install "$@"
