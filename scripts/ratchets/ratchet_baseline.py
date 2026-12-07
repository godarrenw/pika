"""Shared discovery and comparison for Pika's Python ratchets."""

import argparse
import ast
from collections import Counter
import hashlib
import json
import os
from pathlib import Path
import subprocess
import sys


def git(*args, cwd=None):
    return subprocess.run(["git", *args], cwd=cwd, check=True, stdout=subprocess.PIPE, timeout=30).stdout


def python_files(root):
    # Respect the same ignore rules as git status, including private daemon state.
    output = git("ls-files", "-z", "--cached", "--others", "--exclude-standard", "--", "*.py", cwd=root)
    paths = sorted({os.fsdecode(name) for name in output.split(b"\0") if name})
    return [name for name in paths if (root / name).is_file() and not (root / name).is_symlink()]


def scoped_nodes(tree, scope=()):
    if isinstance(tree, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
        scope = (*scope, tree.name)
    yield scope, tree
    for child in ast.iter_child_nodes(tree):
        yield from scoped_nodes(child, scope)


def signature(scope, *nodes):
    # Line numbers change when unrelated code moves. The enclosing function and
    # normalized expression distinguish a new violation from the existing one.
    # Python 3.13 changed ast.dump's default representation of empty lists.
    options = {"show_empty": True} if sys.version_info >= (3, 13) else {}
    expression = "\n".join(ast.dump(node, **options) for node in nodes)
    digest = hashlib.sha256(expression.encode()).hexdigest()[:16]
    return f"{'.'.join(scope) or '<module>'} {digest}"


def occurrence_errors(root, files, baseline, occurrences, advice):
    for name in files:
        tree = ast.parse((root / name).read_bytes(), filename=name)
        seen = Counter()
        for line, identity in occurrences(tree):
            seen[identity] += 1
            if seen[identity] > baseline.get(name, {}).get(identity, 0):
                yield f"{name}:{line}: {advice}"


def run_check(name, check, *, prune=None):
    parser = argparse.ArgumentParser(description=f"Check the {name} baseline.")
    if prune:
        parser.add_argument("--prune", action="store_true", help="remove ceilings for deleted or compliant files")
    args = parser.parse_args()
    try:
        root = Path(os.fsdecode(git("rev-parse", "--show-toplevel")).rstrip("\n"))
        path = root / "config" / "ratchet-baselines" / f"{name}.json"
        baseline = json.loads(path.read_text(encoding="utf-8"))
        files = python_files(root)
        errors = list(check(root, files, baseline))
        if prune and args.prune:
            baseline = prune(root, files, baseline)
            path.write_text(json.dumps(baseline, indent=2, sort_keys=True) + "\n", encoding="utf-8")
    except (OSError, ValueError, SyntaxError, subprocess.SubprocessError) as error:
        errors = [str(error)]
    for message in errors:
        print(message, file=sys.stderr)
    print(f"{'FAIL' if errors else 'PASS'} {name}", flush=True)
    return int(bool(errors))
