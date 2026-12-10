"""Build a transitive Python import graph for Pika test selection."""

from __future__ import annotations

import ast
from collections import defaultdict, deque
from collections.abc import Iterable
from dataclasses import dataclass
import hashlib
import json
import os
from pathlib import Path
import tempfile


TEST_DIRS: tuple[str, ...] = ("feishu-bridge", "tools", "scripts")
TIMED_SUITES: frozenset[str] = frozenset(
    {"test_wave2c_bridge_core.py", "test_wave2c_cards_orca.py", "test_wave2c_sentinel_perf.py"}
)
MACOS_SMOKE_TESTS: tuple[Path, ...] = (Path("tools/test_pika_deploy.py"), Path("tools/test_runtime_hygiene.py"))
MACOS_PR_TRIGGER_TESTS: frozenset[Path] = frozenset({Path("tools/test_pika_deploy.py")})

GLOBAL_TRIGGER_FILENAMES: frozenset[str] = frozenset(
    {"conftest.py", "pyproject.toml", "pytest.ini", "setup.cfg", "tox.ini"}
)
GLOBAL_TRIGGER_PREFIXES: tuple[Path, ...] = (
    Path("scripts/ratchets"),
    Path("config/ratchet-baselines"),
    Path(".github/workflows"),
    Path(".githooks"),
)
GLOBAL_TRIGGER_EXACT: frozenset[Path] = frozenset({Path("scripts/check_changed.py"), Path("scripts/import_graph.py")})

INDIRECT_MODULE_EDGES: dict[Path, tuple[Path, ...]] = {
    Path("feishu-bridge/orca_runtime.py"): (Path("tools/event_watcher.py"),),
}
INDIRECT_FILE_TO_TESTS: dict[Path, tuple[Path, ...]] = {
    Path("deploy/bootstrap.sh"): (Path("tools/test_pika_deploy.py"),),
    Path("tools/outbound-bin/lark-cli"): (Path("tools/test_net_resilience.py"),),
    Path("scripts/card_fixtures/preview.css"): (Path("scripts/card_fixtures/test_card_fixtures.py"),),
    Path("feishu-bridge/prompt_modules/dispatch.md"): (Path("feishu-bridge/test_issue1_background_queue.py"),),
}
POLICY_LINT_TEST = Path("tools/test_pika_policy_lint.py")
_POLICY_TEXT_FILES: frozenset[Path] = frozenset(
    {
        Path("feishu-bridge/automation-prompt.txt"),
        Path("tools/patrol-automation-prompt.txt"),
        Path("feishu-bridge/README.md"),
    }
)
_KNOWN_NON_TEST_EXACT: frozenset[Path] = frozenset(
    {
        Path("LICENSE"),
        Path(".gitignore"),
        Path(".coderabbit.yaml"),
        Path(".github/PULL_REQUEST_TEMPLATE.md"),
        Path("README.md"),
        Path("deploy/MIGRATION.md"),
        Path("feishu-bridge/AGENTS.md"),
        Path("tools/AGENTS.md"),
    }
)


@dataclass(frozen=True)
class ImportGraph:
    all_files: frozenset[Path]
    all_tests: tuple[Path, ...]
    reverse: dict[Path, frozenset[Path]]
    module_importers: dict[str, frozenset[Path]]
    syntax_errors: tuple[Path, ...]


@dataclass(frozen=True)
class SelectionPlan:
    tests: tuple[Path, ...]
    full_suite: bool
    reason: str


def is_test_path(path: Path) -> bool:
    return path.suffix == ".py" and (path.name.startswith("test_") or path.name.endswith("_test.py"))


def _is_hidden_or_cache(rel: Path) -> bool:
    return any(part == "__pycache__" or part.startswith(".") for part in rel.parts)


def discover_python_files(root: Path) -> tuple[Path, ...]:
    found: set[Path] = set()
    for directory in TEST_DIRS:
        base = root / directory
        if not base.is_dir():
            continue
        for file in base.rglob("*.py"):
            rel = file.relative_to(root)
            if not _is_hidden_or_cache(rel) and file.is_file():
                found.add(rel)
    for file in root.glob("*.py"):
        if file.is_file():
            found.add(file.relative_to(root))
    return tuple(sorted(found))


def discover_tests(root: Path) -> tuple[Path, ...]:
    return tuple(p for p in discover_python_files(root) if p.parts[0] in TEST_DIRS and is_test_path(p))


def module_names(path: Path) -> set[str]:
    parts = list(path.with_suffix("").parts)
    if not parts:
        return set()
    if parts[-1] == "__init__":
        parts.pop()
    names = {".".join(parts)} if parts else set()
    # The bridge and tool entry points put these directories on sys.path.
    if len(parts) > 1 and parts[0] in TEST_DIRS:
        names.add(".".join(parts[1:]))
    return names


def imported_modules(source: Path, tree: ast.AST) -> set[str]:
    modules: set[str] = set()
    parent_parts = list(source.parent.parts)
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                parts = alias.name.split(".")
                for end in range(1, len(parts) + 1):
                    modules.add(".".join(parts[:end]))
                if len(parent_parts) > 1:
                    modules.add(".".join([*parent_parts, *parts]))
        elif isinstance(node, ast.ImportFrom):
            if node.level > 0:
                base = list(source.parents[node.level - 1].parts) if node.level <= len(source.parents) else []
                prefix = [*base, *node.module.split(".")] if node.module else base
                for end in range(1, len(prefix) + 1):
                    modules.add(".".join(prefix[:end]))
                for alias in node.names:
                    if alias.name != "*":
                        modules.add(".".join([*prefix, alias.name]))
            elif node.module:
                parts = node.module.split(".")
                for end in range(1, len(parts) + 1):
                    modules.add(".".join(parts[:end]))
                if len(parent_parts) > 1:
                    modules.add(".".join([*parent_parts, *parts]))
                for alias in node.names:
                    if alias.name != "*":
                        modules.add(f"{node.module}.{alias.name}")
                        if len(parent_parts) > 1:
                            modules.add(".".join([*parent_parts, *parts, alias.name]))
    return modules


def _is_global_trigger(path: Path) -> bool:
    if path.name in GLOBAL_TRIGGER_FILENAMES or path in GLOBAL_TRIGGER_EXACT:
        return True
    return any(path == prefix or path.is_relative_to(prefix) for prefix in GLOBAL_TRIGGER_PREFIXES)


def _is_policy_text(path: Path) -> bool:
    if path in _POLICY_TEXT_FILES:
        return True
    if path.is_relative_to(Path("feishu-bridge/prompt_modules")) and path.suffix == ".md":
        return True
    if path.parent == Path("docs") and path.suffix == ".md":
        return True
    return path.is_relative_to(Path("skills")) and path.suffix == ".md"


def _is_known_non_test_file(path: Path) -> bool:
    if path in _KNOWN_NON_TEST_EXACT:
        return True
    if path.is_relative_to(Path("docs/agents-md-refs")):
        return True
    if path.parent == Path("deploy") and ".example" in path.name:
        return True
    return path.suffix == ".swift"


def build_import_graph(root: Path) -> ImportGraph:
    files = discover_python_files(root)
    file_set = frozenset(files)
    all_tests = tuple(p for p in files if p.parts[0] in TEST_DIRS and is_test_path(p))

    name_to_files: dict[str, set[Path]] = defaultdict(set)
    for path in files:
        for name in module_names(path):
            name_to_files[name].add(path)

    reverse_mut: dict[Path, set[Path]] = defaultdict(set)
    importers_mut: dict[str, set[Path]] = defaultdict(set)
    syntax_errors: list[Path] = []

    for path in files:
        try:
            tree = ast.parse((root / path).read_bytes(), filename=str(path))
        except SyntaxError:
            syntax_errors.append(path)
            continue
        for name in imported_modules(path, tree):
            importers_mut[name].add(path)
            for dep in name_to_files.get(name, ()):
                if dep != path:
                    reverse_mut[dep].add(path)

    for dep, consumers in INDIRECT_MODULE_EDGES.items():
        if dep in file_set:
            for consumer in consumers:
                if consumer in file_set:
                    reverse_mut[dep].add(consumer)

    return ImportGraph(
        all_files=file_set,
        all_tests=all_tests,
        reverse={key: frozenset(val) for key, val in reverse_mut.items()},
        module_importers={key: frozenset(val) for key, val in importers_mut.items()},
        syntax_errors=tuple(sorted(syntax_errors)),
    )


def plan_test_selection(
    root: Path,
    changed: Iterable[Path],
    *,
    force_full: bool = False,
    fail_closed_on_empty: bool = False,
) -> SelectionPlan:
    changed_list = sorted({Path(p) for p in changed})
    all_tests = discover_tests(root)
    if force_full:
        return SelectionPlan(all_tests, True, "forced full test suite")
    if not changed_list:
        if fail_closed_on_empty:
            return SelectionPlan(all_tests, True, "empty changed-path list")
        return SelectionPlan((), False, "no changed files")

    for path in changed_list:
        if _is_global_trigger(path):
            return SelectionPlan(all_tests, True, f"global trigger: {path}")

    extra_tests: set[Path] = set()
    py_changed: list[Path] = []
    policy_lint_available = (root / POLICY_LINT_TEST).is_file()

    for path in changed_list:
        if path.suffix == ".py":
            py_changed.append(path)
            if (
                policy_lint_available
                and not is_test_path(path)
                and path.parts
                and path.parts[0] in {"feishu-bridge", "tools"}
            ):
                extra_tests.add(POLICY_LINT_TEST)
            continue
        mapped = INDIRECT_FILE_TO_TESTS.get(path)
        if mapped is not None:
            extra_tests.update(test for test in mapped if (root / test).is_file())
            if policy_lint_available and _is_policy_text(path):
                extra_tests.add(POLICY_LINT_TEST)
            continue
        if _is_policy_text(path):
            if policy_lint_available:
                extra_tests.add(POLICY_LINT_TEST)
            continue
        if _is_known_non_test_file(path):
            continue
        return SelectionPlan(all_tests, True, f"unmapped non-Python file: {path}")

    if not py_changed:
        return SelectionPlan(tuple(sorted(extra_tests)), False, "non-Python change mapping")

    graph = build_import_graph(root)
    if graph.syntax_errors:
        return SelectionPlan(all_tests, True, f"syntax error in {graph.syntax_errors[0]}")

    visited: set[Path] = set()
    queue: deque[Path] = deque()
    for path in py_changed:
        if path not in visited:
            visited.add(path)
            queue.append(path)
        for name in module_names(path):
            for importer in graph.module_importers.get(name, ()):
                if importer not in visited:
                    visited.add(importer)
                    queue.append(importer)
        for consumer in INDIRECT_MODULE_EDGES.get(path, ()):
            if consumer in graph.all_files and consumer not in visited:
                visited.add(consumer)
                queue.append(consumer)

    while queue:
        current = queue.popleft()
        for consumer in graph.reverse.get(current, ()):
            if consumer not in visited:
                visited.add(consumer)
                queue.append(consumer)

    selected = {
        path
        for path in visited
        if path.parts and path.parts[0] in TEST_DIRS and is_test_path(path) and (root / path).is_file()
    }
    selected.update(extra_tests)
    return SelectionPlan(tuple(sorted(selected)), False, "transitive import graph")


def select_tests(root: Path, changed: Iterable[Path]) -> list[Path]:
    return list(plan_test_selection(root, changed).tests)


def build_selection_payload(
    root: Path,
    base: str,
    changed: Iterable[Path],
    *,
    head: str | None = None,
    force_full: bool = False,
    fail_closed_on_empty: bool = False,
) -> dict[str, object]:
    changed_list = sorted({Path(p) for p in changed})
    plan = plan_test_selection(root, changed_list, force_full=force_full, fail_closed_on_empty=fail_closed_on_empty)
    tests = list(plan.tests)
    parallel_tests = [str(p) for p in tests if p.name not in TIMED_SUITES]
    serial_tests = [str(p) for p in tests if p.name in TIMED_SUITES]
    if force_full or plan.full_suite:
        macos_tests = [str(p) for p in MACOS_SMOKE_TESTS if (root / p).is_file()]
    else:
        macos_tests = [str(p) for p in tests if p in MACOS_PR_TRIGGER_TESTS]
    return {
        "base": base,
        "head": head,
        "changed": [str(p) for p in changed_list],
        "full_suite": plan.full_suite,
        "reason": plan.reason,
        "tests": [str(p) for p in tests],
        "parallel_tests": parallel_tests,
        "serial_tests": serial_tests,
        "macos_tests": macos_tests,
    }


def pass_hash(root: Path, base: str, paths: Iterable[Path], runtime: object) -> str:
    digest = hashlib.sha256()
    digest.update(json.dumps([1, base, runtime]).encode())
    for path in sorted(paths):
        file = root / path
        digest.update(b"\0" + os.fsencode(path) + b"\0")
        if file.is_file():
            with file.open("rb") as stream:
                digest.update(b"file" + hashlib.file_digest(stream, "sha256").digest())
        else:
            digest.update(b"missing")
    return digest.hexdigest()


def read_pass(root: Path, cache_rel: Path = Path(".cache/check_changed.json")) -> str | None:
    try:
        data = json.loads((root / cache_rel).read_text())
    except (FileNotFoundError, UnicodeError, json.JSONDecodeError):
        return None
    return data.get("hash") if isinstance(data, dict) else None


def write_pass(root: Path, key: str, cache_rel: Path = Path(".cache/check_changed.json")) -> None:
    path = root / cache_rel
    path.parent.mkdir(parents=True, exist_ok=True)
    with tempfile.NamedTemporaryFile(mode="w", dir=path.parent, delete=False) as tmp:
        json.dump({"hash": key}, tmp)
        tmp.write("\n")
    os.replace(tmp.name, path)


def normalize_workers(workers: str | int) -> str:
    raw = str(workers).strip()
    if raw == "auto":
        return raw
    count = int(raw)
    if count < 1:
        raise ValueError(f"workers must be 'auto' or >= 1, got {workers!r}")
    return str(count)
