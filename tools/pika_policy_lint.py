#!/usr/bin/env python3
"""Static policy and invariant enforcement for the Pika workspace.

Replaces brittle prose instructions with deterministic AST and repo checks:
  P01  Forbid Feishu Pin API usage in production Python code.
  P02  Forbid emitting Fast / serviceTier / fastMode options or CLI flags.
  P03  Require proxy bypass for loopback HTTP (127.0.0.1 / localhost).
  P04  Require explicit timeout on persistent sqlite3.connect() calls and ban WAL disabling.
  P05  Forbid blocking external I/O inside active BEGIN IMMEDIATE transactions.
  P06  Enforce Card 2.0 invariants (schema=2.0 has body, MAX_TITLE_CHARS<=16, update_multi=True).
  P07  Prevent doc/prompt drift (stale models, old group names, wrong canary count, secrets).
  P08  Enforce total byte budget on controlled agent-facing prompt/skill/playbook text.
  P09  Require PRAGMA busy_timeout before PRAGMA journal_mode=WAL inside functions using both.
  P10  Forbid hallucinated model ID literals outside the canonical model catalog.
  P11  Forbid bare except handlers.
  P12  Forbid silent Exception handlers without an explicit exemption.
"""

from __future__ import annotations

import argparse
import ast
from collections import Counter
from dataclasses import asdict, dataclass
import hashlib
import io
import json
from pathlib import Path
import re
import sys
import tokenize

DEFAULT_MAX_PROMPT_BYTES = 8_800
PRODUCTION_DIRS = ("feishu-bridge", "tools")

_MODEL_ID_RE = re.compile(r"^(?:gpt|gemini|claude|deepseek)-[0-9a-zA-Z._-]+$", re.IGNORECASE)
_ALLOWED_MODEL_IDS = {
    "gemini-4-hydrogen",
    "gemini-4-neon",
    "gemini-4-carbon",
    "gemini-pro-orchestrator-neon",
    "gemini-pro-orchestrator",
    "gemini-flash-worker-agy",
    "gemini-5h",
    "gemini-weekly",
    "gemini-decision-1",
    "claude-opus-5-5",
    "claude-opus-5.5",
    "claude-sonnet-5-5",
    "gpt-6.2",
    "gpt-6.2-sol",
    "gpt-6.2-astra",
    "gpt-6.1-sol",
    "deepseek-flash",
    "deepseek-v4.1-flash",
    "deepseek-v4.1-flash-group",
}

_PIN_LITERALS = re.compile(r"/im/v1/pins\b|im\.v1\.pin\b|\bpins\s+create\b|\bpin_create\b", re.IGNORECASE)
_FAST_KEYS = {"serviceTier", "service_tier", "fastMode", "fast_mode"}
_FAST_FLAGS = {"--fast", "ultrafast"}
_LOOPBACK = re.compile(r"(?i)(?:127\.0\.0\.1|localhost)")
_BLOCKING_IO_CALLS = {
    "subprocess.run",
    "subprocess.check_output",
    "subprocess.check_call",
    "subprocess.Popen",
    "urllib.request.urlopen",
    "urlopen",
    "deepseek_client.chat_completion",
    "sys.stdin.read",
}
_SQLITE_UNSAFE_PRAGMA = re.compile(r"(?i)PRAGMA\s+journal_mode\s*=\s*(?:DELETE|TRUNCATE|MEMORY)\b")

_COMPLEX_NEON_RE = re.compile(r"复杂[^。\n]*gemini-4-neon")
_OLD_GROUP_NAMES_RE = re.compile(r"Pika\s*收件箱|PikaPika|Pika\s*工作台")
_OLD_CANARY_RE = re.compile(r"Canary[^。\n]{0,20}六项|六项全过")
_STALE_TOPIC_RULE_RE = re.compile(r"由[^，。\n]{1,32}发起的话题中[，,]?成员第一次评论也可免\s*@")
_SECRET_RE = re.compile(r"(?:sk-[A-Za-z0-9_-]{20,}|cli_[a-z0-9]{16,}|ghp_[A-Za-z0-9]{20,}|xox[bpa]-[A-Za-z0-9-]{16,})")

_CONTROLLED_TEXT_GLOBS = (
    "feishu-bridge/automation-prompt.txt",
    "feishu-bridge/prompt_modules/*.md",
    "feishu-bridge/README.md",
    "tools/patrol-automation-prompt.txt",
    "skills/**/*.md",
    "memory/playbooks/*.md",
    "memory/learnings/README.md",
    "docs/*.md",
)
_REQUIRED_PROMPT_MODULES = ("group.md", "dispatch.md", "qa.md", "delivery.md")


@dataclass(frozen=True)
class Violation:
    rule: str
    path: str
    line: int
    message: str


def _call_name(node: ast.AST) -> str:
    if isinstance(node, ast.Name):
        return node.id
    if isinstance(node, ast.Attribute):
        prefix = _call_name(node.value)
        return f"{prefix}.{node.attr}" if prefix else node.attr
    return ""


def _const_str(node: ast.AST | None) -> str | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        return node.value
    return None


def _is_truthy_non_empty(node: ast.AST | None) -> bool:
    if node is None:
        return False
    if isinstance(node, ast.Constant):
        return bool(node.value)
    return True


def _production_py_files(root: Path) -> list[Path]:
    files: list[Path] = []
    for folder in PRODUCTION_DIRS:
        base = root / folder
        if not base.is_dir():
            continue
        for path in sorted(base.glob("*.py")):
            if path.name.startswith("test_") or path.name == "pika_policy_lint.py":
                continue
            files.append(path)
    return files


def _check_p01_pin_api(rel: str, tree: ast.AST) -> list[Violation]:
    hits: list[Violation] = []
    for node in ast.walk(tree):
        val = _const_str(node)
        if val and _PIN_LITERALS.search(val):
            hits.append(Violation("P01", rel, node.lineno, f"Forbidden Feishu Pin API literal: {val!r}"))
        elif isinstance(node, ast.Call):
            cname = _call_name(node.func)
            if cname.endswith(".pin_create") or cname == "pin_create":
                hits.append(Violation("P01", rel, node.lineno, f"Forbidden Feishu Pin API call: {cname}"))
    return hits


def _check_p02_no_fast(rel: str, tree: ast.AST) -> list[Violation]:
    hits: list[Violation] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Dict):
            for key_node, val_node in zip(node.keys, node.values):
                key = _const_str(key_node)
                if key in _FAST_KEYS and _is_truthy_non_empty(val_node):
                    hits.append(
                        Violation("P02", rel, key_node.lineno, f"Forbidden fast/serviceTier key {key!r} in dict")
                    )
        elif isinstance(node, ast.Call):
            for kw in node.keywords:
                if kw.arg in _FAST_KEYS and _is_truthy_non_empty(kw.value):
                    hits.append(Violation("P02", rel, kw.lineno, f"Forbidden fast/serviceTier kwarg {kw.arg!r}"))
            cname = _call_name(node.func)
            if any(part in cname for part in ("run", "Popen", "check_output", "check_call", "orca", "cli")):
                for sub in ast.walk(node):
                    sval = _const_str(sub)
                    if sval in _FAST_FLAGS:
                        hits.append(Violation("P02", rel, sub.lineno, f"Forbidden fast CLI flag {sval!r}"))
    return hits


def _has_loopback(node: ast.AST) -> bool:
    return any((s := _const_str(sub)) is not None and _LOOPBACK.search(s) for sub in ast.walk(node))


def _check_p03_loopback_proxy(rel: str, tree: ast.AST) -> list[Violation]:
    hits: list[Violation] = []
    module_has_loopback = _has_loopback(tree)
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call):
            continue
        cname = _call_name(node.func)
        if cname in ("urllib.request.urlopen", "urlopen") and module_has_loopback:
            hits.append(
                Violation(
                    "P03",
                    rel,
                    node.lineno,
                    "Direct urlopen() in module referencing loopback; use build_opener(ProxyHandler({}))",
                )
            )
        if cname in ("subprocess.run", "subprocess.Popen", "subprocess.check_output", "subprocess.check_call"):
            strings = [_const_str(sub) for sub in ast.walk(node)]
            strs = [s for s in strings if s is not None]
            if any(s == "curl" or s.startswith("curl ") for s in strs) and any(_LOOPBACK.search(s) for s in strs):
                if not any("--noproxy" in s for s in strs):
                    hits.append(Violation("P03", rel, node.lineno, "curl targeting loopback must pass --noproxy '*'"))
    return hits


def _is_sqlite_connect(node: ast.Call, direct_sqlite_imports: set[str]) -> bool:
    cname = _call_name(node.func)
    return cname == "sqlite3.connect" or cname in direct_sqlite_imports


def _has_mode_ro(tree: ast.AST, call_node: ast.Call) -> bool:
    has_uri_true = any(
        kw.arg == "uri" and isinstance(kw.value, ast.Constant) and kw.value.value is True for kw in call_node.keywords
    )
    if not has_uri_true:
        return False
    first_arg = _const_str(call_node.args[0]) if call_node.args else None
    if first_arg and "mode=ro" in first_arg:
        return True
    for fn in ast.walk(tree):
        if isinstance(fn, (ast.FunctionDef, ast.AsyncFunctionDef)):
            if any(sub is call_node for sub in ast.walk(fn)):
                return any((s := _const_str(sub)) is not None and "mode=ro" in s for sub in ast.walk(fn))
    return False


def _check_p04_sqlite_safety(rel: str, tree: ast.AST) -> list[Violation]:
    hits: list[Violation] = []
    direct_imports: set[str] = set()
    for node in ast.walk(tree):
        if isinstance(node, ast.ImportFrom) and node.module == "sqlite3":
            for alias in node.names:
                if alias.name == "connect":
                    direct_imports.add(alias.asname or alias.name)
        elif isinstance(node, ast.Constant) and isinstance(node.value, str):
            if _SQLITE_UNSAFE_PRAGMA.search(node.value):
                hits.append(Violation("P04", rel, node.lineno, f"Forbidden non-WAL SQLite pragma: {node.value!r}"))
    if rel == "tools/sqlite_utils.py":
        return hits
    for node in ast.walk(tree):
        if not isinstance(node, ast.Call) or not _is_sqlite_connect(node, direct_imports):
            continue
        first_arg = _const_str(node.args[0]) if node.args else None
        if first_arg == ":memory:" or _has_mode_ro(tree, node):
            continue
        has_timeout = any(kw.arg == "timeout" for kw in node.keywords)
        has_star_kwargs = any(kw.arg is None for kw in node.keywords)
        if not has_timeout and not has_star_kwargs:
            hits.append(
                Violation(
                    "P04",
                    rel,
                    node.lineno,
                    "Persistent sqlite3.connect() must pass explicit timeout= or use tools.sqlite_utils.connect",
                )
            )
    return hits


def _stmt_is_commit_or_exit(stmt: ast.stmt) -> bool:
    if isinstance(stmt, (ast.Return, ast.Raise)):
        return True
    if isinstance(stmt, ast.Expr) and isinstance(stmt.value, ast.Call):
        cname = _call_name(stmt.value.func)
        if cname.endswith(".commit") or cname.endswith(".rollback"):
            return True
    return False


def _scan_locked_body(rel: str, stmts: list[ast.stmt], *, in_tx: bool) -> list[Violation]:
    hits: list[Violation] = []
    active = in_tx
    for stmt in stmts:
        if isinstance(stmt, ast.With):
            seg_has_begin = any(
                (s := _const_str(sub)) is not None and "BEGIN IMMEDIATE" in s.upper() for sub in ast.walk(stmt)
            )
            hits.extend(_scan_locked_body(rel, stmt.body, in_tx=active or seg_has_begin))
            continue
        if _stmt_is_commit_or_exit(stmt):
            active = False
            continue
        if not active:
            for sub in ast.walk(stmt):
                if (
                    isinstance(sub, ast.Constant)
                    and isinstance(sub.value, str)
                    and "BEGIN IMMEDIATE" in sub.value.upper()
                ):
                    active = True
                    break
            continue
        for sub in ast.walk(stmt):
            if isinstance(sub, ast.Call):
                cname = _call_name(sub.func)
                if cname in _BLOCKING_IO_CALLS or (
                    cname.endswith(".open")
                    and not cname.startswith(("Path.", "pathlib.", "Path("))
                    and any(tok in cname for tok in ("opener", "urllib"))
                ):
                    hits.append(
                        Violation(
                            "P05",
                            rel,
                            sub.lineno,
                            f"Blocking external I/O ({cname}) inside active BEGIN IMMEDIATE transaction",
                        )
                    )
    return hits


def _check_p05_no_io_in_begin_immediate(rel: str, tree: ast.AST) -> list[Violation]:
    hits: list[Violation] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.With):
            has_begin = any(
                isinstance(stmt, ast.Expr)
                and any((s := _const_str(sub)) is not None and "BEGIN IMMEDIATE" in s.upper() for sub in ast.walk(stmt))
                for stmt in node.body
            )
            if has_begin:
                hits.extend(_scan_locked_body(rel, node.body, in_tx=False))
    return hits


def _check_p06_card_2_0(root: Path, files: list[Path], parsed: dict[Path, ast.AST]) -> list[Violation]:
    hits: list[Violation] = []
    fc_path = root / "feishu-bridge" / "feishu_card.py"
    if fc_path in parsed:
        tree = parsed[fc_path]
        max_title = None
        has_update_multi_true = False
        for node in ast.walk(tree):
            if isinstance(node, ast.Assign):
                for target in node.targets:
                    if isinstance(target, ast.Name) and target.id == "MAX_TITLE_CHARS":
                        if isinstance(node.value, ast.Constant) and isinstance(node.value.value, int):
                            max_title = node.value.value
            if isinstance(node, ast.FunctionDef) and node.name == "card_config":
                for sub in ast.walk(node):
                    if isinstance(sub, ast.Dict):
                        for k, v in zip(sub.keys, sub.values):
                            if _const_str(k) == "update_multi" and isinstance(v, ast.Constant) and v.value is True:
                                has_update_multi_true = True
        if max_title is None or max_title > 16:
            hits.append(
                Violation("P06", "feishu-bridge/feishu_card.py", 1, f"MAX_TITLE_CHARS must be <= 16, got {max_title}")
            )
        if not has_update_multi_true:
            hits.append(Violation("P06", "feishu-bridge/feishu_card.py", 1, "card_config() must set update_multi=True"))

    for path in files:
        rel = str(path.relative_to(root))
        tree = parsed[path]
        for node in ast.walk(tree):
            if not isinstance(node, ast.Dict):
                continue
            keys = [_const_str(k) for k in node.keys]
            has_unpack = any(k is None for k in node.keys)
            for k, v in zip(node.keys, node.values):
                if _const_str(k) == "schema" and _const_str(v) == "2.0":
                    if "body" not in keys and not has_unpack:
                        hits.append(Violation("P06", rel, node.lineno, "Card 2.0 dict must contain 'body'"))
                    if "elements" in keys:
                        hits.append(
                            Violation(
                                "P06",
                                rel,
                                node.lineno,
                                "Card 2.0 dict must put 'elements' inside 'body', not top-level",
                            )
                        )
    return hits


def _controlled_text_files(root: Path) -> list[Path]:
    found: dict[Path, None] = {}
    for pattern in _CONTROLLED_TEXT_GLOBS:
        for path in sorted(root.glob(pattern)):
            if path.is_file():
                found[path] = None
    return sorted(found)


def _check_p07_docs_and_secrets(root: Path, *, skip_missing_prompts: bool = False) -> list[Violation]:
    hits: list[Violation] = []
    for path in _controlled_text_files(root):
        rel = str(path.relative_to(root))
        text = path.read_text(encoding="utf-8", errors="replace")
        for lineno, line in enumerate(text.splitlines(), 1):
            if _COMPLEX_NEON_RE.search(line) and "gemini-pro-orchestrator-neon" not in text:
                hits.append(
                    Violation("P07", rel, lineno, "Stale complex routing to gemini-4-neon without orchestrator-neon")
                )
            if _OLD_GROUP_NAMES_RE.search(line):
                hits.append(Violation("P07", rel, lineno, f"Stale Feishu group name in {rel}"))
            if _OLD_CANARY_RE.search(line):
                hits.append(Violation("P07", rel, lineno, "Stale Canary check count (expected 8, text says 6)"))
            if _STALE_TOPIC_RULE_RE.search(line):
                hits.append(Violation("P07", rel, lineno, "Stale topic-activation rule contradicting two-layer policy"))
            if _SECRET_RE.search(line):
                hits.append(Violation("P07", rel, lineno, "Potential secret/credential pattern in controlled doc"))

    if not skip_missing_prompts:
        modules_dir = root / "feishu-bridge" / "prompt_modules"
        fastpath = root / "feishu-bridge" / "fastpath.py"
        if fastpath.is_file() and modules_dir.is_dir():
            for mod in _REQUIRED_PROMPT_MODULES:
                if not (modules_dir / mod).is_file():
                    hits.append(
                        Violation(
                            "P07", f"feishu-bridge/prompt_modules/{mod}", 1, f"Missing required runtime module {mod}"
                        )
                    )
    return hits


def _check_p08_prompt_budget(root: Path, max_bytes: int) -> tuple[int, list[Violation]]:
    total = sum(path.stat().st_size for path in _controlled_text_files(root))
    if total > max_bytes:
        return total, [
            Violation(
                "P08",
                ".",
                0,
                f"Controlled agent text budget exceeded: {total} bytes > {max_bytes} bytes limit",
            )
        ]
    return total, []


def _check_p09_busy_before_wal(rel: str, tree: ast.AST) -> list[Violation]:
    hits: list[Violation] = []
    for node in ast.walk(tree):
        if not isinstance(node, (ast.FunctionDef, ast.AsyncFunctionDef)):
            continue
        busy_lines: list[int] = []
        wal_lines: list[int] = []
        for sub in ast.walk(node):
            val = _const_str(sub)
            if not val:
                continue
            low = val.lower()
            if "busy_timeout" in low:
                busy_lines.append(sub.lineno)
            if "journal_mode" in low and "wal" in low:
                wal_lines.append(sub.lineno)
        if busy_lines and wal_lines and min(wal_lines) < min(busy_lines):
            hits.append(
                Violation(
                    "P09",
                    rel,
                    min(wal_lines),
                    "PRAGMA busy_timeout must be configured before PRAGMA journal_mode=WAL",
                )
            )
    return hits


def _check_p10_model_catalog(rel: str, tree: ast.AST) -> list[Violation]:
    hits: list[Violation] = []
    for node in ast.walk(tree):
        val = _const_str(node)
        if not val or len(val) > 48:
            continue
        if _MODEL_ID_RE.match(val) and not val.endswith("-") and val.lower() not in _ALLOWED_MODEL_IDS:
            hits.append(
                Violation(
                    "P10",
                    rel,
                    node.lineno,
                    f"Non-catalog / hallucinated model ID literal {val!r}",
                )
            )
    return hits


# Preexisting silent handlers outside the files owned by this change. Each
# fingerprint can exempt one unchanged try block, even if its line number moves.
_LEGACY_SILENT = {
    "tools/inbox_cards.py": ("9aa78f126b13eec8",),  # _summarize
    "tools/open_loops.py": ("ddff4f1457ad27aa",),  # estimate_remind_at
    "feishu-bridge/bridge.py": (
        "c2d474c1c6e874ab",  # _deferred
        "212e0ec19ea8ad5a",  # lookup
        "218c5bf848b5f100",  # dispatch_doc_comment_to_orca
    ),
    "feishu-bridge/slash_router.py": ("f2e708a06cf3a4b2",),  # intent routing
}
_ALLOW_SILENT = re.compile(r"^#\s*pika-lint:\s*allow-silent(?:\s|$)")


def _check_exception_handlers(rel: str, tree: ast.AST, src: str) -> list[Violation]:
    hits: list[Violation] = []
    lines = src.splitlines()
    legacy = Counter(_LEGACY_SILENT.get(rel, ()))
    exemptions = (
        {
            token.start[0]
            for token in tokenize.generate_tokens(io.StringIO(src).readline)
            if token.type == tokenize.COMMENT and _ALLOW_SILENT.match(token.string)
        }
        if "allow-silent" in src
        else set()
    )
    try_types = (ast.Try, getattr(ast, "TryStar", ast.Try))
    for node in ast.walk(tree):
        if not isinstance(node, try_types):
            continue
        for handler in node.handlers:
            if handler.type is None:
                hits.append(Violation("P11", rel, handler.lineno, "Bare except catches process signals"))
                continue
            caught = handler.type.elts if isinstance(handler.type, ast.Tuple) else [handler.type]
            if not any(_call_name(item) in ("Exception", "builtins.Exception") for item in caught):
                continue
            if not all(isinstance(stmt, ast.Pass) for stmt in handler.body):
                continue
            if any(line in exemptions for line in range(handler.lineno, handler.end_lineno + 1)):
                continue
            if legacy:
                block = "\n".join(line.strip() for line in lines[node.lineno - 1 : node.end_lineno])
                fingerprint = hashlib.sha256(block.encode()).hexdigest()[:16]
                if legacy[fingerprint]:
                    legacy[fingerprint] -= 1
                    continue
            hits.append(
                Violation("P12", rel, handler.lineno, "Silent Exception handler requires # pika-lint: allow-silent")
            )
    return hits


def run_lint(
    root: Path,
    *,
    strict_docs: bool = True,
    max_prompt_bytes: int = DEFAULT_MAX_PROMPT_BYTES,
    skip_missing_prompts: bool = False,
) -> dict:
    root = root.resolve()
    files = _production_py_files(root)
    parsed: dict[Path, ast.AST] = {}
    violations: list[Violation] = []
    for path in files:
        rel = str(path.relative_to(root))
        src = path.read_text(encoding="utf-8")
        tree = ast.parse(src, filename=rel)
        parsed[path] = tree
        violations.extend(_check_p01_pin_api(rel, tree))
        violations.extend(_check_p02_no_fast(rel, tree))
        violations.extend(_check_p03_loopback_proxy(rel, tree))
        violations.extend(_check_p04_sqlite_safety(rel, tree))
        violations.extend(_check_p05_no_io_in_begin_immediate(rel, tree))
        violations.extend(_check_p09_busy_before_wal(rel, tree))
        violations.extend(_check_p10_model_catalog(rel, tree))
        violations.extend(_check_exception_handlers(rel, tree, src))

    violations.extend(_check_p06_card_2_0(root, files, parsed))
    if strict_docs:
        violations.extend(_check_p07_docs_and_secrets(root, skip_missing_prompts=skip_missing_prompts))
    prompt_bytes, budget_hits = _check_p08_prompt_budget(root, max_prompt_bytes)
    violations.extend(budget_hits)
    return {
        "ok": len(violations) == 0,
        "files_checked": len(files),
        "controlled_text_bytes": prompt_bytes,
        "max_prompt_bytes": max_prompt_bytes,
        "violation_count": len(violations),
        "violations": [asdict(v) for v in violations],
    }


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description="Enforce Pika code and prompt invariants.")
    parser.add_argument("--root", type=Path, default=Path(__file__).resolve().parents[1])
    parser.add_argument("--json", action="store_true")
    parser.add_argument("--strict-docs", dest="strict_docs", action="store_true", default=True)
    parser.add_argument("--no-strict-docs", dest="strict_docs", action="store_false")
    parser.add_argument("--skip-missing-prompts", action="store_true")
    parser.add_argument("--max-prompt-bytes", type=int, default=DEFAULT_MAX_PROMPT_BYTES)
    args = parser.parse_args(argv)

    report = run_lint(
        args.root,
        strict_docs=args.strict_docs,
        max_prompt_bytes=args.max_prompt_bytes,
        skip_missing_prompts=args.skip_missing_prompts,
    )
    if args.json:
        print(json.dumps(report, ensure_ascii=False, indent=2))
    else:
        status = "OK" if report["ok"] else "FAILED"
        print(
            f"pika_policy_lint: {status} "
            f"({report['files_checked']} files, {report['controlled_text_bytes']} prompt bytes, "
            f"{report['violation_count']} violations)"
        )
        for item in report["violations"]:
            print(f"  [{item['rule']}] {item['path']}:{item['line']}: {item['message']}")
    return 0 if report["ok"] else 1


if __name__ == "__main__":
    sys.exit(main())
