"""Detect flaky sleep and sub-second wall-clock timing patterns in test files."""

from __future__ import annotations

import ast
from collections import Counter
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass, field
from pathlib import Path
import re

if __package__:
    from .ratchet_baseline import run_check, scoped_nodes, signature
else:
    from ratchet_baseline import run_check, scoped_nodes, signature


RULE_ADVICE: dict[str, str] = {
    "real-time-sleep": (
        "avoid unpatched time.sleep/asyncio.sleep in tests; synchronize with events, fake clocks, or patch sleep"
    ),
    "tight-wall-clock": (
        "avoid sub-second wall-clock timing assertions; use deterministic fake clocks, trace checks, or >= 1s budgets"
    ),
}

_SECONDS_CLOCKS = frozenset({"monotonic", "perf_counter", "time", "process_time"})
_NS_CLOCKS = frozenset({"monotonic_ns", "perf_counter_ns", "time_ns", "process_time_ns"})
_SUMMARY_WRAPPERS = frozenset({"max", "min", "p95", "p99", "median", "mean", "statistics.median", "statistics.mean"})
_IGNORE_RE = re.compile(r"#\s*flaky-test-ignore:\s*([a-z0-9-]+)\s+--\s+\S")


def is_test_file(path: str) -> bool:
    name = Path(path).name
    return name.startswith("test_") or name.endswith("_test.py")


def _has_ignore_comment(source_lines: Sequence[str] | None, lineno: int, rule_id: str) -> bool:
    if not source_lines:
        return False
    for line_idx in (lineno - 1, lineno - 2):
        if 0 <= line_idx < len(source_lines):
            if any(m.group(1) == rule_id for m in _IGNORE_RE.finditer(source_lines[line_idx])):
                return True
    return False


def _number_value(node: ast.expr) -> float | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, (int, float)) and not isinstance(node.value, bool):
        return float(node.value)
    if isinstance(node, ast.UnaryOp) and isinstance(node.op, ast.USub):
        inner = _number_value(node.operand)
        return -inner if inner is not None else None
    return None


def _dotted_name(node: ast.expr) -> str:
    parts: list[str] = []
    cur: ast.expr = node
    while isinstance(cur, ast.Attribute):
        parts.append(cur.attr)
        cur = cur.value
    if isinstance(cur, ast.Name):
        parts.append(cur.id)
        return ".".join(reversed(parts))
    return ""


def _is_zero_sleep(call: ast.Call) -> bool:
    if call.args:
        return _number_value(call.args[0]) == 0.0
    return any(kw.arg in {"delay", "seconds"} and _number_value(kw.value) == 0.0 for kw in call.keywords)


def _parse_dotted_target(node: ast.expr) -> tuple[str, str] | None:
    if isinstance(node, ast.Constant) and isinstance(node.value, str):
        parts = node.value.split(".")
        if len(parts) == 2 and parts[0] in {"time", "asyncio"}:
            return (parts[0], parts[1])
    return None


def _parse_object_target(args: Sequence[ast.expr], mod_aliases: dict[str, str]) -> tuple[str, str] | None:
    if len(args) >= 2 and isinstance(args[0], ast.Name):
        mod = mod_aliases.get(args[0].id)
        if mod is not None and isinstance(args[1], ast.Constant) and isinstance(args[1].value, str):
            return (mod, args[1].value)
    return None


def _patched_target(call: ast.Call, mod_aliases: dict[str, str]) -> tuple[str, str] | None:
    fn = _dotted_name(call.func)
    if fn in {"patch", "mock.patch", "unittest.mock.patch"} and call.args:
        return _parse_dotted_target(call.args[0])
    if fn in {"patch.object", "mock.patch.object", "unittest.mock.patch.object"}:
        return _parse_object_target(call.args, mod_aliases)
    if fn.endswith(".setattr") and call.args:
        return _parse_dotted_target(call.args[0]) or _parse_object_target(call.args, mod_aliases)
    return None


def _collect_patch_calls(expr: ast.expr, mod_aliases: dict[str, str]) -> set[tuple[str, str]]:
    found: set[tuple[str, str]] = set()
    for node in ast.walk(expr):
        if isinstance(node, ast.Call):
            target = _patched_target(node, mod_aliases)
            if target is not None:
                found.add(target)
    return found


def _is_tight_bound(unit: str, bound: float | None) -> bool:
    if bound is None or bound <= 0.0:
        return False
    limits = {"s": 1.0, "ms": 1000.0, "ns": 1_000_000_000.0}
    return bound < limits.get(unit, 0.0)


@dataclass
class _ScopeState:
    mod_aliases: dict[str, str] = field(default_factory=dict)
    sym_aliases: dict[str, tuple[str, str]] = field(default_factory=dict)
    patches: set[tuple[str, str]] = field(default_factory=set)
    timestamps: dict[str, tuple[str, str]] = field(default_factory=dict)
    durations: dict[str, tuple[str, str]] = field(default_factory=dict)

    def fork(self, extra_patches: Iterable[tuple[str, str]] = (), *, reset_vars: bool = False) -> _ScopeState:
        return _ScopeState(
            mod_aliases=dict(self.mod_aliases),
            sym_aliases=dict(self.sym_aliases),
            patches=set(self.patches).union(extra_patches),
            timestamps={} if reset_vars else dict(self.timestamps),
            durations={} if reset_vars else dict(self.durations),
        )

    def resolve_target(self, node: ast.expr) -> tuple[str, str] | None:
        if isinstance(node, ast.Name):
            return self.sym_aliases.get(node.id)
        if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
            mod = self.mod_aliases.get(node.value.id)
            if mod is not None:
                return (mod, node.attr)
        return None

    def update_imports(self, stmt: ast.stmt) -> None:
        if isinstance(stmt, ast.Import):
            for alias in stmt.names:
                if alias.name in {"time", "asyncio"}:
                    self.mod_aliases[alias.asname or alias.name] = alias.name
        elif isinstance(stmt, ast.ImportFrom) and stmt.level == 0 and stmt.module in {"time", "asyncio"}:
            for alias in stmt.names:
                if alias.name != "*":
                    self.sym_aliases[alias.asname or alias.name] = (stmt.module, alias.name)

    def clock_call_unit(self, node: ast.expr) -> tuple[str, str] | None:
        if not isinstance(node, ast.Call) or node.args or node.keywords:
            return None
        target = self.resolve_target(node.func)
        if target is None or target[0] != "time":
            return None
        if target[1] in _SECONDS_CLOCKS:
            return ("s", target[1])
        if target[1] in _NS_CLOCKS:
            return ("ns", target[1])
        return None

    def timestamp_unit(self, node: ast.expr) -> tuple[str, str] | None:
        return self.timestamps.get(node.id) if isinstance(node, ast.Name) else self.clock_call_unit(node)

    def duration_unit(self, node: ast.expr, helper_units: dict[str, tuple[str, str]]) -> tuple[str, str] | None:
        if isinstance(node, ast.Name):
            return self.durations.get(node.id)
        if isinstance(node, ast.Call):
            if _dotted_name(node.func) in _SUMMARY_WRAPPERS and len(node.args) == 1 and not node.keywords:
                return self.duration_unit(node.args[0], helper_units)
            if isinstance(node.func, ast.Name) and node.func.id in helper_units:
                return helper_units[node.func.id]
            return None
        if not isinstance(node, ast.BinOp):
            return None
        if isinstance(node.op, ast.Sub):
            left, right = self.timestamp_unit(node.left), self.timestamp_unit(node.right)
            return (left[0], left[1]) if left is not None and right is not None and left[0] == right[0] else None
        if isinstance(node.op, ast.Mult):
            for expr, factor in ((node.left, node.right), (node.right, node.left)):
                if _number_value(factor) == 1000.0:
                    inner = self.duration_unit(expr, helper_units)
                    if inner is not None and inner[0] == "s":
                        return ("ms", inner[1])
        if isinstance(node.op, ast.Div):
            val = _number_value(node.right)
            inner = self.duration_unit(node.left, helper_units)
            if inner is not None and inner[0] == "ns":
                if val == 1_000_000.0:
                    return ("ms", inner[1])
                if val == 1_000_000_000.0:
                    return ("s", inner[1])
        return None

    def track_binding(self, name: str, value: ast.expr, helper_units: dict[str, tuple[str, str]]) -> None:
        resolved = self.resolve_target(value)
        if resolved is not None:
            self.sym_aliases[name] = resolved
            return
        ts = self.timestamp_unit(value)
        if ts is not None:
            self.timestamps[name] = ts
            self.durations.pop(name, None)
            return
        dur = self.duration_unit(value, helper_units)
        if dur is not None:
            self.durations[name] = dur
            self.timestamps.pop(name, None)
            return
        self.timestamps.pop(name, None)
        self.durations.pop(name, None)

    def track_append(self, expr: ast.expr, helper_units: dict[str, tuple[str, str]]) -> None:
        if (
            isinstance(expr, ast.Call)
            and isinstance(expr.func, ast.Attribute)
            and expr.func.attr == "append"
            and isinstance(expr.func.value, ast.Name)
            and len(expr.args) == 1
        ):
            dur = self.duration_unit(expr.args[0], helper_units)
            if dur is not None:
                self.durations[expr.func.value.id] = dur


class _Scanner:
    def __init__(self, source_lines: Sequence[str] | None) -> None:
        self.source_lines = source_lines
        self.findings: list[tuple[int, str, str]] = []
        self.helper_units: dict[str, tuple[str, str]] = {}

    def scan_module(self, tree: ast.Module) -> list[tuple[int, str, str]]:
        state = _ScopeState()
        for stmt in tree.body:
            state.update_imports(stmt)
        for stmt in tree.body:
            if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
                unit = self._infer_helper_unit(stmt, state.fork(reset_vars=True))
                if unit is not None:
                    self.helper_units[stmt.name] = unit
        self._scan_block(tree.body, (), state)
        return self.findings

    def _infer_helper_unit(
        self, fn: ast.FunctionDef | ast.AsyncFunctionDef, state: _ScopeState
    ) -> tuple[str, str] | None:
        returned: tuple[str, str] | None = None

        def walk_body(stmts: Sequence[ast.stmt]) -> None:
            nonlocal returned
            for stmt in stmts:
                state.update_imports(stmt)
                if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
                    state.track_binding(stmt.targets[0].id, stmt.value, self.helper_units)
                elif isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name) and stmt.value is not None:
                    state.track_binding(stmt.target.id, stmt.value, self.helper_units)
                elif isinstance(stmt, ast.Expr):
                    state.track_append(stmt.value, self.helper_units)
                elif isinstance(stmt, ast.Return) and stmt.value is not None:
                    unit = state.duration_unit(stmt.value, self.helper_units)
                    if unit is not None and unit[0] in {"s", "ms"}:
                        returned = unit
                if not isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef, ast.ClassDef)):
                    for body in self._nested_bodies(stmt):
                        walk_body(body)

        walk_body(fn.body)
        return returned

    def _scan_block(self, stmts: Sequence[ast.stmt], scope: tuple[str, ...], state: _ScopeState) -> None:
        for stmt in stmts:
            state.update_imports(stmt)
            if isinstance(stmt, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
                extra = {p for dec in stmt.decorator_list for p in _collect_patch_calls(dec, state.mod_aliases)}
                self._scan_block(stmt.body, (*scope, stmt.name), state.fork(extra, reset_vars=True))
                continue
            if isinstance(stmt, (ast.With, ast.AsyncWith)):
                extra = set()
                for item in stmt.items:
                    self._check_expr(item.context_expr, scope, state)
                    extra.update(_collect_patch_calls(item.context_expr, state.mod_aliases))
                body_state = _ScopeState(
                    state.mod_aliases, state.sym_aliases, state.patches | extra, state.timestamps, state.durations
                )
                self._scan_block(stmt.body, scope, body_state)
                continue
            if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
                self._check_expr(stmt.value, scope, state)
                state.track_binding(stmt.targets[0].id, stmt.value, self.helper_units)
                continue
            if isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name) and stmt.value is not None:
                self._check_expr(stmt.value, scope, state)
                state.track_binding(stmt.target.id, stmt.value, self.helper_units)
                continue
            if isinstance(stmt, ast.Expr):
                self._check_expr(stmt.value, scope, state)
                state.track_append(stmt.value, self.helper_units)
                self._check_assert_call(stmt.value, scope, state)
                if _is_inline_patch_stmt(stmt.value):
                    state.patches.update(_collect_patch_calls(stmt.value, state.mod_aliases))
                continue
            if isinstance(stmt, ast.Assert):
                self._check_expr(stmt.test, scope, state)
                self._check_assert_stmt(stmt, scope, state)
                continue

            for child in self._direct_child_exprs(stmt):
                self._check_expr(child, scope, state)
            for body in self._nested_bodies(stmt):
                body_state = _ScopeState(
                    state.mod_aliases, state.sym_aliases, set(state.patches), state.timestamps, state.durations
                )
                self._scan_block(body, scope, body_state)

    def _direct_child_exprs(self, stmt: ast.stmt) -> Iterator[ast.expr]:
        for field_name, value in ast.iter_fields(stmt):
            if field_name in {"body", "orelse", "finalbody", "handlers", "cases"}:
                continue
            if isinstance(value, ast.expr):
                yield value
            elif isinstance(value, list):
                yield from (item for item in value if isinstance(item, ast.expr))

    def _nested_bodies(self, stmt: ast.stmt) -> Iterator[Sequence[ast.stmt]]:
        for field_name in ("body", "orelse", "finalbody"):
            block = getattr(stmt, field_name, None)
            if isinstance(block, list):
                yield block
        for handler in getattr(stmt, "handlers", None) or ():
            if isinstance(handler, ast.ExceptHandler):
                yield handler.body
        for case in getattr(stmt, "cases", None) or ():
            if isinstance(case, ast.match_case):
                yield case.body

    def _check_expr(self, expr: ast.expr, scope: tuple[str, ...], state: _ScopeState) -> None:
        for _, node in scoped_nodes(expr, scope):
            if isinstance(node, ast.Call):
                target = state.resolve_target(node.func)
                if (
                    target in {("time", "sleep"), ("asyncio", "sleep")}
                    and not _is_zero_sleep(node)
                    and target not in state.patches
                    and not _has_ignore_comment(self.source_lines, node.lineno, "real-time-sleep")
                ):
                    self.findings.append((node.lineno, f"real-time-sleep {signature(scope, node)}", "real-time-sleep"))

    def _check_assert_call(self, expr: ast.expr, scope: tuple[str, ...], state: _ScopeState) -> None:
        if not isinstance(expr, ast.Call) or not isinstance(expr.func, ast.Attribute) or len(expr.args) < 2:
            return
        method = expr.func.attr
        if method in {"assertLess", "assertLessEqual"}:
            dur_expr, bound_expr = expr.args[0], expr.args[1]
        elif method in {"assertGreater", "assertGreaterEqual"}:
            dur_expr, bound_expr = expr.args[1], expr.args[0]
        else:
            return
        self._record_timing_check(expr, expr.lineno, dur_expr, bound_expr, scope, state)

    def _check_assert_stmt(self, stmt: ast.Assert, scope: tuple[str, ...], state: _ScopeState) -> None:
        if not isinstance(stmt.test, ast.Compare):
            return
        cmp_node = stmt.test
        for left, op, right in zip([cmp_node.left, *cmp_node.comparators], cmp_node.ops, cmp_node.comparators):
            if isinstance(op, (ast.Lt, ast.LtE)):
                self._record_timing_check(stmt, stmt.lineno, left, right, scope, state)
            elif isinstance(op, (ast.Gt, ast.GtE)):
                self._record_timing_check(stmt, stmt.lineno, right, left, scope, state)

    def _record_timing_check(
        self,
        node: ast.AST,
        lineno: int,
        dur_expr: ast.expr,
        bound_expr: ast.expr,
        scope: tuple[str, ...],
        state: _ScopeState,
    ) -> None:
        dur = state.duration_unit(dur_expr, self.helper_units)
        if dur is None:
            return
        unit, clock_name = dur
        if ("time", clock_name) in state.patches or not _is_tight_bound(unit, _number_value(bound_expr)):
            return
        if _has_ignore_comment(self.source_lines, lineno, "tight-wall-clock"):
            return
        self.findings.append((lineno, f"tight-wall-clock {signature(scope, node)}", "tight-wall-clock"))


def _is_inline_patch_stmt(expr: ast.expr) -> bool:
    if not isinstance(expr, ast.Call):
        return False
    name = _dotted_name(expr.func)
    return name.endswith(".setattr") or name.endswith(".enter_context") or name.endswith(".enter")


def _parse_test_file(root: Path, name: str) -> tuple[ast.AST, list[str]]:
    source_bytes = (root / name).read_bytes()
    return ast.parse(source_bytes, filename=name), source_bytes.decode("utf-8", errors="replace").splitlines()


def occurrences(tree: ast.AST, source_lines: Sequence[str] | None = None) -> Iterator[tuple[int, str, str]]:
    if not isinstance(tree, ast.Module):
        return
    yield from _Scanner(source_lines).scan_module(tree)


def check(root: Path, files: Sequence[str], baseline: dict[str, dict[str, int]]) -> Iterator[str]:
    for name in files:
        if not is_test_file(name):
            continue
        tree, lines = _parse_test_file(root, name)
        seen: Counter[str] = Counter()
        for line, identity, rule in occurrences(tree, lines):
            seen[identity] += 1
            if seen[identity] > baseline.get(name, {}).get(identity, 0):
                yield f"{name}:{line}: [{rule}] {RULE_ADVICE[rule]}"


def prune(root: Path, files: Sequence[str], baseline: dict[str, dict[str, int]]) -> dict[str, dict[str, int]]:
    updated: dict[str, dict[str, int]] = {}
    file_set = set(files)
    for name, allowed in baseline.items():
        if name not in file_set or not is_test_file(name):
            continue
        tree, lines = _parse_test_file(root, name)
        current = Counter(identity for _, identity, _ in occurrences(tree, lines))
        kept = {ident: min(count, current[ident]) for ident, count in allowed.items() if current[ident] > 0}
        if kept:
            updated[name] = kept
    return updated


if __name__ == "__main__":
    raise SystemExit(run_check("flaky-test", check, prune=prune))
