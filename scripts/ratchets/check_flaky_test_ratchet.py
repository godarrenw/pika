"""Detect flaky sleep and sub-second wall-clock timing patterns in test files."""

from __future__ import annotations

import ast
from collections import Counter
from collections.abc import Iterable, Iterator, Sequence
from dataclasses import dataclass, field
import io
from pathlib import Path
import re
import tokenize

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


def _index_ignore_comments(source_lines: Sequence[str] | None) -> dict[int, set[str]]:
    if not source_lines:
        return {}
    comments: dict[int, str] = {}
    code_lines: set[int] = set()
    skip = {tokenize.NL, tokenize.NEWLINE, tokenize.INDENT, tokenize.DEDENT, tokenize.ENDMARKER, tokenize.COMMENT}
    for tok in tokenize.generate_tokens(io.StringIO("\n".join(source_lines)).readline):
        if tok.type == tokenize.COMMENT:
            comments[tok.start[0]] = tok.string
        elif tok.type not in skip and tok.string.strip():
            code_lines.update(range(tok.start[0], tok.end[0] + 1))
    ignored: dict[int, set[str]] = {}
    for lineno, text in comments.items():
        if rules := {m.group(1) for m in _IGNORE_RE.finditer(text)}:
            ignored.setdefault(lineno, set()).update(rules)
            if lineno not in code_lines:
                ignored.setdefault(lineno + 1, set()).update(rules)
    return ignored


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
    return ".".join(reversed([*parts, cur.id])) if isinstance(cur, ast.Name) else ""


def _is_zero_sleep(call: ast.Call) -> bool:
    if call.args:
        return _number_value(call.args[0]) == 0.0
    return any(kw.arg in {"delay", "seconds"} and _number_value(kw.value) == 0.0 for kw in call.keywords)


def _patched_target(call: ast.Call, mod_aliases: dict[str, str]) -> tuple[str, str] | None:
    fn = _dotted_name(call.func)
    if not call.args:
        return None
    arg0 = call.args[0]
    allow_str = fn in {"patch", "mock.patch", "unittest.mock.patch"} or fn.endswith(".setattr")
    if allow_str and isinstance(arg0, ast.Constant) and isinstance(arg0.value, str):
        parts = arg0.value.split(".")
        if len(parts) == 2 and parts[0] in {"time", "asyncio"}:
            return (parts[0], parts[1])
    allow_obj = fn in {"patch.object", "mock.patch.object", "unittest.mock.patch.object"} or fn.endswith(".setattr")
    if allow_obj and len(call.args) >= 2 and isinstance(arg0, ast.Name):
        mod = mod_aliases.get(arg0.id)
        if mod is not None and isinstance(call.args[1], ast.Constant) and isinstance(call.args[1].value, str):
            return (mod, call.args[1].value)
    return None


def _collect_patch_calls(expr: ast.expr, mod_aliases: dict[str, str]) -> set[tuple[str, str]]:
    if not isinstance(expr, ast.Call):
        return set()
    if (target := _patched_target(expr, mod_aliases)) is not None:
        return {target}
    fn = _dotted_name(expr.func)
    if (fn.endswith(".enter_context") or fn.endswith(".enter")) and expr.args:
        return _collect_patch_calls(expr.args[0], mod_aliases)
    return set()


def _is_tight_bound(unit: str, bound: float | None) -> bool:
    if bound is None or bound <= 0.0:
        return False
    return bound < {"s": 1.0, "ms": 1000.0, "ns": 1_000_000_000.0}.get(unit, 0.0)


@dataclass
class _ScopeState:
    mod_aliases: dict[str, str] = field(default_factory=dict)
    sym_aliases: dict[str, tuple[str, str, bool]] = field(default_factory=dict)
    patches: set[tuple[str, str]] = field(default_factory=set)
    timestamps: dict[str, tuple[str, str | None]] = field(default_factory=dict)
    durations: dict[str, tuple[str, str | None]] = field(default_factory=dict)

    def fork(self, extra_patches: Iterable[tuple[str, str]] = (), *, reset_vars: bool = False) -> _ScopeState:
        return _ScopeState(
            mod_aliases=dict(self.mod_aliases),
            sym_aliases=dict(self.sym_aliases),
            patches=set(self.patches).union(extra_patches),
            timestamps={} if reset_vars else dict(self.timestamps),
            durations={} if reset_vars else dict(self.durations),
        )

    def clear_name(self, name: str) -> None:
        self.mod_aliases.pop(name, None)
        self.sym_aliases.pop(name, None)
        self.timestamps.pop(name, None)
        self.durations.pop(name, None)

    def resolve_target(self, node: ast.expr) -> tuple[str, str, bool, bool] | None:
        if isinstance(node, ast.Name):
            entry = self.sym_aliases.get(node.id)
            return (entry[0], entry[1], True, entry[2]) if entry is not None else None
        if isinstance(node, ast.Attribute) and isinstance(node.value, ast.Name):
            mod = self.mod_aliases.get(node.value.id)
            return (mod, node.attr, False, False) if mod is not None else None
        return None

    def is_call_patched(self, mod: str, attr: str, captured: bool, captured_patched: bool) -> bool:
        return captured_patched if captured else (mod, attr) in self.patches

    def update_imports(self, stmt: ast.stmt) -> None:
        if isinstance(stmt, ast.Import):
            for alias in stmt.names:
                local = alias.asname or alias.name.split(".", 1)[0]
                self.clear_name(local)
                if alias.name in {"time", "asyncio"}:
                    self.mod_aliases[local] = alias.name
        elif isinstance(stmt, ast.ImportFrom) and stmt.level == 0 and stmt.module in {"time", "asyncio"}:
            for alias in stmt.names:
                if alias.name != "*":
                    local = alias.asname or alias.name
                    self.clear_name(local)
                    self.sym_aliases[local] = (stmt.module, alias.name, (stmt.module, alias.name) in self.patches)

    def clock_call_unit(self, node: ast.expr) -> tuple[str, str | None] | None:
        if not isinstance(node, ast.Call) or node.args or node.keywords:
            return None
        target = self.resolve_target(node.func)
        if target is None:
            return None
        mod, attr, captured, cap_patched = target
        if mod != "time" or self.is_call_patched(mod, attr, captured, cap_patched):
            return None
        clock_ref = None if captured else attr
        if attr in _SECONDS_CLOCKS:
            return ("s", clock_ref)
        if attr in _NS_CLOCKS:
            return ("ns", clock_ref)
        return None

    def timestamp_unit(self, node: ast.expr) -> tuple[str, str | None] | None:
        return self.timestamps.get(node.id) if isinstance(node, ast.Name) else self.clock_call_unit(node)

    def duration_unit(
        self, node: ast.expr, helper_units: dict[str, tuple[str, str | None]]
    ) -> tuple[str, str | None] | None:
        if isinstance(node, ast.Name):
            return self.durations.get(node.id)
        if isinstance(node, ast.Call):
            if _dotted_name(node.func) in _SUMMARY_WRAPPERS and len(node.args) == 1 and not node.keywords:
                return self.duration_unit(node.args[0], helper_units)
            if isinstance(node.func, ast.Name) and node.func.id in helper_units:
                unit, clock_ref = helper_units[node.func.id]
                if clock_ref is not None and ("time", clock_ref) in self.patches:
                    return None
                return (unit, clock_ref)
            return None
        if not isinstance(node, ast.BinOp):
            return None
        if isinstance(node.op, ast.Sub):
            left, right = self.timestamp_unit(node.left), self.timestamp_unit(node.right)
            return (
                (left[0], left[1] or right[1])
                if left is not None and right is not None and left[0] == right[0]
                else None
            )
        if isinstance(node.op, ast.Mult):
            for expr, factor in ((node.left, node.right), (node.right, node.left)):
                if _number_value(factor) == 1000.0:
                    inner = self.duration_unit(expr, helper_units)
                    if inner is not None and inner[0] == "s":
                        return ("ms", inner[1])
        if isinstance(node.op, ast.Div):
            val = _number_value(node.right)
            inner = self.duration_unit(node.left, helper_units)
            if inner is not None and inner[0] == "ns" and val in {1_000_000.0, 1_000_000_000.0}:
                return ("ms" if val == 1_000_000.0 else "s", inner[1])
        return None

    def track_binding(self, name: str, value: ast.expr, helper_units: dict[str, tuple[str, str | None]]) -> None:
        if (resolved := self.resolve_target(value)) is not None:
            mod, attr, captured, cap_patched = resolved
            self.clear_name(name)
            self.sym_aliases[name] = (mod, attr, self.is_call_patched(mod, attr, captured, cap_patched))
            return
        if (ts := self.timestamp_unit(value)) is not None:
            self.clear_name(name)
            self.timestamps[name] = ts
            return
        dur = self.duration_unit(value, helper_units)
        self.clear_name(name)
        if dur is not None:
            self.durations[name] = dur

    def track_append(self, expr: ast.expr, helper_units: dict[str, tuple[str, str | None]]) -> None:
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


def _join_branches(target: _ScopeState, branches: Sequence[_ScopeState]) -> None:
    if not branches:
        return
    target.mod_aliases.clear()
    target.sym_aliases.clear()
    target.timestamps.clear()
    target.durations.clear()
    for branch in branches:
        for name, mod in branch.mod_aliases.items():
            target.mod_aliases.setdefault(name, mod)
        for name, sym in branch.sym_aliases.items():
            prev = target.sym_aliases.get(name)
            if prev is None or (prev[2] and not sym[2]):
                target.sym_aliases[name] = sym
        for name, ts in branch.timestamps.items():
            target.timestamps.setdefault(name, ts)
        for name, dur in branch.durations.items():
            target.durations.setdefault(name, dur)
    target.patches = set.intersection(*(branch.patches for branch in branches))


def _assigned_target(stmt: ast.stmt) -> tuple[str, ast.expr] | None:
    if isinstance(stmt, ast.Assign) and len(stmt.targets) == 1 and isinstance(stmt.targets[0], ast.Name):
        return (stmt.targets[0].id, stmt.value)
    if isinstance(stmt, ast.AnnAssign) and isinstance(stmt.target, ast.Name) and stmt.value is not None:
        return (stmt.target.id, stmt.value)
    return None


class _Scanner:
    def __init__(self, source_lines: Sequence[str] | None) -> None:
        self.ignore_map = _index_ignore_comments(source_lines)
        self.findings: list[tuple[int, str, str]] = []
        self.helper_units: dict[str, tuple[str, str | None]] = {}
        self._return_units: list[tuple[str, str | None]] | None = None

    def scan_module(self, tree: ast.Module) -> list[tuple[int, str, str]]:
        state = _ScopeState()
        for stmt in tree.body:
            state.update_imports(stmt)
        for stmt in tree.body:
            if isinstance(stmt, (ast.FunctionDef, ast.AsyncFunctionDef)):
                self._return_units = []
                self._scan_block(stmt.body, (), state.fork(reset_vars=True))
                if self._return_units:
                    self.helper_units[stmt.name] = self._return_units[-1]
                self._return_units = None
        self._scan_block(tree.body, (), state)
        return self.findings

    def _scan_block(self, stmts: Sequence[ast.stmt], scope: tuple[str, ...], state: _ScopeState) -> None:
        check_calls = self._return_units is None
        for stmt in stmts:
            state.update_imports(stmt)
            if isinstance(stmt, (ast.ClassDef, ast.FunctionDef, ast.AsyncFunctionDef)):
                if check_calls:
                    extra = {p for dec in stmt.decorator_list for p in _collect_patch_calls(dec, state.mod_aliases)}
                    child = state.fork(extra, reset_vars=True)
                    child.clear_name(stmt.name)
                    self._scan_block(stmt.body, (*scope, stmt.name), child)
                state.clear_name(stmt.name)
                continue
            if isinstance(stmt, (ast.With, ast.AsyncWith)):
                extra = set()
                for item in stmt.items:
                    if check_calls:
                        self._check_expr(item.context_expr, scope, state)
                    extra.update(_collect_patch_calls(item.context_expr, state.mod_aliases))
                body_state = _ScopeState(
                    state.mod_aliases, state.sym_aliases, state.patches | extra, state.timestamps, state.durations
                )
                self._scan_block(stmt.body, scope, body_state)
                continue
            if bound := _assigned_target(stmt):
                if check_calls:
                    self._check_expr(bound[1], scope, state)
                state.track_binding(bound[0], bound[1], self.helper_units)
                continue
            if isinstance(stmt, ast.Expr):
                if check_calls:
                    self._check_expr(stmt.value, scope, state)
                    self._check_assert_call(stmt.value, scope, state)
                state.track_append(stmt.value, self.helper_units)
                if _is_inline_patch_stmt(stmt.value):
                    state.patches.update(_collect_patch_calls(stmt.value, state.mod_aliases))
                continue
            if isinstance(stmt, ast.Assert) and check_calls:
                self._check_expr(stmt.test, scope, state)
                self._check_assert_stmt(stmt, scope, state)
                continue
            if isinstance(stmt, ast.Return) and stmt.value is not None and self._return_units is not None:
                unit = state.duration_unit(stmt.value, self.helper_units)
                if unit is not None and unit[0] in {"s", "ms"}:
                    self._return_units.append(unit)
                continue

            if check_calls:
                for child_expr in self._direct_child_exprs(stmt):
                    self._check_expr(child_expr, scope, state)
            self._scan_control_flow(stmt, scope, state)

    def _scan_control_flow(self, stmt: ast.stmt, scope: tuple[str, ...], state: _ScopeState) -> None:
        if isinstance(stmt, ast.If):
            then_state = state.fork()
            self._scan_block(stmt.body, scope, then_state)
            else_state = state.fork()
            if stmt.orelse:
                self._scan_block(stmt.orelse, scope, else_state)
            _join_branches(state, [then_state, else_state])
        elif isinstance(stmt, (ast.For, ast.AsyncFor, ast.While)):
            body_state = state.fork()
            self._scan_block(stmt.body, scope, body_state)
            branches = [state.fork(), body_state]
            if stmt.orelse:
                else_state = body_state.fork()
                self._scan_block(stmt.orelse, scope, else_state)
                branches.append(else_state)
            _join_branches(state, branches)
        elif isinstance(stmt, (ast.Try, ast.TryStar)):
            try_state = state.fork()
            self._scan_block(stmt.body, scope, try_state)
            handler_entry = state.fork()
            _join_branches(handler_entry, [state.fork(), try_state])
            normal = try_state.fork() if stmt.orelse else try_state
            if stmt.orelse:
                self._scan_block(stmt.orelse, scope, normal)
            exits = [normal]
            for handler in stmt.handlers:
                h_state = handler_entry.fork()
                self._scan_block(handler.body, scope, h_state)
                exits.append(h_state)
            _join_branches(state, exits)
            if stmt.finalbody:
                self._scan_block(stmt.finalbody, scope, state)
        elif isinstance(stmt, ast.Match):
            cases = [state.fork() for _ in stmt.cases]
            for case, c_state in zip(stmt.cases, cases):
                self._scan_block(case.body, scope, c_state)
            has_wild = any(
                isinstance(c.pattern, ast.MatchAs) and c.pattern.pattern is None and not c.guard for c in stmt.cases
            )
            if not has_wild:
                cases.append(state.fork())
            _join_branches(state, cases)

    def _direct_child_exprs(self, stmt: ast.stmt) -> Iterator[ast.expr]:
        for field_name, value in ast.iter_fields(stmt):
            if field_name not in {"body", "orelse", "finalbody", "handlers", "cases"}:
                if isinstance(value, ast.expr):
                    yield value
                elif isinstance(value, list):
                    yield from (item for item in value if isinstance(item, ast.expr))

    def _check_expr(self, expr: ast.expr, scope: tuple[str, ...], state: _ScopeState) -> None:
        for _, node in scoped_nodes(expr, scope):
            if isinstance(node, ast.Call) and (target := state.resolve_target(node.func)) is not None:
                mod, attr, captured, cap_patched = target
                if (
                    (mod, attr) in {("time", "sleep"), ("asyncio", "sleep")}
                    and not _is_zero_sleep(node)
                    and not state.is_call_patched(mod, attr, captured, cap_patched)
                    and "real-time-sleep" not in self.ignore_map.get(node.lineno, ())
                ):
                    self.findings.append((node.lineno, f"real-time-sleep {signature(scope, node)}", "real-time-sleep"))

    def _check_assert_call(self, expr: ast.expr, scope: tuple[str, ...], state: _ScopeState) -> None:
        if not isinstance(expr, ast.Call) or not isinstance(expr.func, ast.Attribute) or len(expr.args) < 2:
            return
        if expr.func.attr in {"assertLess", "assertLessEqual"}:
            self._record_timing_check(expr, expr.lineno, expr.args[0], expr.args[1], scope, state)
        elif expr.func.attr in {"assertGreater", "assertGreaterEqual"}:
            self._record_timing_check(expr, expr.lineno, expr.args[1], expr.args[0], scope, state)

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
        if dur is not None and _is_tight_bound(dur[0], _number_value(bound_expr)):
            if "tight-wall-clock" not in self.ignore_map.get(lineno, ()):
                self.findings.append((lineno, f"tight-wall-clock {signature(scope, node)}", "tight-wall-clock"))


def _is_inline_patch_stmt(expr: ast.expr) -> bool:
    if not isinstance(expr, ast.Call):
        return False
    name = _dotted_name(expr.func)
    return name.endswith(".setattr") or name.endswith(".enter_context") or name.endswith(".enter")


def occurrences(tree: ast.AST, source_lines: Sequence[str] | None = None) -> Iterator[tuple[int, str, str]]:
    if isinstance(tree, ast.Module):
        yield from _Scanner(source_lines).scan_module(tree)


def _file_occurrences(root: Path, name: str) -> Iterator[tuple[int, str, str]]:
    source_bytes = (root / name).read_bytes()
    tree = ast.parse(source_bytes, filename=name)
    lines = source_bytes.decode("utf-8", errors="replace").splitlines()
    return occurrences(tree, lines)


def check(root: Path, files: Sequence[str], baseline: dict[str, dict[str, int]]) -> Iterator[str]:
    for name in files:
        if is_test_file(name):
            seen: Counter[str] = Counter()
            for line, identity, rule in _file_occurrences(root, name):
                seen[identity] += 1
                if seen[identity] > baseline.get(name, {}).get(identity, 0):
                    yield f"{name}:{line}: [{rule}] {RULE_ADVICE[rule]}"


def prune(root: Path, files: Sequence[str], baseline: dict[str, dict[str, int]]) -> dict[str, dict[str, int]]:
    updated: dict[str, dict[str, int]] = {}
    file_set = set(files)
    for name, allowed in baseline.items():
        if name in file_set and is_test_file(name):
            current = Counter(identity for _, identity, _ in _file_occurrences(root, name))
            kept = {ident: min(count, current[ident]) for ident, count in allowed.items() if current[ident] > 0}
            if kept:
                updated[name] = kept
    return updated


if __name__ == "__main__":
    raise SystemExit(run_check("flaky-test", check, prune=prune))
