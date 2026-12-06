"""Require an explicit timeout on subprocess.run, including directly imported aliases."""

import ast

if __package__:
    from .ratchet_baseline import occurrence_errors, run_check, scoped_nodes, signature
else:
    from ratchet_baseline import occurrence_errors, run_check, scoped_nodes, signature


def occurrences(tree):
    module_aliases = {((), "subprocess")}
    run_aliases = set()
    for scope, node in scoped_nodes(tree):
        if isinstance(node, ast.Import):
            module_aliases.update((scope, item.asname or item.name) for item in node.names if item.name == "subprocess")
        if isinstance(node, ast.ImportFrom) and node.module == "subprocess" and node.level == 0:
            run_aliases.update((scope, item.asname or item.name) for item in node.names if item.name == "run")

    for scope, node in scoped_nodes(tree):
        if not isinstance(node, ast.Call) or any(kw.arg == "timeout" for kw in node.keywords):
            continue
        func = node.func
        if isinstance(func, ast.Name):
            aliases, name = run_aliases, func.id
        elif isinstance(func, ast.Attribute) and func.attr == "run" and isinstance(func.value, ast.Name):
            aliases, name = module_aliases, func.value.id
        else:
            continue
        if any((scope[:depth], name) in aliases for depth in range(len(scope) + 1)):
            yield node.lineno, signature(scope, node)


def check(root, files, baseline):
    return occurrence_errors(root, files, baseline, occurrences, "set timeout= on subprocess.run")


if __name__ == "__main__":
    raise SystemExit(run_check("subprocess-timeout", check))
