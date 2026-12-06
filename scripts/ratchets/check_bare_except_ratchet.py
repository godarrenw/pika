"""Flag bare handlers and broad Exception handlers whose only action is pass."""

import ast

if __package__:
    from .ratchet_baseline import occurrence_errors, run_check, scoped_nodes, signature
else:
    from ratchet_baseline import occurrence_errors, run_check, scoped_nodes, signature

TRY_NODES = (ast.Try, getattr(ast, "TryStar", ast.Try))


def occurrences(tree):
    for scope, node in scoped_nodes(tree):
        if not isinstance(node, TRY_NODES):
            continue
        for handler in node.handlers:
            broad = isinstance(handler.type, ast.Name) and handler.type.id == "Exception"
            if handler.type is None or (broad and all(isinstance(statement, ast.Pass) for statement in handler.body)):
                yield handler.lineno, signature(scope, *node.body, handler)


def check(root, files, baseline):
    return occurrence_errors(root, files, baseline, occurrences, "narrow the exception or report/re-raise it")


if __name__ == "__main__":
    raise SystemExit(run_check("bare-except", check))
