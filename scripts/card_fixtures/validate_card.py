"""Check Pika's interactive card envelopes, callbacks and mobile Markdown conventions.

Pass JSON files or - for stdin. Each diagnostic identifies a field in the
payload. Compatibility findings, including raw Markdown tables, exit nonzero.
"""

import argparse
import json
from pathlib import Path
import re
import sys

MAX_CARD_BYTES = 28 * 1024  # Pika's compact UTF-8 wire budget.
MAX_ELEMENTS = 200  # Includes nested components and tagged text such as button labels.

# Only traverse presentation slots. A callback value or chart data row can itself look like a component.
TEXT_SLOTS = ("text", "title", "subtitle", "label", "placeholder", "alt", "extra", "icon")
REQUIRED_CHILDREN = {
    "column_set": "columns",
    "column": "elements",
    "form": "elements",
    "collapsible_panel": "elements",
    "interactive_container": "elements",
    "action": "actions",
    "note": "elements",
}
COMPONENTS = set(
    """action button chart checker collapsible_panel column column_set date_picker date_time_picker div form hr img
    img_combination input interactive_container lark_md markdown multi_select_person multi_select_static note overflow
    person person_list picker_datetime picker_time plain_text select_img select_person select_static standard_icon
    custom_icon table text_tag time_picker""".split()
)
MARKDOWN_TAGS = set("a at audio br font hr link local_datetime number_tag person raw text_tag".split())
FENCE = re.compile(r"^\s*(`{3,}|~{3,})(.*)$")
LITERALS = re.compile(r"\\.|(?<!`)(`+)(?!`).*?(?<!`)\1(?!`)")
TAG = re.compile(r"</?([a-zA-Z][\w-]*)(?=[\s/>])[^>]*>")
SEPARATOR = re.compile(r"\s*\|?\s*:?-{3,}:?\s*(?:\|\s*:?-{3,}:?\s*)*\|?\s*")
THEMATIC_BREAK = re.compile(r" {0,3}([*_-])(?:[ \t]*\1){2,}[ \t]*")


def _unclosed_bold(paragraph):
    opened = set()
    for match in re.finditer(r"\*\*|__", paragraph):
        marker = match[0]
        before = paragraph[match.start() - 1] if match.start() else " "
        after = paragraph[match.end()] if match.end() < len(paragraph) else " "
        if marker == "__" and before.isalnum() and after.isalnum():
            continue  # An underscore inside an identifier is literal.
        if marker in opened and not before.isspace():
            opened.remove(marker)
        elif marker not in opened and not after.isspace():
            opened.add(marker)
        else:
            return True
    return bool(opened)


def markdown_issues(content):
    prose = []
    opening = ""
    for line in content.splitlines():
        fence = FENCE.fullmatch(line)
        if opening:
            if fence and fence[1].startswith(opening) and not fence[2].strip():
                opening = ""
        elif fence and not (fence[1].startswith("`") and "`" in fence[2]):
            opening = fence[1]
            prose.append("")
        elif THEMATIC_BREAK.fullmatch(line):
            prose.append("")
        else:
            prose.append(LITERALS.sub("x", line))
    if opening:
        yield "unclosed code fence"
    if any("|" in a and "|" in b and SEPARATOR.fullmatch(b) for a, b in zip(prose, prose[1:])):
        yield "raw Markdown table can overflow on mobile"
    text = "\n".join(prose)
    if any(_unclosed_bold(p) for p in re.split(r"\n[ \t]*\n", text)):
        yield "unclosed bold marker"
    for tag in sorted({m[1].lower() for m in TAG.finditer(text)} - MARKDOWN_TAGS):
        yield f"unsupported Markdown tag <{tag}>"


def _nonblank(value):
    return isinstance(value, str) and bool(value.strip())


def _callback_issues(value, path, button):
    if not isinstance(value, dict) or not value or not all(_nonblank(k) for k in value):
        yield f"{path}: expected a nonempty callback object with string keys"
        return
    if button.get("form_action_type") == "submit":
        if not _nonblank(button.get("name")) or value.get("form") != button["name"]:
            yield f"{path}.form: must match the submit button name"
        return
    action = value.get("action")
    if not _nonblank(action):
        yield f"{path}.action: missing or empty callback action"
        return

    # Check routing and replay fields consumed by Pika's callback handlers.
    required = ()
    inbox_only = action in ("takeover", "send_draft")
    shared = action in ("dismiss", "snooze")
    inbox_row = value.get("type") == "inbox_card" or "card_id" in value or "revision" in value
    if inbox_only or action.startswith("draft_") or (shared and inbox_row):
        required = ("card_id", "nonce")
        if type(value.get("revision")) is not int:
            yield f"{path}.revision: expected an integer"
        if (inbox_only or shared) and value.get("type") != "inbox_card":
            yield f"{path}.type: expected inbox_card"
    elif action in ("approve", "revise") or shared:
        required = ("proposal_id", "nonce")
    elif action in ("approve_once", "deny"):
        required = ("approval_id", "nonce")
    elif action in ("slash", "confirm_slash"):
        required = ("command",)
        if "argument" in value and not isinstance(value["argument"], str):
            yield f"{path}.argument: expected a string"
    elif action == "control_view":
        required = ("view",)
    elif action == "control_stop":
        required = ("ticket",)
    elif action == "progress_retry_model":
        required = ("ticket", "argument")
    for key in required:
        if not _nonblank(value.get(key)):
            yield f"{path}.{key}: missing or empty callback field"


def _button_issues(button, path, schema):
    label = button.get("text")
    if (
        not isinstance(label, dict)
        or label.get("tag") not in ("plain_text", "lark_md")
        or not _nonblank(label.get("content"))
    ):
        yield f"{path}.text: expected a nonempty button label"
    if schema == "1.0" and "behaviors" not in button:
        if "value" in button:
            yield from _callback_issues(button["value"], path + ".value", button)
        elif not (
            _nonblank(button.get("url"))
            or isinstance(button.get("multi_url"), dict)
            and _nonblank(button["multi_url"].get("url"))
        ):
            yield f"{path}: expected a callback value or URL"
        return
    behaviors = button.get("behaviors")
    if not isinstance(behaviors, list) or not behaviors:
        yield f"{path}.behaviors: expected at least one button behavior"
        return
    for i, behavior in enumerate(behaviors):
        where = f"{path}.behaviors[{i}]"
        kind = behavior.get("type") if isinstance(behavior, dict) else None
        if kind == "callback":
            yield from _callback_issues(behavior.get("value"), where + ".value", button)
        elif kind == "open_url":
            if not _nonblank(behavior.get("default_url")):
                yield f"{where}.default_url: expected a destination"
        else:
            yield f"{where}.type: unsupported button behavior {kind!r}"


def validate_card(card) -> list[str]:
    """Return path-qualified diagnostics. An empty list means the card passed."""
    if not isinstance(card, dict):
        return ["$: expected a card object"]
    try:
        size = len(json.dumps(card, ensure_ascii=False, separators=(",", ":"), allow_nan=False).encode())
    except (TypeError, ValueError, RecursionError) as exc:
        return [f"$: invalid JSON payload ({exc})"]
    if size > MAX_CARD_BYTES:
        return [f"$: payload is {size} bytes (limit {MAX_CARD_BYTES})"]

    errors = []
    schema = card.get("schema", "1.0")
    if schema not in ("1.0", "2.0"):
        return [f"$.schema: unsupported card version {schema!r}"]
    count = 0

    def children(items, path, *, columns=False):
        if not isinstance(items, list):
            errors.append(f"{path}: expected a list of components")
            return
        for i, child in enumerate(items):
            where = f"{path}[{i}]"
            if columns and isinstance(child, dict) and child.get("tag") != "column":
                errors.append(f"{where}.tag: expected column")
            visit(child, where)

    def visit(node, path):
        nonlocal count
        count += 1
        tag = node.get("tag") if isinstance(node, dict) else None
        if not isinstance(tag, str) or tag not in COMPONENTS:
            errors.append(f"{path}.tag: unsupported card component {tag!r}")
            return
        if schema == "2.0" and tag in ("action", "note"):
            errors.append(f"{path}.tag: legacy {tag!r} component in a 2.0 card")
        if tag in ("markdown", "lark_md", "plain_text"):
            content = node.get("content")
            if not isinstance(content, str):
                errors.append(f"{path}.content: expected text")
            elif tag != "plain_text":
                errors.extend(f"{path}.content: {issue}" for issue in markdown_issues(content))
        if tag == "button":
            errors.extend(_button_issues(node, path, schema))
        if key := REQUIRED_CHILDREN.get(tag):
            children(node.get(key), f"{path}.{key}", columns=tag == "column_set")
        for key in TEXT_SLOTS:
            if key in node:
                visit(node[key], f"{path}.{key}")
        if "header" in node:
            header = node["header"]
            visit(header.get("title") if isinstance(header, dict) else None, f"{path}.header.title")
        if "fields" in node:  # JSON 1.0 div.fields wraps tagged text in untagged objects.
            fields = node["fields"]
            if not isinstance(fields, list):
                errors.append(f"{path}.fields: expected a list")
            else:
                for i, field in enumerate(fields):
                    visit(field.get("text") if isinstance(field, dict) else None, f"{path}.fields[{i}].text")

    header = card.get("header")
    title = header.get("title") if isinstance(header, dict) else None
    if not isinstance(title, dict) or title.get("tag") != "plain_text" or not _nonblank(title.get("content")):
        errors.append("$.header.title: expected a nonempty plain_text title")
    else:
        visit(title, "$.header.title")
    if isinstance(header, dict) and "subtitle" in header:
        visit(header["subtitle"], "$.header.subtitle")
    if schema == "2.0":
        if "elements" in card:
            errors.append("$.elements: use body.elements for a 2.0 card")
        body = card.get("body")
        elements = body.get("elements") if isinstance(body, dict) else None
        path = "$.body.elements"
    else:
        if "body" in card:
            errors.append("$.body: body.elements requires schema 2.0")
        elements = card.get("elements")
        path = "$.elements"
    if elements == []:
        errors.append(f"{path}: expected at least one component")
    children(elements, path)
    if count > MAX_ELEMENTS:
        errors.append(f"$: {count} elements (limit {MAX_ELEMENTS})")
    return errors


def main(argv=None):
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("files", nargs="+", help="card JSON files (use - for stdin)")
    errors = []
    for name in parser.parse_args(argv).files:
        try:
            data = sys.stdin.read() if name == "-" else Path(name).read_text(encoding="utf-8")
            issues = validate_card(json.loads(data))
        except (OSError, ValueError, RecursionError) as exc:
            issues = [str(exc)]
        if issues:
            errors.extend(f"{name}: {issue}" for issue in issues)
        else:
            print(f"OK {name}")
    for error in errors:
        print(error, file=sys.stderr)
    return int(bool(errors))


if __name__ == "__main__":
    sys.exit(main())
