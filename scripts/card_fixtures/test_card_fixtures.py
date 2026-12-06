"""Wire-format and offline preview invariants for the local card fixtures."""

from html.parser import HTMLParser
import json
from pathlib import Path
import subprocess
import sys

import pytest

from scripts.card_fixtures import render_fixtures as runner
from scripts.card_fixtures.validate_card import validate_card


def card(*elements):
    return {
        "schema": "2.0",
        "header": {"title": {"tag": "plain_text", "content": "Review"}},
        "body": {"elements": list(elements)},
    }


def button(**fields):
    return {"tag": "button", "text": {"tag": "plain_text", "content": "Review"}, **fields}


def callback(value):
    return {"behaviors": [{"type": "callback", "value": value}]}


def test_valid_legacy_card_and_nested_markdown():
    payload = {
        "header": {"title": {"tag": "plain_text", "content": "Review"}},
        "elements": [
            {"tag": "div", "fields": [{"is_short": True, "text": {"tag": "lark_md", "content": "**Draft**"}}]},
            {"tag": "action", "actions": [button(value={"action": "open"}), button(url="https://example.invalid")]},
        ],
    }
    assert validate_card(payload) == []
    payload["elements"][0]["fields"][0]["text"]["content"] = "<iframe>Draft</iframe>"
    assert validate_card(payload) == ["$.elements[0].fields[0].text.content: unsupported Markdown tag <iframe>"]


def test_valid_behaviors_including_opaque_callback_data():
    payload = card(
        button(behaviors=[{"type": "open_url", "default_url": "https://example.invalid"}]),
        button(**callback({"action": "slash", "command": "panel", "argument": "", "extra": {"tag": "button"}})),
        {
            "tag": "form",
            "name": "command",
            "elements": [button(**callback({"form": "slash_title"}), name="slash_title", form_action_type="submit")],
        },
    )
    assert validate_card(payload) == []


@pytest.mark.parametrize(
    ("payload", "path"),
    [
        (None, "$:"),
        ({"body": {"elements": []}}, "$.header.title"),
        ({"schema": "3.0"}, "$.schema"),
        ({"schema": "2.0", "elements": [{"tag": "hr"}]}, "$.body.elements"),
        ({"body": {"elements": [{"tag": "hr"}]}}, "$.body:"),
        (card(), "$.body.elements"),
        (card(None), "$.body.elements[0].tag"),
        (card({"tag": "made_up"}), "$.body.elements[0].tag"),
        (card({"tag": "form", "elements": {}}), "$.body.elements[0].elements"),
        (card({"tag": "markdown", "content": None}), "$.body.elements[0].content"),
    ],
)
def test_malformed_structure(payload, path):
    assert any(error.startswith(path) for error in validate_card(payload))


@pytest.mark.parametrize(
    ("fields", "field"),
    [
        ({"text": {"tag": "plain_text", "content": " "}, **callback({"action": "open"})}, "text"),
        ({"value": {"action": "old_wire_format"}}, "behaviors"),
        ({"behaviors": []}, "behaviors"),
        ({"behaviors": [{"type": "callback"}]}, "behaviors[0].value"),
        (callback({}), "behaviors[0].value"),
        (callback({"nonce": "n"}), "behaviors[0].value.action"),
        (callback({"action": ""}), "behaviors[0].value.action"),
        (callback({"action": "slash"}), "behaviors[0].value.command"),
        (callback({"action": "snooze", "card_id": "c", "nonce": "n", "revision": 1}), "behaviors[0].value.type"),
        (callback({"action": "approve", "proposal_id": "p"}), "behaviors[0].value.nonce"),
        (callback({"action": "approve", "nonce": "n"}), "behaviors[0].value.proposal_id"),
        (callback({"action": "approve_once", "nonce": "n"}), "behaviors[0].value.approval_id"),
        (
            callback({"type": "inbox_card", "action": "snooze", "nonce": "n", "revision": 1}),
            "behaviors[0].value.card_id",
        ),
        (
            callback({"type": "inbox_card", "action": "snooze", "card_id": "c", "nonce": "n"}),
            "behaviors[0].value.revision",
        ),
        ({"form_action_type": "submit", "name": "send_c", **callback({"form": "send_b"})}, "behaviors[0].value.form"),
        (
            {"behaviors": [{"type": "open_url", "default_url": "https://example.invalid"}, {"type": "callback"}]},
            "behaviors[1].value",
        ),
    ],
)
def test_invalid_nested_button(fields, field):
    payload = card({"tag": "column_set", "columns": [{"tag": "column", "elements": [button(**fields)]}]})
    path = f"$.body.elements[0].columns[0].elements[0].{field}:"
    assert any(error.startswith(path) for error in validate_card(payload))


@pytest.mark.parametrize(
    ("content", "issue"),
    [
        ("| Name | Date |\n| :--- | ---: |\n| Preview | Today |", "raw Markdown table"),
        ("Name | Date\n--- | ---\nPreview | Today", "raw Markdown table"),
        ("**unfinished", "unclosed bold marker"),
        ("**one\n\n**two", "unclosed bold marker"),
        ("__unfinished", "unclosed bold marker"),
        ("before\n````py\nprint(1)\n```", "unclosed code fence"),
        ("~~~py\n```", "unclosed code fence"),
        ("Hi <iframe></iframe>", "unsupported Markdown tag <iframe>"),
    ],
)
def test_markdown_compatibility(content, issue):
    errors = validate_card(card({"tag": "markdown", "content": content}))
    assert len(errors) == 1 and issue in errors[0]


def test_literal_code_and_plain_text_are_not_markdown():
    content = (
        "**Ready** <font color='grey'>for review</font><br>\n"
        "**`inline`**\n***\n```<aside> **```\n"
        r"\*\* and `** <aside> |`"
        "\n"
        "~~~md\n** <aside>\nA | B\n--- | ---\n~~~"
    )
    assert (
        validate_card(
            card(
                {"tag": "markdown", "content": content},
                {"tag": "div", "text": {"tag": "plain_text", "content": "** <aside>"}},
            )
        )
        == []
    )


def test_nested_component_limit_includes_header_and_labels():
    # One header title + one form + 198 rules = 200.
    form = {"tag": "form", "name": "test", "elements": [{"tag": "hr"}] * 198}
    assert validate_card(card(form)) == []
    form["elements"][-1] = button(**callback({"action": "open"}))
    assert validate_card(card(form)) == ["$: 201 elements (limit 200)"]


def test_utf8_wire_size_boundary():
    md = {"tag": "markdown", "content": ""}
    payload = card(md)
    overhead = len(json.dumps(payload, ensure_ascii=False, separators=(",", ":")).encode())
    count, extra = divmod(28 * 1024 - overhead, 3)
    md["content"] = "字" * count + "a" * extra
    assert validate_card(payload) == []
    md["content"] += "x"
    assert validate_card(payload) == ["$: payload is 28673 bytes (limit 28672)"]


class Gallery(HTMLParser):
    def __init__(self):
        super().__init__()
        self.sections = {}
        self.links = []
        self.current = None

    def handle_starttag(self, tag, attrs):
        attrs = dict(attrs)
        if tag == "section":
            self.current = self.sections.setdefault(attrs["id"], [])
        if tag == "a":
            self.links.append(attrs["href"])

    def handle_endtag(self, tag):
        if tag == "section":
            self.current = None

    def handle_data(self, data):
        if self.current is not None and data.strip():
            self.current.append(data.strip())


def test_real_builder_gallery_in_empty_home(tmp_path):
    output = tmp_path / "gallery"
    script = Path(runner.__file__).resolve()
    # An isolated interpreter catches even import-time access to Pika state or transport.
    entrypoint = """
import os, runpy, sys
def offline(event, args):
    if event.startswith(("socket.connect", "socket.getaddrinfo", "subprocess.Popen")):
        raise AssertionError(event)
    if event == "open" and isinstance(args[0], str):
        parts = args[0].split(os.sep)
        if ".pika-feishu" in parts or parts[-2:] == ["deploy", "pika.toml"]:
            raise AssertionError("opened deployment state or configuration")
sys.addaudithook(offline)
sys.argv = sys.argv[1:]
runpy.run_path(sys.argv[0], run_name="__main__")
"""
    command = [sys.executable, "-IS", "-c", entrypoint, str(script), "--output", str(output), "--shot"]
    result = subprocess.run(
        command,
        cwd=tmp_path,
        env={"HOME": str(tmp_path), "PIKA_HOME": str(tmp_path), "PIKA_CONFIG": ""},
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == 0, result.stderr
    assert "PNG capture skipped" in result.stderr

    titles = {
        "control-panel": "Pika 控制台",
        "control-progress": "评审进度",
        "control-edit-draft": "修改草稿",
        "control-risk-approval": "发布样张",
        "inbox-active": "待确认",
        "inbox-draft": "待确认",
        "inbox-resolved": "已自行处理",
        "approval-pending": "确认评审通知",
        "approval-executed": "确认评审通知",
    }
    assert {file.stem for file in output.glob("*.json")} == titles.keys()
    page = Gallery()
    page.feed((output / "index.html").read_text(encoding="utf-8"))
    assert page.sections.keys() == titles.keys()
    for key, title in titles.items():
        payload = json.loads((output / f"{key}.json").read_text(encoding="utf-8"))
        assert validate_card(payload) == []
        assert payload["header"]["title"]["content"] == title
        assert page.sections[key].count(title) == 2
        assert {"Desktop", "Mobile"}.issubset(page.sections[key])
        assert f"#{key}" in page.links and f"{key}.json" in page.links
    assert "直接发出" in page.sections["inbox-draft"] and "直接发出" in page.sections["approval-pending"]
    assert "直接发出" not in page.sections["approval-executed"]


def test_rejects_entire_invalid_batch_before_writing(monkeypatch, tmp_path):
    monkeypatch.setattr(
        runner, "build_fixtures", lambda: {"good-card": card({"tag": "hr"}), "bad-card": card(button())}
    )
    with pytest.raises(ValueError, match=r"bad-card: \$\.body\.elements\[0\]\.behaviors"):
        runner.render_fixtures(tmp_path)
    assert list(tmp_path.iterdir()) == []


def test_validator_cli_reports_bad_files_alongside_valid_ones(tmp_path, capsys):
    from scripts.card_fixtures.validate_card import main

    path = tmp_path / "card.json"
    path.write_text(json.dumps(card({"tag": "hr"})), encoding="utf-8")
    bad = tmp_path / "broken.json"
    bad.write_text("{", encoding="utf-8")
    assert main([str(bad), str(path)]) == 1
    output = capsys.readouterr()
    assert str(bad) in output.err and f"OK {path}" in output.out
