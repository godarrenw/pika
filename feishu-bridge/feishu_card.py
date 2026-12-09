"""Shared Card 2.0 presentation for the bridge and patrol tools."""

import html
import json
import re


MAX_TITLE_CHARS = 16


def card_config():
    return {"update_multi": True, "width_mode": "compact"}


def plain_text(content):
    return {"tag": "plain_text", "content": content}


def callback_button(label, value, *, style="default", form_name=None):
    if not isinstance(value, dict) or not all(isinstance(key, str) for key in value):
        raise ValueError("Card callback value must be a JSON object with string keys")
    json.dumps(value, allow_nan=False)
    button = {
        "tag": "button",
        "type": style,
        "text": plain_text(label),
        "behaviors": [{"type": "callback", "value": value}],
    }
    if form_name is not None:
        button.update(name=form_name, form_action_type="submit", width="fill")
    return button


def short_title(text, limit=MAX_TITLE_CHARS):
    text = " ".join(text.split())
    return text if len(text) <= limit else text[: limit - 1].rstrip() + "…"


def card_header(title, color, *, subtitle=""):
    header = {"title": plain_text(short_title(title)), "template": color}
    if subtitle.strip():
        header["subtitle"] = plain_text(short_title(subtitle, 32))
    return header


def notation(text):
    normalized = html.escape(" ".join(text.split()))
    escaped = re.sub(r"[`*_\[\]~]", lambda match: f"&#{ord(match[0])};", normalized)
    return {"tag": "markdown", "text_size": "notation", "content": f"<font color='grey'>{escaped}</font>"}


def button_row(*buttons):
    if len(buttons) == 1:
        return dict(buttons[0], width="fill")
    flex_mode = {2: "bisect", 3: "trisect"}[len(buttons)]
    return {
        "tag": "column_set",
        "flex_mode": flex_mode,
        "horizontal_spacing": "small",
        "columns": [
            {"tag": "column", "width": "weighted", "weight": 1, "elements": [dict(button, width="fill")]}
            for button in buttons
        ],
    }


def collect_text_fragments(node, out):
    if isinstance(node, str):
        text = " ".join(node.split())
        if text:
            out.append(text)
    elif isinstance(node, list):
        for item in node:
            collect_text_fragments(item, out)
    elif isinstance(node, dict):
        if node.get("tag") == "button":
            return
        for key in ("title", "subtitle", "text", "content", "header", "body", "elements", "columns"):
            if key in node:
                collect_text_fragments(node[key], out)


def extract_message_text(source, *, extract_post_text=None):
    if not isinstance(source, dict):
        return ""
    msg_type = source.get("msg_type") or source.get("message_type") or ""
    raw = source.get("content", "")
    if msg_type == "post" and extract_post_text is not None:
        post_raw = raw if isinstance(raw, str) else json.dumps(raw, ensure_ascii=False)
        extracted = extract_post_text({"message_type": "post", "content": post_raw})
        if extracted:
            return " ".join(extracted.split())
    if isinstance(raw, dict):
        if isinstance(raw.get("text"), str):
            return " ".join(raw["text"].split())
        parts = []
        collect_text_fragments(raw, parts)
        if parts:
            return " ".join(parts)
        return " ".join(json.dumps(raw, ensure_ascii=False).split())
    if isinstance(raw, str):
        try:
            parsed = json.loads(raw)
        except ValueError:
            parsed = None
        if isinstance(parsed, dict):
            if isinstance(parsed.get("text"), str):
                return " ".join(parsed["text"].split())
            parts = []
            collect_text_fragments(parsed, parts)
            if parts:
                return " ".join(parts)
    return " ".join(str(raw or "").split())
