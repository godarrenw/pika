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
