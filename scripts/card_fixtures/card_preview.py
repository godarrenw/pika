"""Render the presentation components used by the fixture builders as inert HTML."""

import html
from itertools import groupby
from pathlib import Path
import re

# Consume literal spans first. Card text never becomes an HTML attribute or raw markup.
INLINE = re.compile(
    r"(?P<escaped>\\[^\w\s])|(?P<code>`([^`\n]+)`)|(?P<bold>\*\*(.+?)\*\*)"
    r"|(?P<font><font color=['\"]grey['\"]>(.*?)</font>)|(?P<br><br\s*/?>)",
    re.DOTALL,
)


def _text(text):
    return html.escape(html.unescape(text))


def _inline(text):
    parts = []
    start = 0
    for match in INLINE.finditer(text):
        parts.append(_text(text[start : match.start()]))
        token = match[0]
        if match["escaped"]:
            parts.append(_text(token[1:]))
        elif match["code"]:
            parts.append("<code>" + html.escape(token[1:-1]) + "</code>")
        elif match["bold"]:
            parts.append("<strong>" + _inline(token[2:-2]) + "</strong>")
        elif match["font"]:
            parts.append('<span class="muted">' + _inline(token.split(">", 1)[1][:-7]) + "</span>")
        else:
            parts.append("<br>")
        start = match.end()
    return "".join(parts) + _text(text[start:])


def _elements(nodes):
    return "".join(_element(node) for node in nodes)


def _element(node):
    tag = node["tag"]
    if tag == "plain_text":
        return html.escape(node["content"])
    if tag in ("markdown", "lark_md"):
        size = " notation" if node.get("text_size") == "notation" else ""
        return f'<div class="md{size}">{_inline(node["content"])}</div>'
    if tag == "hr":
        return "<hr>"
    if tag == "div":
        return '<div class="paragraph">' + _element(node["text"]) + "</div>"
    if tag == "button":
        style = html.escape(node.get("type", "default"), quote=True)
        return f'<button type="button" disabled class="{style}">{_element(node["text"])}</button>'
    if tag == "column_set":
        return '<div class="columns">' + _elements(node["columns"]) + "</div>"
    if tag in ("column", "form"):
        return '<div class="stack">' + _elements(node["elements"]) + "</div>"
    if tag == "collapsible_panel":
        expanded = " open" if node.get("expanded") else ""
        title = _element(node["header"]["title"])
        return f"<details{expanded}><summary>{title}</summary>{_elements(node['elements'])}</details>"
    if tag == "input":
        label = _element(node["label"]) if "label" in node else ""
        value = html.escape(node.get("default_value", ""))
        if node.get("input_type") == "multiline_text":
            field = f"<textarea rows='4' readonly>{value}</textarea>"
        else:
            field = f'<input readonly value="{value}">'
        return f"<label>{label}{field}</label>"
    raise ValueError(f"No HTML preview for card component {tag!r}")


def _card(card):
    header = card["header"]
    color = html.escape(header.get("template", "blue"), quote=True)
    title = _element(header["title"])
    subtitle = "<small>" + _element(header["subtitle"]) + "</small>" if "subtitle" in header else ""
    content = _elements(card["body"]["elements"])
    return f"""<article class="card" lang="zh-CN"><header class="{color}">
    <h3>{title}</h3>{subtitle}</header><div class="body stack">{content}</div></article>"""


def preview_page(cards):
    css = Path(__file__).with_name("preview.css").read_text(encoding="utf-8")
    groups = []
    sections = []
    highlights = []
    for group, ids in groupby(cards, key=lambda key: key.split("-", 1)[0]):
        links = []
        for key in ids:  # IDs are local fixture names, never card data.
            name = key.split("-", 1)[1].replace("-", " ").capitalize()
            links.append(f'<a href="#{key}">{name}</a>')
            highlights.append(f'body:has(#{key}:target) nav a[href="#{key}"]')
            card = _card(cards[key])
            sections.append(f"""<section class="fixture" id="{key}">
              <div class="heading"><div><code>{key}</code><h1>{name}</h1></div>
                <a class="json" href="{key}.json">View JSON</a></div>
              <div class="comparison">
                <div><h2>Desktop</h2>{card}</div>
                <div><h2>Mobile</h2>{card}</div>
              </div></section>""")
        groups.append(f'<div class="group"><h2>{group.capitalize()}</h2>{"".join(links)}</div>')
    highlights.append("body:not(:has(.fixture:target)) .group:first-child a:first-of-type")
    css += ", ".join(highlights) + "{background:#e8eafb;color:#363d8e;font-weight:650}"
    return f"""<!doctype html>
<html lang="en"><head><meta charset="utf-8"><meta name="viewport" content="width=device-width, initial-scale=1">
<meta http-equiv="Content-Security-Policy" content="default-src 'none'; style-src 'unsafe-inline'; form-action 'none'">
<title>Pika · Card fixtures</title><style>{css}</style></head><body>
<aside><div class="brand">Pika <span>/</span> Card fixtures</div>
<nav aria-label="Fixtures">{"".join(groups)}</nav></aside>
<main>{"".join(sections)}</main></body></html>
"""
