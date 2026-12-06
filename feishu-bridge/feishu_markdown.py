"""Normalize Markdown for Feishu CardKit and plain message bubbles."""

import html
import re
import unicodedata


_FENCE = re.compile(r"^[ \t]*(`{3,}|~{3,})(.*)$")
_WRAPPER_LANGUAGES = {"", "markdown", "md"}
_HEADING = re.compile(r"^ {0,3}(#{1,6})[ \t]+(.+?)(?:[ \t]+#+)?[ \t]*$")
_HR = re.compile(r"^ {0,3}([-*_])(?:[ \t]*\1){2,}[ \t]*$")
_INLINE_CODE = re.compile(r"(?<![\\`])(`+)(?!`)(.+?)(?<!`)\1(?!`)")
_TABLE_PIPE = re.compile(r"(?<!\\)(?:\\\\)*(\|)")


def _closes_fence(match, opening):
    return match[1].startswith(opening) and not match[2].strip()


FORBIDDEN_TERMS = ("门禁", "夹具", "代币", "兜底", "闭环", "抓手")


def find_forbidden_terms(text, *, terms=FORBIDDEN_TERMS) -> list[str]:
    """Return distinct style warnings in the order they appear in prose."""
    prose = []
    opening = None
    for line in text.splitlines():
        fence = _FENCE.fullmatch(line)
        if opening:
            if fence and _closes_fence(fence, opening):
                opening = None
        elif fence:
            opening = fence[1]
            prose.append("")
        elif not line.lstrip().startswith(">"):
            prose.append(line)
        else:
            prose.append("")

    literals = re.compile(
        _INLINE_CODE.pattern + r'|「[^」]*」|“[^”]*”|『[^』]*』|\\"(?:(?!\\").)*\\"|"(?:\\.|[^"\\])*"',
        re.DOTALL,
    )
    pattern = "|".join(re.escape(term) for term in terms if term)
    if not pattern:
        return []
    hits = {}
    for paragraph in re.split(r"\n[ \t]*\n", "\n".join(prose)):
        for hit in re.findall(pattern, literals.sub(" ", paragraph)):
            hits[hit] = None
    return list(hits)


def unwrap_outer_markdown_fence(text):
    """Unwrap a prose response enclosed by a generic or Markdown fence."""
    if not isinstance(text, str):
        return ""
    lines = text.removeprefix("\ufeff").replace("\r\n", "\n").replace("\r", "\n").strip("\n").split("\n")
    start, end = 0, len(lines)
    while start < end:
        while start < end and not lines[start].strip():
            start += 1
        while start < end and not lines[end - 1].strip():
            end -= 1
        if start == end:
            break
        opening = _FENCE.fullmatch(lines[start])
        if not opening or opening[2].strip().casefold() not in _WRAPPER_LANGUAGES:
            break
        closing = None
        nested = [opening[1]]
        for index in range(start + 1, end):
            match = _FENCE.fullmatch(lines[index])
            if match and _closes_fence(match, nested[-1]):
                nested.pop()
                if not nested:
                    closing = index
                    break
            elif match and match[2].strip() and len(match[1]) <= len(nested[-1]):
                nested.append(match[1])
        if closing is not None and closing != end - 1:
            break
        start += 1
        if closing is not None:
            end = closing
    return "\n".join(lines[start:end])


def escape_markdown_text(text):
    return re.sub(r"([\\`*_{}\[\]()#+\-.!|>~$])", r"\\\1", text)


_CHINESE_PAIRS = (
    ("“", "”"),
    ("「", "」"),
    ("『", "』"),
    ("《", "》"),
    ("（", "）"),
    ("【", "】"),
)
_CJK_PUNCT_AFTER_BOLD = set("：，。；！？、（【《「『“—…")


def _is_punct_or_symbol(ch):
    return bool(ch) and unicodedata.category(ch)[0] in ("P", "S")


def _is_word_char(ch):
    return bool(ch) and unicodedata.category(ch)[0] in ("L", "N")


def _normalize_bold_boundaries(line):
    for left, right in _CHINESE_PAIRS:
        line = re.sub(
            rf"(?<!\\)\*\*{re.escape(left)}([^*\n]+?){re.escape(right)}\*\*",
            rf"{left}**\1**{right}",
            line,
        )

    parts = []
    pos = 0
    for match in re.finditer(r"(?<!\\)\*\*([^*\n]+?)\*\*", line):
        start, end = match.span()
        inner = match.group(1)
        prev_ch = line[start - 1] if start > 0 else ""
        next_ch = line[end] if end < len(line) else ""
        parts.append(line[pos:start])
        if _is_word_char(prev_ch) and _is_punct_or_symbol(inner[0]):
            parts.append(" ")
        parts.append(match.group(0))
        if next_ch and not next_ch.isspace():
            if next_ch in _CJK_PUNCT_AFTER_BOLD or (_is_punct_or_symbol(inner[-1]) and _is_word_char(next_ch)):
                parts.append(" ")
        pos = end
    parts.append(line[pos:])
    return "".join(parts)


def _inline(line):
    snippets = []
    marker = "\x00"
    while marker in line:
        marker += "\x00"

    def protect(match):
        snippets.append(match[0])
        return f"{marker}{len(snippets)}{marker}"

    line = _INLINE_CODE.sub(protect, line)
    dangling = re.search(r"(?<![\\`])(`+)(?!`)", line)
    if dangling:
        if dangling.end() == len(line):
            line = line[: dangling.start()] + "\\`" * len(dangling[1])
        else:
            line += dangling[1]
    line = re.sub(r"(?<!\\)\$(?=\s*\d)", r"\$", line)
    line = _normalize_bold_boundaries(line)
    return re.sub(marker + r"(\d+)" + marker, lambda m: snippets[int(m[1]) - 1], line)


def table_cells(line):
    raw = line.strip().removeprefix("|")
    if raw.endswith("|") and not raw.endswith(r"\|"):
        raw = raw[:-1]
    code = iter(_INLINE_CODE.finditer(raw))
    span = next(code, None)
    start = 0
    parts = []
    for match in _TABLE_PIPE.finditer(raw):
        pipe = match.start(1)
        while span and span.end() <= pipe:
            span = next(code, None)
        if span and span.start() <= pipe:
            continue
        parts.append(raw[start:pipe])
        start = pipe + 1
    parts.append(raw[start:])
    return [cell.strip() for cell in parts]


def sanitize_for_feishu_card(text, *, allow_code_blocks=True):
    lines = unwrap_outer_markdown_fence(text).split("\n")
    output = []
    fence = ""
    index = 0
    while index < len(lines):
        line = lines[index]
        index += 1
        match = _FENCE.fullmatch(line)
        if fence:
            if (
                not match
                and not line.strip()
                and index < len(lines)
                and (_HEADING.fullmatch(lines[index]) or re.match(r"^[\u3400-\u9fff].*[。！？]$", lines[index]))
            ):
                if not any((end := _FENCE.fullmatch(rest)) and _closes_fence(end, fence) for rest in lines[index:]):
                    if allow_code_blocks:
                        output.append(fence)
                    fence = ""
                    output.append("")
                    continue
            if match and _closes_fence(match, fence):
                fence = ""
                if allow_code_blocks:
                    output.append(line)
            elif allow_code_blocks:
                output.append(line)
            else:
                code = line.expandtabs(4)
                content = code.lstrip()
                indent = "&#160;" * (len(code) - len(content)) if content else ""
                output.append(indent + escape_markdown_text(html.escape(content)))
        elif match:
            fence = match[1]
            if allow_code_blocks:
                output.append(line)
        elif (
            "|" in line
            and not _HEADING.fullmatch(line)
            and index < len(lines)
            and "|" in lines[index]
            and all(re.fullmatch(r":?-{3,}:?", cell) for cell in table_cells(lines[index]))
        ):
            header = table_cells(line)
            separator = table_cells(lines[index])
            index += 1
            rows = []
            framed = line.lstrip().startswith("|")
            while (
                index < len(lines)
                and "|" in lines[index]
                and not _FENCE.fullmatch(lines[index])
                and not _HEADING.fullmatch(lines[index])
                and (not framed or lines[index].lstrip().startswith("|"))
            ):
                rows.append(table_cells(lines[index]))
                index += 1
            table_rows = [header] + rows
            # Inline escaping can push a cell or row past the rendering limit.
            normalized_rows = [[_inline(cell).strip() for cell in row] for row in table_rows]
            if (
                len(header) > 3
                or len(rows) > 8
                or len(separator) != len(header)
                or any("|" in cell or re.search(r"<br\s*/?>", cell, re.I) for row in table_rows for cell in row)
                or any(
                    sum(map(len, row)) > 64 or len(row) != len(header) or any(len(cell) > 24 for cell in row)
                    for row in table_rows + normalized_rows
                )
            ):
                if not rows:
                    output.extend(_inline(re.sub(r"<br\s*/?>", " / ", f"- {cell}", flags=re.I)) for cell in header)
                for row in rows:
                    output.extend(
                        _inline(
                            re.sub(
                                r"<br\s*/?>",
                                " / ",
                                "- {}：{}".format(header[col] if col < len(header) else "补充", value),
                                flags=re.I,
                            )
                        )
                        for col, value in enumerate(row)
                        if value
                    )
                    output.append("")
            else:
                for row in [normalized_rows[0], separator] + normalized_rows[1:]:
                    output.append("| " + " | ".join(row) + " |")
        else:
            if _HR.fullmatch(line):
                if output and output[-1] != "" and (index == len(lines) or lines[index].strip()):
                    output.append("")
                continue
            heading = _HEADING.fullmatch(line)
            if heading:
                label = heading[2].strip()
                line = label if label.startswith("**") and label.endswith("**") else f"**{label}**"
            output.append(_inline(line))
    if fence and allow_code_blocks:
        output.append(fence)
    return "\n".join(output).rstrip()


def strip_markdown_for_plain_text(text):
    def prose(line):
        line = re.sub(r"(\*\*|__|~~)(.+?)\1", r"\2", line)
        line = re.sub(r"\[([^\]]+)\]\(([^)]+)\)", r"\1（\2）", line)
        return re.sub(r"\\(\$)", r"\1", line)

    result = []
    fence = ""
    for line in sanitize_for_feishu_card(text).split("\n"):
        marker = _FENCE.fullmatch(line)
        if marker and (not fence or _closes_fence(marker, fence)):
            fence = "" if fence else marker[1]
            continue
        if not fence:
            line = re.sub(r"^\s*#{1,6}\s+", "", line)
            marker_token = "\x00"
            while marker_token in line:
                marker_token += "\x00"
            snippets = []

            def save_code(item):
                snippets.append(item[2])
                return f"{marker_token}{len(snippets)}{marker_token}"

            line = prose(_INLINE_CODE.sub(save_code, line))
            if snippets:
                line = re.sub(
                    marker_token + r"([0-9]+)" + marker_token, lambda match: snippets[int(match[1]) - 1], line
                )
        result.append(line)
    return "\n".join(result)
