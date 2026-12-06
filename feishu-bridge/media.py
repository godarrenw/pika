"""Extract text and private local attachments from Feishu message events."""

from datetime import datetime, timezone
import errno
import hashlib
import importlib.util
import json
import math
import os
from pathlib import Path
import posixpath
import re
import shutil
import stat
import subprocess
import sys
import tempfile
import time
from typing import TypedDict
import xml.etree.ElementTree as ET
import zipfile
import zlib

from delivery import CONFIG_DIR, LarkError, MAX_FILE_BYTES, MESSAGE_ID, _bounded_argv, _call_lark, _command


SUPPORTED_TYPES = frozenset({"text", "post", "image", "file", "audio", "merge_forward"})
DEFAULT_MEDIA_DIR = Path(CONFIG_DIR) / "media"
PREVIEW_CHARS = 4000
MAX_XML_BYTES = 2 * 1024 * 1024
AUDIO_ENGINE_TIMEOUT = 35
AUDIO_TOTAL_BUDGET = 60
MERGE_FORWARD_MAX_CHILDREN = 30
MERGE_FORWARD_TIME_BUDGET = 45.0
PLAIN_EXTENSIONS = {".txt", ".md", ".json", ".csv"}
CONTROL_CHARS = re.compile(r"[\x00-\x08\x0b\x0c\x0e-\x1f\x7f-\x9f]")
POST_IMAGE_KEY = re.compile(r"(?<![A-Za-z0-9_-])img_v[23]_[A-Za-z0-9_-]{1,197}(?![A-Za-z0-9_-])")


class Attachment(TypedDict):
    kind: str
    path: str
    name: str
    preview: str
    key: str


class ExtractedMessage(TypedDict):
    message_type: str
    text: str
    attachments: list[Attachment]
    summary: str
    warnings: list[str]


def _message(event):
    if not isinstance(event, dict):
        return {}
    payload = event.get("event", event)
    if not isinstance(payload, dict):
        return {}
    message = payload.get("message", payload)
    return message if isinstance(message, dict) else {}


def _message_type(message):
    value = message.get("message_type", message.get("msg_type"))
    return value if isinstance(value, str) else ""


def is_supported_message(event):
    return _message_type(_message(event)) in SUPPORTED_TYPES


def _content(message):
    body = message.get("body")
    value = message.get("content", body.get("content") if isinstance(body, dict) else None)
    if message.get("type") == "im.message.receive_v1" and _message_type(message) == "text":
        return value
    if isinstance(value, str):
        try:
            decoded = json.loads(value)
        except ValueError:
            return value
        if isinstance(decoded, (dict, list)):
            return decoded
    return value


def _identifier(value):
    if isinstance(value, dict):
        return value.get("open_id") or value.get("user_id") or value.get("union_id")
    return value


def _mentions(message):
    values = message.get("mentions")
    if not isinstance(values, list):
        return {}
    names = {}
    for item in values:
        if not isinstance(item, dict):
            continue
        name = item.get("name") or _identifier(item.get("id"))
        if not isinstance(name, str) or not name:
            continue
        for key in (item.get("key"), _identifier(item.get("id"))):
            if isinstance(key, str) and key:
                names[key] = name
    return names


def _text(content, mentions):
    text = content.get("text", "") if isinstance(content, dict) else content
    if not isinstance(text, str):
        return ""
    return re.sub(r"@_user_\d+\b", lambda m: _at(mentions[m[0]]) if m[0] in mentions else m[0], text)


def _at(name):
    return "@" + str(name).lstrip("@")


def _post(content, mentions, image_keys=None):
    if isinstance(content, list):
        parts = [_post(element, mentions, image_keys) for element in content]
        separator = "\n" if any(isinstance(element, list) for element in content) else ""
        return separator.join(part for part in parts if part)
    if isinstance(content, str):
        return content
    if not isinstance(content, dict):
        return ""
    key = content.get("image_key")
    if image_keys is not None and isinstance(key, str) and key:
        image_keys.append(key)
    if content.get("tag") == "at":
        identifier = _identifier(content.get("user_id") or content.get("id"))
        name = content.get("user_name") or content.get("name") or mentions.get(str(identifier))
        return _at(name or identifier or "未知用户")
    if content.get("tag") == "br":
        return "\n"
    if content.get("tag") == "a":
        anchor_text = _text(content, mentions).strip()
        href = content.get("href", "")
        href = href.strip() if isinstance(href, str) else ""
        if anchor_text and href:
            text = anchor_text if anchor_text == href else f"[{anchor_text}]({href})"
        else:
            text = anchor_text or href
    else:
        text = _text(content, mentions)
    if image_keys is not None and content.get("tag") == "md":
        image_keys.extend(POST_IMAGE_KEY.findall(text))
    parts = [str(text)] if text else []
    if isinstance(content.get("title"), str):
        parts.append(content["title"])
    for field, value in content.items():
        if field not in {"text", "title", "href", "image_key", "style", "tag"} and isinstance(value, (dict, list)):
            parts.append(_post(value, mentions, image_keys))
    return "\n".join(part for part in parts if part)


def extract_post_text(event):
    """Return the post text available in the event, without network or file access."""
    message = _message(event)
    if _message_type(message) != "post":
        return ""
    try:
        return _post(_content(message), _mentions(message))
    except RecursionError:
        return ""


def _safe_name(value, fallback):
    name = value.replace("\\", "/").rsplit("/", 1)[-1] if isinstance(value, str) else ""
    name = "".join(ch if ch.isprintable() and ch not in ':*?"<>|' else "_" for ch in name)
    name = name.strip(". ")
    if not name:
        return fallback
    stem, suffix = os.path.splitext(name)
    suffix = suffix.encode("utf-8")[:32].decode("utf-8", "ignore")
    return stem.encode("utf-8")[:140].decode("utf-8", "ignore") + suffix


def _preview_text(text):
    return CONTROL_CHARS.sub("", text).strip()[:PREVIEW_CHARS]


def _preview_lines(lines):
    parts = []
    remaining = PREVIEW_CHARS
    for line in lines:
        line = _preview_text(line)
        if line:
            parts.append(line[:remaining])
            remaining -= len(parts[-1]) + 1
            if remaining <= 0:
                break
    return "\n".join(parts)


def _xml(archive, name):
    with archive.open(name) as entry:
        data = entry.read(MAX_XML_BYTES + 1)
    if len(data) > MAX_XML_BYTES:
        raise ValueError("Office XML 内容超过预览上限")
    if re.search(rb"<!\s*(?:DOCTYPE|ENTITY)\b", data.replace(b"\x00", b""), re.IGNORECASE):
        raise ValueError("Office XML 包含不支持的声明")
    return ET.fromstring(data)


def _xlsx_sheets(archive):
    files = set(archive.namelist())
    if {"xl/workbook.xml", "xl/_rels/workbook.xml.rels"} <= files:
        relations = {
            node.get("Id"): node.get("Target", "")
            for node in _xml(archive, "xl/_rels/workbook.xml.rels").iterfind("{*}Relationship")
            if node.get("Type", "").endswith("/worksheet") and node.get("TargetMode") != "External"
        }
        workbook = _xml(archive, "xl/workbook.xml")
        for sheet in workbook.iterfind(".//{*}sheet"):
            relation_id = next((value for key, value in sheet.attrib.items() if key.endswith("}id")), None)
            target = relations.get(relation_id, "")
            name = posixpath.normpath(target.lstrip("/") if target.startswith("/") else "xl/" + target)
            if name.startswith("xl/worksheets/") and name in files:
                yield sheet.get("name"), name
        return
    worksheets = sorted(
        (name for name in files if re.fullmatch(r"xl/worksheets/sheet\d+\.xml", name)),
        key=lambda name: int(re.search(r"(\d+)\.xml$", name)[1]),
    )
    yield from ((None, name) for name in worksheets)


def _office_lines(path):
    with zipfile.ZipFile(path) as archive:
        if path.suffix.lower() == ".docx":
            doc = _xml(archive, "word/document.xml")
            for paragraph in doc.iterfind(".//{*}p"):
                yield "".join(node.text or "" for node in paragraph.iterfind(".//{*}t"))
            return

        shared_strings = []
        if "xl/sharedStrings.xml" in archive.namelist():
            shared_strings = [
                "".join(node.text or "" for node in item.iterfind(".//{*}t"))
                for item in _xml(archive, "xl/sharedStrings.xml").iterfind("{*}si")
            ]
        for label, name in _xlsx_sheets(archive):
            rows = _xml(archive, name).iterfind(".//{*}row")
            if label:
                yield f"[{label}]"
            for row in rows:
                cells = []
                for cell in row.iterfind("{*}c"):
                    value = cell.findtext("{*}v", "")
                    if cell.get("t") == "s" and value.isdecimal():
                        string_index = int(value)
                        value = shared_strings[string_index] if string_index < len(shared_strings) else ""
                    elif cell.get("t") == "inlineStr":
                        value = "".join(node.text or "" for node in cell.iterfind(".//{*}t"))
                    cells.append(value)
                yield "\t".join(cells)


def _local_tool(name):
    return shutil.which(name, path="/opt/homebrew/bin:" + os.environ.get("PATH", os.defpath))


def _pdf_preview(path):
    if executable := _local_tool("pdftotext"):
        with tempfile.TemporaryDirectory(prefix="pika-pdf-") as folder:
            output = Path(folder) / "preview.txt"
            try:
                argv = [executable, "-f", "1", "-l", "8", "-enc", "UTF-8", str(path), str(output)]
                subprocess.run(_bounded_argv(argv, 2 * 1024 * 1024), capture_output=True, check=True, timeout=15)
                with output.open(encoding="utf-8", errors="replace") as preview:
                    text = _preview_text(preview.read(PREVIEW_CHARS * 2))
                if text:
                    return text
            except (OSError, subprocess.SubprocessError):
                pass
    if importlib.util.find_spec("pypdf") is not None:
        script = (
            "import sys; from itertools import islice; from pypdf import PdfReader; "
            "print('\\n'.join((page.extract_text() or '')[:4000] "
            "for page in islice(PdfReader(sys.argv[1]).pages, 8))[:8000])"
        )
        extracted = subprocess.run(
            [sys.executable, "-c", script, str(path)], check=True, capture_output=True, text=True, timeout=15
        )
        return _preview_text(extracted.stdout)
    return ""


def _file_preview(path):
    extension = path.suffix.lower()
    if extension in PLAIN_EXTENSIONS:
        with path.open("rb") as source:
            head = source.read(PREVIEW_CHARS * 8)
        encoding = "utf-16" if head.startswith((b"\xff\xfe", b"\xfe\xff")) else "utf-8-sig"
        return _preview_text(head.decode(encoding, errors="replace"))
    if extension in {".docx", ".xlsx"}:
        return _preview_lines(_office_lines(path))
    if extension == ".pdf":
        return _pdf_preview(path)
    return ""


def _audio_duration(content, path):
    for key in ("duration", "duration_ms"):
        try:
            milliseconds = float(content.get(key))
        except (TypeError, ValueError, OverflowError):
            continue
        if math.isfinite(milliseconds) and milliseconds >= 0:
            return f"时长 {milliseconds / 1000:g} 秒"

    if probe := _local_tool("ffprobe"):
        try:
            result = subprocess.run(
                [
                    probe,
                    "-v",
                    "error",
                    "-show_entries",
                    "format=duration",
                    "-of",
                    "default=noprint_wrappers=1:nokey=1",
                    str(path),
                ],
                capture_output=True,
                check=True,
                text=True,
                timeout=10,
            )
            duration = float(result.stdout.strip())
            if math.isfinite(duration) and duration >= 0:
                return f"时长 {duration:.1f} 秒"
        except (OSError, ValueError, subprocess.SubprocessError):
            pass
    return "时长未知"


def _transcribe_local(path, *, engine_timeout=AUDIO_ENGINE_TIMEOUT, total_budget=AUDIO_TOTAL_BUDGET):
    model = os.environ.get("PIKA_WHISPER_MODEL")
    engine_cap = min(float(engine_timeout), float(AUDIO_ENGINE_TIMEOUT))
    deadline = time.monotonic() + min(float(total_budget), float(AUDIO_TOTAL_BUDGET))

    if importlib.util.find_spec("faster_whisper") is not None:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            raise TimeoutError("音频转写总预算已耗尽")
        script = (
            "import sys; from faster_whisper import WhisperModel; "
            "model = WhisperModel(sys.argv[2], device='cpu', compute_type='int8', local_files_only=True); "
            "segments, _ = model.transcribe(sys.argv[1]); "
            "print(' '.join(segment.text for segment in segments))"
        )
        try:
            result = subprocess.run(
                [sys.executable, "-c", script, str(path), model or "tiny"],
                capture_output=True,
                check=True,
                timeout=min(engine_cap, remaining),
                text=True,
            )
            if result.stdout.strip():
                return result.stdout.strip()
        except subprocess.TimeoutExpired:
            if time.monotonic() >= deadline:
                raise TimeoutError("音频转写超时") from None
        except (OSError, subprocess.SubprocessError):
            pass

    timed_out = False
    with tempfile.TemporaryDirectory(prefix="pika-transcribe-") as folder:
        for name in ("whisper", "mlx_whisper"):
            remaining = deadline - time.monotonic()
            if remaining <= 0:
                timed_out = True
                break
            executable = _local_tool(name)
            if not executable:
                continue
            argv = [executable, str(path), "--output-format", "txt", "--output-dir", folder]
            if name == "whisper":
                argv = [
                    executable,
                    str(path),
                    "--output_format",
                    "txt",
                    "--output_dir",
                    folder,
                    "--model",
                    model or "tiny",
                    "--fp16",
                    "False",
                ]
            elif model:
                argv.extend(["--model", model])
            output = Path(folder) / (path.stem + ".txt")
            output.unlink(missing_ok=True)
            try:
                subprocess.run(argv, capture_output=True, check=True, timeout=min(engine_cap, remaining))
                with output.open(encoding="utf-8") as transcript:
                    text = transcript.read(100_000).strip()
                if text:
                    return text
            except subprocess.TimeoutExpired:
                timed_out = True
                continue
            except (OSError, UnicodeError, subprocess.SubprocessError):
                continue
    if timed_out:
        raise TimeoutError("音频转写超时")
    return ""


def _download(message_id, key, kind, filename, root, runner):
    if not isinstance(message_id, str) or not MESSAGE_ID.fullmatch(message_id) or len(message_id) > 128:
        raise ValueError("资源消息 ID 无效")
    prefix = "img_" if kind == "image" else "file_"
    if not isinstance(key, str) or not re.fullmatch(prefix + r"[A-Za-z0-9_-]{1,200}", key):
        raise ValueError(f"消息缺少有效的 {kind} 资源 key")

    root = Path(root).expanduser()
    root.mkdir(mode=0o700, parents=True, exist_ok=True)
    root = root.resolve()
    message_dir = root / message_id
    message_dir.mkdir(mode=0o700, exist_ok=True)
    if message_dir.is_symlink() or message_dir.resolve().parent != root or not message_dir.is_dir():
        raise ValueError("资源目录超出指定存储目录")

    safe_name = _safe_name(filename, "")
    suffix = Path(safe_name).suffix
    staging = tempfile.mkdtemp(prefix="pika-media-")
    try:
        staged = Path(staging).resolve()
        config = Path(CONFIG_DIR).resolve()
        if staged == config or config in staged.parents:
            raise ValueError("资源暂存目录位于飞书配置目录内")
        output = "resource" + suffix
        data = _call_lark(
            _command(
                "im",
                "+messages-resources-download",
                "--message-id",
                message_id,
                "--file-key",
                key,
                "--type",
                "image" if kind == "image" else "file",
                "--output",
                "./" + output,
            ),
            runner,
            cwd=staged,
            file_limit=MAX_FILE_BYTES,
        )
        reported = data.get("saved_path") or output
        if not isinstance(reported, str):
            raise ValueError("下载回执缺少有效路径")
        source = staged / reported
        if source.parent != staged:
            raise ValueError("下载回执路径超出资源目录")
        downloaded = source.lstat()
        if not stat.S_ISREG(downloaded.st_mode) or not downloaded.st_size:
            raise ValueError("下载未生成有效的本地文件")
        reported_size = data.get("size_bytes")
        if downloaded.st_size > MAX_FILE_BYTES or (isinstance(reported_size, int) and reported_size > MAX_FILE_BYTES):
            raise ValueError("资源超过 30 MB 下载上限")
        if isinstance(reported_size, int) and reported_size != downloaded.st_size:
            raise ValueError("资源大小与飞书下载回执不一致")
        if not safe_name:
            safe_name = _safe_name(data.get("file_name"), key + source.suffix)
        if kind == "audio" and not Path(safe_name).suffix:
            safe_name += ".opus"
        if not Path(safe_name).suffix and source.suffix:
            safe_name += source.suffix
        resource_id = hashlib.sha256(key.encode()).hexdigest()[:16]
        path = message_dir / f"{resource_id}-{safe_name}"
        os.chmod(source, 0o600)
        try:
            os.replace(source, path)
        except OSError as exc:
            if exc.errno != errno.EXDEV:
                raise
            # Keep the destination private and publish it atomically across volumes.
            with tempfile.TemporaryDirectory(dir=message_dir, prefix=".download-") as destination:
                incoming = Path(destination) / "resource"
                shutil.move(source, incoming)
                os.replace(incoming, path)
    finally:
        shutil.rmtree(staging, ignore_errors=True)
    return path, safe_name


def _timeline_time(message):
    try:
        timestamp = int(message.get("create_time"))
        if timestamp < 0:
            return None, "时间未知"
        return timestamp, datetime.fromtimestamp(timestamp / 1000, timezone.utc).isoformat(timespec="seconds")
    except (TypeError, ValueError, OverflowError, OSError):
        return None, "时间未知"


def _sender(message):
    sender = message.get("sender")
    if isinstance(sender, dict):
        return sender.get("name") or sender.get("sender_name") or _identifier(sender.get("id")) or "未知发送者"
    return message.get("sender_name") or message.get("sender_id") or "未知发送者"


def _message_items(message_id, runner):
    if not isinstance(message_id, str) or not MESSAGE_ID.fullmatch(message_id) or len(message_id) > 128:
        raise ValueError("消息 ID 无效")
    response = _call_lark(
        _command("api", "GET", "/open-apis/im/v1/messages/" + message_id, "--params", '{"user_id_type":"open_id"}'),
        runner,
    )
    items = response.get("items")
    if not isinstance(items, list):
        raise LarkError("原始消息回执缺少 items")
    return [item for item in items if isinstance(item, dict)]


def _raw_message(message, items):
    for item in items:
        if item.get("message_id") != message.get("message_id"):
            continue
        if item.get("deleted"):
            raise LarkError("原消息已撤回")
        chat_id = message.get("chat_id")
        if chat_id and item.get("chat_id") != chat_id:
            raise LarkError("原消息与事件会话不匹配")
        if _message_type(item) != _message_type(message):
            raise LarkError("原消息与事件类型不匹配")
        return item
    raise LarkError("原始消息回执中找不到目标消息")


def extract_media_event(
    event,
    *,
    lark_runner=None,
    media_dir=None,
    transcribe_fn=None,
    max_merge_children=MERGE_FORWARD_MAX_CHILDREN,
    merge_forward_budget=MERGE_FORWARD_TIME_BUDGET,
):
    """Extract one flat CLI event or native event envelope.

    transcribe_fn, if supplied, receives the downloaded audio Path and returns text.
    """
    message = _message(event)
    kind = _message_type(message)
    result: ExtractedMessage = {"message_type": kind, "text": "", "attachments": [], "summary": "", "warnings": []}
    warnings = result["warnings"]
    if kind not in SUPPORTED_TYPES:
        warnings.append(f"不支持的消息类型：{kind or '未知'}")
        result["summary"] = warnings[0]
        return result

    mid = message.get("message_id")
    root = DEFAULT_MEDIA_DIR if media_dir is None else media_dir
    downloaded = {}

    def attach(media_kind, key, content):
        identity = (media_kind, key)
        if isinstance(key, str) and identity in downloaded:
            return downloaded[identity]
        try:
            declared_size = content.get("file_size", content.get("size"))
            if str(declared_size).isdigit() and int(declared_size) > MAX_FILE_BYTES:
                raise ValueError("资源超过 30 MB 下载上限")
            path, name = _download(mid, key, media_kind, content.get("file_name"), root, lark_runner)
        except (OSError, RuntimeError, TypeError, ValueError) as exc:
            if isinstance(exc, OSError) and exc.errno in (errno.ENOSPC, errno.EDQUOT):
                raise
            warnings.append(f"{media_kind} 下载失败：{exc}")
            return ""
        preview = ""
        attachment = {"kind": media_kind, "path": str(path), "name": name, "preview": "", "key": key}
        result["attachments"].append(attachment)
        if media_kind == "image":
            attachment["preview"] = "图片，可直接读取本地路径"
        elif media_kind == "file":
            try:
                attachment["preview"] = _file_preview(path)
            except (
                OSError,
                RuntimeError,
                ValueError,
                KeyError,
                ET.ParseError,
                zipfile.BadZipFile,
                zlib.error,
                EOFError,
                subprocess.SubprocessError,
            ) as exc:
                warnings.append(f"{name} 的文本预览提取失败（{type(exc).__name__}）")
            else:
                if not attachment["preview"] and path.suffix.lower() in {".pdf", ".docx", ".xlsx"}:
                    warnings.append(f"{name} 无可用文本预览，请查看原文件")
        elif media_kind == "audio":
            duration = _audio_duration(content, path)
            try:
                transcription = (transcribe_fn or _transcribe_local)(path)
                if isinstance(transcription, str):
                    preview = transcription.strip()
            except (TimeoutError, subprocess.TimeoutExpired):
                warnings.append("音频转写超时，已保留本地音频文件")
            except Exception as exc:
                warnings.append(f"音频转写失败（{type(exc).__name__}），可读取本地音频")
            else:
                if not preview:
                    warnings.append("本机未生成音频转写，可读取本地音频")
            attachment["preview"] = duration + ("\n" + preview[:PREVIEW_CHARS] if preview else "")
        downloaded[identity] = preview
        return preview

    def render(item):
        content = _content(item)
        item_kind = _message_type(item)
        if item_kind == "text":
            return _text(content, _mentions(item))
        if item_kind == "post":
            image_keys = []
            text = _post(content, _mentions(item), image_keys)
            for key in dict.fromkeys(image_keys):
                attach("image", key, {})
            return text
        if item_kind in {"image", "file", "audio"}:
            fields = content if isinstance(content, dict) else {}
            key_name = "image_key" if item_kind == "image" else "file_key"
            return attach(item_kind, fields.get(key_name), fields)
        return ""

    if kind == "merge_forward":
        try:
            items = _message_items(mid, lark_runner)
            _raw_message(message, items)
            children_by_parent = {}
            for item in items:
                if isinstance(item.get("upper_message_id"), str):
                    children_by_parent.setdefault(item["upper_message_id"], []).append(item)
            containers = {mid}
            children = []
            pending = [mid]
            while pending:
                for child in children_by_parent.get(pending.pop(), ()):
                    child_id = child.get("message_id")
                    if isinstance(child_id, str) and child_id in containers:
                        continue
                    if isinstance(child_id, str):
                        containers.add(child_id)
                        if _message_type(child) == "merge_forward":
                            pending.append(child_id)
                    children.append(child)
            timeline = [(_timeline_time(child), child) for child in children]
            timeline.sort(key=lambda row: (row[0][0] is None, row[0][0] or 0))
            total_children = len(timeline)
            if max_merge_children and total_children > max_merge_children:
                timeline = timeline[:max_merge_children]
                warnings.append(f"合并转发消息过多（共 {total_children} 条），已截取前 {max_merge_children} 条")
            mf_deadline = time.monotonic() + float(merge_forward_budget) if merge_forward_budget else None
            lines = []
            for idx, ((_, label), child) in enumerate(timeline):
                if mf_deadline is not None and idx > 0 and time.monotonic() >= mf_deadline:
                    warnings.append(f"合并转发处理超时，已保留前 {idx} 条内容")
                    break
                child_kind = _message_type(child) or "未知类型"
                deleted = child.get("deleted")
                text = "已撤回" if deleted else render(child)
                if not text and not deleted:
                    content = _content(child)
                    text = content.get("file_name", "") if isinstance(content, dict) else ""
                lines.append(
                    f"- {label} · {_sender(child)} · [{child_kind}]"
                    + (f" {str(text).replace(chr(10), ' / ')[:800]}" if text else "")
                )
            result["text"] = "\n".join(lines)
            if not lines:
                warnings.append("合并转发中未找到可读取的子消息")
        except (OSError, RuntimeError, TypeError, ValueError) as exc:
            if isinstance(exc, OSError) and exc.errno in (errno.ENOSPC, errno.EDQUOT):
                raise
            warnings.append(f"合并转发读取失败：{exc}")
    else:
        content = _content(message)
        if kind != "text" and isinstance(content, str):
            try:
                message = _raw_message(message, _message_items(mid, lark_runner))
            except (OSError, RuntimeError, TypeError, ValueError) as exc:
                if isinstance(exc, OSError) and exc.errno in (errno.ENOSPC, errno.EDQUOT):
                    raise
                warnings.append(f"原始消息读取失败：{exc}")
                result["text"] = content
                result["summary"] = content or warnings[0]
                return result
        try:
            result["text"] = render(message)
        except RecursionError:
            warnings.append("富文本嵌套过深，无法完整解析")

    labels = {"image": "图片", "file": "文件", "audio": "音频"}
    summary = [result["text"]] if result["text"] else []
    for attachment in result["attachments"]:
        line = f"{labels[attachment['kind']]}：{attachment['name']} · {attachment['path']}"
        if attachment["preview"] and attachment["preview"] != result["text"]:
            line += "\n" + attachment["preview"]
        summary.append(line)
    result["summary"] = "\n\n".join(summary) or (warnings[0] if warnings else "")
    return result
