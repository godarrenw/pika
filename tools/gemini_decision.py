#!/usr/bin/env python3
"""Google gemini-decision-1 client with multimodal input and Magpie key lookup."""

from __future__ import annotations

import base64
from collections.abc import Callable, Mapping, Sequence
import http.client
import ipaddress
import json
import mimetypes
import os
from pathlib import Path
from typing import Any, Literal
import urllib.error
import urllib.parse
import urllib.request


GEMINI_DECISION_URL = "https://generativelanguage.googleapis.com/v1beta/decisions"
GEMINI_DECISION_MODEL = "gemini-decision-1"
DEFAULT_GOOGLE_PROXY = "http://127.0.0.1:6152"
DEFAULT_INLINE_MEDIA_MAX_BYTES = 20 * 1024 * 1024
SUPPORTED_MEDIA_TYPES = frozenset({"image", "audio", "video", "document"})
_DIRECT_PROXY_VALUES = frozenset({"none", "direct", "off", "0"})
_UNSET = object()

_EXT_MIME_MAP: dict[str, str] = {
    ".png": "image/png",
    ".jpg": "image/jpeg",
    ".jpeg": "image/jpeg",
    ".webp": "image/webp",
    ".gif": "image/gif",
    ".pdf": "application/pdf",
    ".mp3": "audio/mpeg",
    ".wav": "audio/wav",
    ".ogg": "audio/ogg",
    ".opus": "audio/opus",
    ".m4a": "audio/mp4",
    ".aac": "audio/aac",
    ".flac": "audio/flac",
    ".mp4": "video/mp4",
    ".mov": "video/quicktime",
    ".webm": "video/webm",
}


def build_triage_questions() -> dict[str, dict[str, Any]]:
    """Build the noul + choice question schema shared by gemini-decision-1 and Jev triage."""
    return {
        "needs_owner_action": {
            "type": "noul",
            "instructions": (
                "Does this message require follow-up action, an answer, or a decision from the owner? "
                "Reply false if it is casual chat, reaction, praise, joking/commentary, general venting/sharing "
                "(e.g. '大家以后都这么用吧', '想不明白', '一堆空壳', recounting a story or rhetorical question), "
                "addressed to another person, assigned to any bot/agent (e.g. @Pika, @bot), or simply "
                "fulfilling/delivering an item the owner previously requested (e.g. sending a requested API key, "
                "file, link, or confirmation) without asking a new question or needing a reply. "
                "Reply true only when someone is expecting the owner to reply, decide, or do something new."
            ),
        },
        "is_resolved_delivery": {
            "type": "noul",
            "instructions": (
                "Looking at recent_context and the current message, is the sender simply fulfilling/handing over "
                "something the owner previously requested (such as a key, link, file, or info) or making a "
                "closing/agreeing reaction that closes an already-discussed point without asking a new question or "
                "needing confirmation from the owner?"
            ),
        },
        "category": {
            "type": "choice",
            "instructions": "Classify this message for the owner's inbox triage using text and recent_context.",
            "criteria": {
                "actionable": (
                    "Directly addresses the owner (owner mention, DM asking them something, or clearly following up on "
                    "the owner's own message/project in recent_context) and expects them to reply, decide, or act"
                ),
                "maybe_relevant": (
                    "Group message with no @mention that asks a real unresolved question or raises a work issue "
                    "potentially needing the owner's input (not mere commentary, venting, or story-telling)"
                ),
                "resolved_delivery": (
                    "Fulfills an earlier request from the owner (e.g. sending a requested key, file, or confirmation) "
                    "or wraps up/agrees with an already-discussed plan with no new question or confirmation needed"
                ),
                "directed_to_other": (
                    "Clearly addressed to or replying to another person in the group "
                    "(e.g. @someone else) rather than the owner"
                ),
                "already_bot_task": "Directed at any bot or AI agent (e.g. @Pika, @bot, @agent) without asking the owner to act",
                "casual_ack": (
                    "Casual ack, praise, laughter, joking commentary, banter, general group remarks/sharing/venting, "
                    "or narrating an anecdote/rhetorical remark with no real request for action"
                ),
            },
        },
    }


def decision_backend() -> Literal["auto", "gemini", "jev"]:
    """Return the configured triage decision backend mode."""
    raw = os.environ.get("PIKA_DECISION_BACKEND", "auto").strip().lower()
    if raw in ("auto", "gemini", "jev"):
        return raw  # type: ignore[return-value]
    return "auto"


def resolve_google_proxy() -> str | None:
    """Resolve the HTTP proxy for Google API requests (Surge default, empty/off means direct)."""
    if "PIKA_GOOGLE_PROXY" not in os.environ:
        return DEFAULT_GOOGLE_PROXY
    raw = os.environ.get("PIKA_GOOGLE_PROXY", "").strip()
    if not raw or raw.lower() in _DIRECT_PROXY_VALUES:
        return None
    return raw


def magpie_providers_path() -> Path:
    """Return the Magpie providers configuration path."""
    override = os.environ.get("PIKA_MAGPIE_PROVIDERS_FILE", "").strip()
    if override:
        return Path(override).expanduser()
    return Path.home() / ".config/magpie/providers.json"


def _provider_is_disabled(provider: Mapping[str, Any]) -> bool:
    return bool(provider.get("off") or provider.get("disabled"))


def _first_provider_key(provider: Mapping[str, Any]) -> str | None:
    primary = provider.get("key")
    if isinstance(primary, str) and primary.strip():
        return primary.strip()
    extra = provider.get("keys")
    if isinstance(extra, list):
        for item in extra:
            if isinstance(item, Mapping):
                if _provider_is_disabled(item):
                    continue
                val = item.get("key")
                if isinstance(val, str) and val.strip():
                    return val.strip()
            elif isinstance(item, str) and item.strip():
                return item.strip()
    return None


def resolve_google_api_key(*, providers_path: Path | None = None) -> str | None:
    """Resolve a Google API key from GEMINI_API_KEY or Magpie's providers.json."""
    env_key = os.environ.get("GEMINI_API_KEY", "").strip()
    if env_key:
        return env_key

    path = providers_path or magpie_providers_path()
    try:
        raw = path.read_text(encoding="utf-8")
        data = json.loads(raw)
    except (OSError, UnicodeError, ValueError):
        return None
    if not isinstance(data, Mapping):
        return None
    providers = data.get("providers")
    if not isinstance(providers, list):
        return None

    primary_matches: list[Mapping[str, Any]] = []
    endpoint_matches: list[Mapping[str, Any]] = []
    for entry in providers:
        if not isinstance(entry, Mapping) or _provider_is_disabled(entry):
            continue
        ident = str(entry.get("id") or "").strip().lower()
        preset = str(entry.get("preset") or "").strip().lower()
        if ident == "google" or preset == "google":
            primary_matches.append(entry)
            continue
        endpoints = " ".join(str(entry.get(field) or "") for field in ("decide", "gemini"))
        if "generativelanguage.googleapis.com" in endpoints.lower():
            endpoint_matches.append(entry)

    for entry in (*primary_matches, *endpoint_matches):
        key = _first_provider_key(entry)
        if key:
            return key
    return None


def sanitize_questions_for_gemini(questions: Mapping[str, Any]) -> dict[str, dict[str, Any]]:
    """Keep only gemini-decision-1 compatible noul/choice questions and strip unsupported fields."""
    sanitized: dict[str, dict[str, Any]] = {}
    for qid, spec in questions.items():
        if not isinstance(qid, str) or not qid or not isinstance(spec, Mapping):
            continue
        qtype = spec.get("type")
        instructions = str(spec.get("instructions") or "")
        if qtype == "noul":
            sanitized[qid] = {"type": "noul", "instructions": instructions}
        elif qtype == "choice":
            criteria = spec.get("criteria")
            if not isinstance(criteria, Mapping) or not criteria:
                continue
            sanitized[qid] = {
                "type": "choice",
                "instructions": instructions,
                "criteria": {str(k): str(v) for k, v in criteria.items()},
            }
    return sanitized


def media_type_for_mime(mime_type: str) -> str | None:
    """Map a MIME type onto a gemini-decision-1 input part type."""
    normalized = mime_type.split(";", 1)[0].strip().lower()
    if normalized.startswith("image/"):
        return "image"
    if normalized.startswith("audio/"):
        return "audio"
    if normalized.startswith("video/"):
        return "video"
    if normalized == "application/pdf":
        return "document"
    return None


def _normalize_mime(mime_type: Any, path: Path | None = None) -> str | None:
    if isinstance(mime_type, str) and mime_type.strip():
        return mime_type.split(";", 1)[0].strip().lower()
    if path is not None:
        ext = path.suffix.lower()
        if ext in _EXT_MIME_MAP:
            return _EXT_MIME_MAP[ext]
        guessed, _ = mimetypes.guess_type(path.name)
        if guessed:
            return guessed.lower()
    return None


def _emit_diag(diagnostic_fn: Callable[..., Any] | None, event: str, **fields: Any) -> None:
    if diagnostic_fn is not None:
        diagnostic_fn(event, **fields)


def _encode_inline_bytes(
    raw: bytes,
    *,
    mime_type: str | None,
    media_type: Any,
    max_bytes: int,
    diagnostic_fn: Callable[..., Any] | None,
) -> dict[str, str] | None:
    if not raw:
        _emit_diag(diagnostic_fn, "gemini.media_skipped", error_type="empty_media")
        return None
    if len(raw) > max_bytes:
        _emit_diag(diagnostic_fn, "gemini.media_skipped", error_type="media_too_large")
        return None
    if not mime_type:
        _emit_diag(diagnostic_fn, "gemini.media_skipped", error_type="missing_mime")
        return None
    kind = media_type if media_type in SUPPORTED_MEDIA_TYPES else media_type_for_mime(mime_type)
    if kind is None:
        _emit_diag(diagnostic_fn, "gemini.media_skipped", error_type="unsupported_mime")
        return None
    return {
        "type": kind,
        "data": base64.b64encode(raw).decode("ascii"),
        "mime_type": mime_type,
    }


def _read_media_file(
    raw_path: str | Path,
    *,
    explicit_mime: Any,
    media_type: Any,
    max_bytes: int,
    diagnostic_fn: Callable[..., Any] | None,
) -> dict[str, str] | None:
    path = Path(raw_path).expanduser()
    try:
        stat = path.stat()
    except OSError:
        _emit_diag(diagnostic_fn, "gemini.media_skipped", error_type="missing_file")
        return None
    if not path.is_file():
        _emit_diag(diagnostic_fn, "gemini.media_skipped", error_type="not_a_file")
        return None
    if stat.st_size <= 0:
        _emit_diag(diagnostic_fn, "gemini.media_skipped", error_type="empty_media")
        return None
    if stat.st_size > max_bytes:
        _emit_diag(diagnostic_fn, "gemini.media_skipped", error_type="media_too_large")
        return None
    mime_type = _normalize_mime(explicit_mime, path)
    if not mime_type:
        _emit_diag(diagnostic_fn, "gemini.media_skipped", error_type="unsupported_mime")
        return None
    kind = media_type if media_type in SUPPORTED_MEDIA_TYPES else media_type_for_mime(mime_type)
    if kind is None:
        _emit_diag(diagnostic_fn, "gemini.media_skipped", error_type="unsupported_mime")
        return None
    try:
        raw = path.read_bytes()
    except OSError:
        _emit_diag(diagnostic_fn, "gemini.media_skipped", error_type="read_error")
        return None
    return _encode_inline_bytes(
        raw, mime_type=mime_type, media_type=kind, max_bytes=max_bytes, diagnostic_fn=diagnostic_fn
    )


def normalize_media_part(
    part: Any,
    *,
    max_bytes: int = DEFAULT_INLINE_MEDIA_MAX_BYTES,
    diagnostic_fn: Callable[..., Any] | None = None,
) -> dict[str, str] | None:
    """Normalize a local path, inline_data/file_data, or typed media dict to Decisions API format."""
    if isinstance(part, Path) or (isinstance(part, str) and part.strip()):
        return _read_media_file(
            part, explicit_mime=None, media_type=None, max_bytes=max_bytes, diagnostic_fn=diagnostic_fn
        )
    if not isinstance(part, Mapping):
        if part is not None:
            _emit_diag(diagnostic_fn, "gemini.media_skipped", error_type="invalid_media_part")
        return None

    inline = part.get("inline_data") or part.get("inlineData")
    if isinstance(inline, Mapping):
        part = {
            "type": part.get("type"),
            "mime_type": inline.get("mime_type") or inline.get("mimeType"),
            "data": inline.get("data"),
        }
    else:
        file_data = part.get("file_data") or part.get("fileData")
        if isinstance(file_data, Mapping):
            part = {
                "type": part.get("type"),
                "mime_type": file_data.get("mime_type") or file_data.get("mimeType"),
                "uri": file_data.get("file_uri") or file_data.get("fileUri") or file_data.get("uri"),
            }

    explicit_type = part.get("type")
    raw_path = part.get("path") or part.get("file_path")
    if isinstance(raw_path, (str, Path)) and str(raw_path).strip():
        return _read_media_file(
            raw_path,
            explicit_mime=part.get("mime_type") or part.get("mimeType"),
            media_type=explicit_type,
            max_bytes=max_bytes,
            diagnostic_fn=diagnostic_fn,
        )

    mime_type = _normalize_mime(part.get("mime_type") or part.get("mimeType"))
    uri = part.get("uri") or part.get("file_uri") or part.get("fileUri")
    if isinstance(uri, str) and uri.strip():
        if not mime_type:
            mime_type = _normalize_mime(None, Path(uri.split("?", 1)[0]))
        kind = (
            explicit_type
            if explicit_type in SUPPORTED_MEDIA_TYPES
            else (media_type_for_mime(mime_type) if mime_type else None)
        )
        if not mime_type or not isinstance(kind, str):
            _emit_diag(diagnostic_fn, "gemini.media_skipped", error_type="unsupported_mime")
            return None
        return {"type": kind, "uri": uri.strip(), "mime_type": mime_type}

    data = part.get("data")
    if isinstance(data, (bytes, bytearray)):
        return _encode_inline_bytes(
            bytes(data), mime_type=mime_type, media_type=explicit_type, max_bytes=max_bytes, diagnostic_fn=diagnostic_fn
        )
    if isinstance(data, str) and data.strip():
        cleaned = data.strip()
        if (len(cleaned) * 3) // 4 > max_bytes:
            _emit_diag(diagnostic_fn, "gemini.media_skipped", error_type="media_too_large")
            return None
        if not mime_type:
            _emit_diag(diagnostic_fn, "gemini.media_skipped", error_type="missing_mime")
            return None
        kind = explicit_type if explicit_type in SUPPORTED_MEDIA_TYPES else media_type_for_mime(mime_type)
        if not isinstance(kind, str):
            _emit_diag(diagnostic_fn, "gemini.media_skipped", error_type="unsupported_mime")
            return None
        return {"type": kind, "data": cleaned, "mime_type": mime_type}

    _emit_diag(diagnostic_fn, "gemini.media_skipped", error_type="invalid_media_part")
    return None


def build_decision_input(
    state: Any,
    media_parts: Sequence[Any] | None = None,
    *,
    max_bytes: int = DEFAULT_INLINE_MEDIA_MAX_BYTES,
    diagnostic_fn: Callable[..., Any] | None = None,
) -> str | list[dict[str, str]]:
    """Build lightweight text input, or multimodal parts list when valid attachments are present."""
    text_input = state if isinstance(state, str) else json.dumps(state, ensure_ascii=False)
    if not media_parts:
        return text_input
    normalized = [
        part
        for item in media_parts
        if item is not None
        and (part := normalize_media_part(item, max_bytes=max_bytes, diagnostic_fn=diagnostic_fn)) is not None
    ]
    if not normalized:
        return text_input
    return [{"type": "text", "text": text_input}, *normalized]


def _is_safe_decision_url(url: str) -> bool:
    try:
        parsed = urllib.parse.urlsplit(url)
    except ValueError:
        return False
    scheme, host = parsed.scheme.lower(), (parsed.hostname or "").rstrip(".").lower()
    if not host:
        return False
    if scheme == "https":
        return True
    if scheme != "http":
        return False
    if host == "localhost" or host.endswith(".localhost"):
        return True
    try:
        return ipaddress.ip_address(host.split("%", 1)[0]).is_loopback
    except ValueError:
        return False


class _SafeRedirectHandler(urllib.request.HTTPRedirectHandler):
    """Block redirects to non-HTTPS targets or plaintext HTTP downgrades."""

    def redirect_request(self, req, fp, code, msg, headers, newurl):
        resolved = urllib.parse.urljoin(req.full_url, newurl)
        if not _is_safe_decision_url(resolved) or (
            req.type == "https" and urllib.parse.urlsplit(resolved).scheme.lower() != "https"
        ):
            fp.close()
            raise urllib.error.URLError("Unsafe redirect target blocked")
        return super().redirect_request(req, fp, code, msg, headers, newurl)


def decide_gemini(
    state: Any,
    questions: Mapping[str, Any],
    *,
    media_parts: Sequence[Any] | None = None,
    model: str | None = None,
    url: str | None = None,
    timeout: float = 2.0,
    api_key: str | None = None,
    proxy: Any = _UNSET,
    diagnostic_fn: Callable[..., Any] | None = None,
) -> dict[str, Any] | None:
    """Call Google v1beta/decisions with gemini-decision-1; return None on missing key or error."""
    key = api_key.strip() if isinstance(api_key, str) else resolve_google_api_key()
    if not key:
        return None
    clean_questions = sanitize_questions_for_gemini(questions)
    if not clean_questions:
        return None
    decision_input = build_decision_input(state, media_parts, diagnostic_fn=diagnostic_fn)
    target_url = url or os.environ.get("PIKA_GEMINI_DECISION_URL") or GEMINI_DECISION_URL
    if not _is_safe_decision_url(target_url):
        _emit_diag(diagnostic_fn, "gemini.error", error_type="InvalidURL")
        return None
    target_model = model or os.environ.get("PIKA_GEMINI_DECISION_MODEL") or GEMINI_DECISION_MODEL
    effective_proxy = (
        resolve_google_proxy() if proxy is _UNSET else (proxy.strip() or None if isinstance(proxy, str) else None)
    )
    payload = json.dumps(
        {"model": target_model, "input": decision_input, "questions": clean_questions},
        ensure_ascii=False,
    ).encode("utf-8")
    req = urllib.request.Request(
        target_url,
        data=payload,
        headers={"Content-Type": "application/json", "x-goog-api-key": key},
        method="POST",
    )
    proxy_map = {"http": effective_proxy, "https": effective_proxy} if effective_proxy else {}
    opener = urllib.request.build_opener(urllib.request.ProxyHandler(proxy_map), _SafeRedirectHandler())
    try:
        with opener.open(req, timeout=max(0.1, float(timeout))) as resp:
            parsed = json.loads(resp.read().decode("utf-8", errors="replace"))
        if isinstance(parsed, dict) and isinstance(parsed.get("answers"), dict):
            return {**parsed, "backend": "gemini"}
        return None
    except urllib.error.HTTPError as exc:
        exc.close()
        _emit_diag(diagnostic_fn, "gemini.http", http_status=exc.code)
        return None
    except (OSError, ValueError, TypeError, urllib.error.URLError, http.client.HTTPException) as exc:
        _emit_diag(diagnostic_fn, "gemini.error", error_type=type(exc).__name__)
        return None
