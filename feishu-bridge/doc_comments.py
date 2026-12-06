"""Feishu Drive comment intake and delivery. All inputs must come from authenticated Drive APIs."""

import hashlib
import html
import json
import os
import re
import sqlite3
import subprocess
from contextlib import closing, contextmanager
from bridge_settings import PRIVATE
from urllib.parse import urlencode

from feishu_direct import DirectRejected, REJECTED_CODES


FILE_TYPES = {"docx", "doc", "sheet", "bitable"}
EVENT_TYPES = {"drive.file.comment_added_v1", "drive.notice.comment_add_v1"}
LIMIT = 4000
_DRIVE_REJECTED_CODES = REJECTED_CODES | {1061001}


def _object(value):
    if isinstance(value, str):
        try:
            value = json.loads(value)
        except ValueError:
            return {}
    return value if isinstance(value, dict) else getattr(value, "__dict__", {})


def _text(value):
    return value if isinstance(value, str) else ""


def _list(value):
    return value if isinstance(value, (list, tuple)) else ()


def _open_id(value):
    return _text(value if isinstance(value, str) else _object(value).get("open_id"))


def _valid_key(value):
    return isinstance(value, str) and bool(re.fullmatch(r"[A-Za-z0-9_-]+", value))


def _thread(event):
    key = (event.get("file_type"), event.get("file_token"), event.get("comment_id"))
    if key[0] not in FILE_TYPES or not all(_valid_key(part) for part in key):
        raise ValueError("invalid document or comment identifier")
    return key


def _turn(reply):
    raw = reply.get("content")
    content = _object(raw)
    parts, mentions = [], []
    for mention in _list(reply.get("mentions")):
        identity = _open_id(mention) or _open_id(_object(mention).get("id"))
        if identity:
            mentions.append(identity)
    for element in _list(content.get("elements")):
        element = _object(element)
        kind = element.get("type")
        if kind == "text_run":
            parts.append(_text(_object(element.get(kind)).get("text")))
        elif kind == "docs_link":
            parts.append(_text(_object(element.get(kind)).get("url")))
        elif kind == "person":
            person = _object(element.get(kind))
            identity = _open_id(person.get("open_id") or person.get("user_id"))
            if identity:
                mentions.append(identity)
    return dict(
        reply_id=_text(reply.get("reply_id")),
        mentions=mentions,
        author_open_id=_open_id(reply.get("author_open_id") or reply.get("user_id")),
        comment_text="".join(parts) or _text(reply.get("comment_text")) or (_text(raw) if not content else ""),
    )


def _replies(comment):
    collection = comment.get("reply_list", {})
    items = collection if isinstance(collection, list) else _object(collection).get("replies", [])
    return [_object(item) for item in _list(items) if not _object(item).get("is_deleted")]


def parse_comment_list(response, *, file_token, file_type):
    """Yield one normalized event per reply, including only preceding turns in that thread."""
    data = _object(response)
    data = data.get("data", data)
    items = response if isinstance(response, list) else _object(data).get("items", [])
    for item in items:
        comment = _object(item)
        base = dict(
            file_token=file_token,
            file_type=file_type,
            comment_id=comment.get("comment_id"),
            is_whole_doc=comment.get("is_whole") is True,
            quoted_text=_text(comment.get("quote")),
        )
        try:
            _thread(base)
        except ValueError:
            continue
        history = []
        for reply in _replies(comment):
            turn = _turn(reply)
            if not _valid_key(turn["reply_id"]):
                continue
            yield dict(
                base,
                **turn,
                thread_context=history[-12:],
                preceding_reply_ids=tuple(previous["reply_id"] for previous in history),
            )
            history.append(turn)


def parse_doc_comment_event(payload, *, comment_detail=None):
    """Return a normalized notification. Pass its batch_query item to hydrate a sparse notice."""
    envelope = _object(payload)
    event = _object(envelope.get("event", envelope))
    event_type = _object(envelope.get("header")).get("event_type") or event.get("event_type")
    meta = _object(event.get("notice_meta"))
    if event_type and event_type not in EVENT_TYPES:
        return None
    if meta.get("notice_type") not in (None, "", "add_comment", "add_reply"):
        return None
    base = {field: event.get(field) or meta.get(field) for field in ("file_type", "file_token", "comment_id")}
    try:
        _thread(base)
    except ValueError:
        return None
    turn = _turn(event)
    sender = _open_id(meta.get("from_user_id") or event.get("operator_id"))
    if sender and turn["author_open_id"] and sender != turn["author_open_id"]:
        return None
    turn["author_open_id"] = sender or turn["author_open_id"]
    recipient = _open_id(meta.get("to_user_id"))
    if event.get("is_mentioned") is True and recipient:
        turn["mentions"].append(recipient)
    if comment_detail is not None:
        detail = _object(comment_detail)
        if any(detail.get(field, value) != value for field, value in base.items()):
            return None
        target = turn["reply_id"]
        if not target and meta.get("notice_type") == "add_comment":
            collection = detail.get("reply_list")
            replies = collection if isinstance(collection, list) else _object(collection).get("replies")
            if _list(replies):
                target = _object(replies[0]).get("reply_id")
        for entry in parse_comment_list([detail], file_type=base["file_type"], file_token=base["file_token"]):
            if entry["reply_id"] == target:
                if turn["author_open_id"] and entry["author_open_id"] != turn["author_open_id"]:
                    return None
                entry["mentions"] = list(dict.fromkeys(entry["mentions"] + turn["mentions"]))
                return entry
        return None
    return dict(
        base,
        **turn,
        quoted_text=_text(event.get("quote") or event.get("quoted_text")),
        is_whole_doc=event.get("is_whole", event.get("is_whole_doc")) is True,
        thread_context=[],
    )


def comment_access_scope(comment_event, *, bot_open_id, owner_open_id, allowed_open_ids=(), thread_activated=False):
    """Return owner, document_public, or None. Activation belongs to one exact thread."""
    if not comment_event or not bot_open_id or not owner_open_id:
        return None
    try:
        _thread(comment_event)
    except ValueError:
        return None
    author = comment_event.get("author_open_id")
    if not _valid_key(author) or author == bot_open_id or not _valid_key(comment_event.get("reply_id")):
        return None
    if thread_activated is not True:
        if author != owner_open_id and author not in allowed_open_ids:
            return None
        mentions = comment_event.get("mentions")
        if not isinstance(mentions, (tuple, list)) or bot_open_id not in mentions:
            return None
    return "owner" if author == owner_open_id else "document_public"


def should_handle_doc_comment(
    comment_event, *, bot_open_id, owner_open_id, allowed_open_ids=(), thread_activated=False
):
    return (
        comment_access_scope(
            comment_event,
            bot_open_id=bot_open_id,
            owner_open_id=owner_open_id,
            allowed_open_ids=allowed_open_ids,
            thread_activated=thread_activated,
        )
        is not None
    )


def build_comment_prompt_payload(comment_event, *, doc_title="", doc_excerpt=""):
    kind, token, comment_id = _thread(comment_event)
    return dict(
        task="answer_document_comment",
        resource_scope="current_document_only",
        reply_visibility="document_readers",
        allow_private_sources=False,
        file_type=kind,
        file_token=token,
        comment_id=comment_id,
        reply_id=comment_event["reply_id"],
        author_open_id=comment_event["author_open_id"],
        doc_title=doc_title,
        doc_excerpt=doc_excerpt[:8000],
        quoted_text=comment_event["quoted_text"],
        is_whole_doc=comment_event["is_whole_doc"],
        thread_context=comment_event["thread_context"][-12:],
        request=comment_event["comment_text"],
    )


_OUTCOMES = {"sent": "confirmed", "rejected": "confirmed", "unknown": "uncertain"}


def _event_key(event):
    return (*_thread(event), event.get("reply_id"))


def _op_id(key):
    return hashlib.sha256(json.dumps(key, ensure_ascii=False).encode()).hexdigest()


def operation_marker(op_id):
    return f"[pika:{op_id}]"


def recorded_reply(detail, op_id, bot_open_id):
    marker = operation_marker(op_id)
    for reply in _replies(detail or {}):
        turn = _turn(reply)
        if (
            turn["author_open_id"] == bot_open_id
            and turn["reply_id"]
            and turn["comment_text"].rstrip().endswith(marker)
        ):
            return turn["reply_id"]
    return None


class DocCommentStore:
    """Persist a recoverable intent before handing it to an unkeyed transport."""

    def __init__(self, path):
        self.path = path
        with self.connection() as conn:
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("BEGIN IMMEDIATE")
            conn.execute("""CREATE TABLE IF NOT EXISTS doc_comment_events (
                file_type TEXT, file_token TEXT, comment_id TEXT, reply_id TEXT,
                access_scope TEXT NOT NULL, activates INTEGER NOT NULL,
                state TEXT NOT NULL DEFAULT 'pending', op_id TEXT, intent TEXT, outcome TEXT,
                PRIMARY KEY(file_type,file_token,comment_id,reply_id))""")
            columns = {row[1] for row in conn.execute("PRAGMA table_info(doc_comment_events)")}
            if "op_id" not in columns:
                conn.execute("ALTER TABLE doc_comment_events ADD COLUMN op_id TEXT")
                conn.execute("ALTER TABLE doc_comment_events ADD COLUMN intent TEXT")
                conn.execute("ALTER TABLE doc_comment_events ADD COLUMN outcome TEXT")
                for *key, state in conn.execute("""SELECT file_type,file_token,comment_id,reply_id,state
                                                    FROM doc_comment_events""").fetchall():
                    outcome = state if state in _OUTCOMES else "unknown"
                    conn.execute(
                        """UPDATE doc_comment_events SET op_id=?,state=?,outcome=? WHERE
                        (file_type,file_token,comment_id,reply_id)=(?,?,?,?)""",
                        (_op_id(key), _OUTCOMES[outcome], outcome, *key),
                    )
            conn.execute("CREATE UNIQUE INDEX IF NOT EXISTS doc_comment_op ON doc_comment_events(op_id)")

    @contextmanager
    def connection(self):
        with closing(sqlite3.connect(self.path, timeout=10)) as conn, conn:
            conn.execute("PRAGMA temp_store=MEMORY")
            conn.execute("PRAGMA synchronous=FULL")
            yield conn

    def claim(self, event, *, bot_open_id, owner_open_id, allowed_open_ids=()):
        return self._claim(event, {"event": event}, bot_open_id, owner_open_id, allowed_open_ids)

    def enqueue(self, event, intent, *, bot_open_id, owner_open_id, allowed_open_ids=()):
        """Save the complete outbound intent together with the claim."""
        return self._claim(event, {"event": event, "dispatch": intent}, bot_open_id, owner_open_id, allowed_open_ids)

    def _claim(self, event, intent, bot_open_id, owner_open_id, allowed_open_ids):
        key = _event_key(event)
        with self.connection() as conn:
            conn.execute("BEGIN IMMEDIATE")
            preceding = set(event.get("preceding_reply_ids", ()))
            active = any(
                reply_id in preceding
                for (reply_id,) in conn.execute(
                    """SELECT reply_id FROM doc_comment_events WHERE
                file_type=? AND file_token=? AND comment_id=? AND activates=1""",
                    key[:3],
                )
            )
            policy = dict(
                bot_open_id=bot_open_id, owner_open_id=owner_open_id, allowed_open_ids=tuple(allowed_open_ids)
            )
            scope = comment_access_scope(event, thread_activated=bool(active), **policy)
            if not scope:
                return None
            activates = bool(comment_access_scope(event, **policy))
            intent = json.dumps(intent, ensure_ascii=False, sort_keys=True)
            result = conn.execute(
                """INSERT OR IGNORE INTO doc_comment_events
                (file_type,file_token,comment_id,reply_id,access_scope,activates,state,op_id,intent)
                VALUES(?,?,?,?,?,?,'pending',?,?)""",
                (*key, scope, int(activates), _op_id(key), intent),
            )
            return scope if result.rowcount else None

    def pending(self):
        """Return saved events eligible for dispatch after a process restart."""
        with self.connection() as conn:
            rows = conn.execute("""SELECT op_id,intent,access_scope FROM doc_comment_events
                                   WHERE state='pending' AND json_type(intent,'$.dispatch') IS NOT NULL
                                   ORDER BY rowid""").fetchall()
        return [dict(op_id=op_id, access_scope=scope, **json.loads(intent)) for op_id, intent, scope in rows]

    def recover_interrupted(self):
        with self.connection() as conn:
            conn.execute("UPDATE doc_comment_events SET state='uncertain',outcome='unknown' WHERE state='sending'")
        return self.uncertain()

    def uncertain(self, op_id=None):
        with self.connection() as conn:
            rows = conn.execute(
                """SELECT op_id,intent FROM doc_comment_events
                WHERE state='uncertain' AND json_type(intent,'$.dispatch') IS NOT NULL
                AND (? IS NULL OR op_id=?) ORDER BY rowid""",
                (op_id, op_id),
            ).fetchall()
        return [dict(op_id=key, **json.loads(intent)) for key, intent in rows]

    def begin_send(self, event, intent):
        """Atomically reserve the sole transport call and save its exact arguments."""
        op_id = _op_id(_event_key(event))
        encoded = json.dumps({"event": event, "dispatch": intent}, ensure_ascii=False, sort_keys=True)
        with self.connection() as conn:
            updated = conn.execute(
                """UPDATE doc_comment_events SET state='sending',intent=?
                WHERE op_id=? AND state='pending'
                  AND (json_type(intent,'$.dispatch') IS NULL OR intent=?)""",
                (encoded, op_id, encoded),
            ).rowcount
        return op_id if updated else None

    def dispatch_pending(self, op_id, send):
        with self.connection() as conn:
            row = conn.execute(
                """SELECT intent FROM doc_comment_events
                WHERE op_id=? AND state='pending' AND json_type(intent,'$.dispatch') IS NOT NULL""",
                (op_id,),
            ).fetchone()
        if row is None:
            return None
        intent = json.loads(row[0])
        return self.dispatch(intent["event"], intent["dispatch"], send)

    def dispatch(self, event, intent, send):
        """Pass the committed operation ID and payload to a one-shot sender."""
        op_id = self.begin_send(event, intent)
        if op_id is None:
            return None
        try:
            receipt = send(op_id, intent)
            state = receipt.get("state") if isinstance(receipt, dict) else None
            if state not in _OUTCOMES:
                receipt = {"state": "unknown", "diagnostic": "invalid_receipt"}
                state = "unknown"
        except Exception:
            self.finish(event, "unknown", interrupted=True)
            raise
        self.finish(event, state, interrupted=True)
        return receipt

    def reconcile(self, op_id, state):
        """Resolve an interrupted send using read-side evidence, or mark it uncertain."""
        if state not in _OUTCOMES:
            raise ValueError("invalid delivery state")
        with self.connection() as conn:
            return bool(
                conn.execute(
                    """UPDATE doc_comment_events SET state=?,outcome=?
                WHERE op_id=? AND state IN ('sending','uncertain')""",
                    (_OUTCOMES[state], state, op_id),
                ).rowcount
            )

    def finish(self, event, state, *, interrupted=False):
        if state not in _OUTCOMES:
            raise ValueError("invalid delivery state")
        with self.connection() as conn:
            return bool(
                conn.execute(
                    """UPDATE doc_comment_events SET state=?,outcome=? WHERE
                op_id=? AND (state IN ('pending','sending') OR (? AND state='uncertain'))""",
                    (_OUTCOMES[state], state, _op_id(_event_key(event)), interrupted),
                ).rowcount
            )

    def state(self, event):
        with self.connection() as conn:
            row = conn.execute(
                """SELECT state,outcome FROM doc_comment_events WHERE op_id=?""", (_op_id(_event_key(event)),)
            ).fetchone()
        if row is None:
            return None
        return row[1] or ("claimed" if row[0] == "pending" else "unknown")

    def release(self, event):
        with self.connection() as conn:
            return bool(
                conn.execute(
                    """DELETE FROM doc_comment_events WHERE op_id=? AND state='pending'""", (_op_id(_event_key(event)),)
                ).rowcount
            )

    def record_reply(self, event, state, *, access_scope="owner", activates=1):
        if state not in _OUTCOMES:
            raise ValueError("invalid delivery state")
        key = _event_key(event)
        with self.connection() as conn:
            conn.execute(
                """INSERT INTO doc_comment_events
                (file_type,file_token,comment_id,reply_id,access_scope,activates,state,op_id,outcome)
                VALUES(?,?,?,?,?,?,?,?,?)
                ON CONFLICT(file_type,file_token,comment_id,reply_id)
                DO UPDATE SET state=excluded.state,outcome=excluded.outcome
                WHERE doc_comment_events.state IN ('pending','sending')
                   OR (doc_comment_events.state='confirmed' AND doc_comment_events.outcome='rejected')""",
                (*key, access_scope, int(bool(activates)), _OUTCOMES[state], _op_id(key), state),
            )


def _cli(argv):
    env = dict(
        os.environ,
        LARKSUITE_CLI_CONFIG_DIR=str(PRIVATE),
        PATH="/opt/homebrew/bin:" + os.environ.get("PATH", "/usr/bin:/bin"),
    )
    result = subprocess.run(argv, capture_output=True, text=True, timeout=20, env=env)
    receipt = json.loads(result.stdout)
    if result.returncode and not (receipt.get("code") or receipt.get("error")):
        raise RuntimeError("cli_exit_%s" % result.returncode)
    return receipt


def fetch_comment_detail(file_token, file_type, comment_id, *, direct_client=None, lark_runner=None):
    """Return the selected thread and all its replies, or None if it no longer exists."""
    _thread(dict(file_type=file_type, file_token=file_token, comment_id=comment_id))
    base = f"/open-apis/drive/v1/files/{file_token}/comments"
    params = {"file_type": file_type, "user_id_type": "open_id"}

    def request(method, path, body=None):
        if direct_client is not None:
            return direct_client._request_json(method, path + "?" + urlencode(params), body, timeout=8)
        argv = ["lark-cli", "api", method, path, "--profile", "pika", "--as", "bot", "--params", json.dumps(params)]
        if body is not None:
            argv.extend(["--data", json.dumps(body)])
        receipt = (lark_runner or _cli)(argv)
        if (
            receipt.get("code", 0)
            or receipt.get("ok") is False
            or receipt.get("dry_run")
            or not isinstance(receipt.get("data"), dict)
        ):
            raise RuntimeError("comment detail request failed")
        return receipt["data"]

    batch = request("POST", base + "/batch_query", {"comment_ids": [comment_id]})
    detail = next(
        (item for item in batch.get("items", []) if isinstance(item, dict) and item.get("comment_id") == comment_id),
        None,
    )
    if detail is None:
        return None
    replies = []
    seen = set()
    params["page_size"] = 100
    while True:
        page = request("GET", f"{base}/{comment_id}/replies")
        if not isinstance(page.get("items"), list):
            raise ValueError("missing comment replies")
        replies.extend(page["items"])
        if not page.get("has_more"):
            return dict(detail, reply_list={"replies": replies})
        cursor = page.get("page_token")
        if not isinstance(cursor, str) or not cursor or cursor in seen:
            raise ValueError("invalid comment reply pagination")
        seen.add(cursor)
        params["page_token"] = cursor


def reply_to_doc_comment(file_token, file_type, comment_id, text, *, op_id=None, direct_client=None, lark_runner=None):
    """Return state (sent/rejected/unknown), transport and diagnostic. Never replay ambiguous POSTs."""
    _thread(dict(file_type=file_type, file_token=file_token, comment_id=comment_id))
    if not isinstance(text, str) or not text.strip():
        raise ValueError("empty reply")
    escaped = html.escape(text.strip(), quote=False)
    suffix = "\n\n" + operation_marker(op_id) if op_id else ""
    limit = LIMIT - len(suffix)
    if len(escaped) > limit:
        escaped = re.sub(r"&[^;]*$", "", escaped[: limit - 1]) + "…"
    escaped += suffix
    body = {"content": {"elements": [{"type": "text_run", "text_run": {"text": escaped}}]}}
    path = "/open-apis/drive/v1/files/%s/comments/%s/replies" % (file_token, comment_id)
    transport = "direct"
    try:
        request = getattr(direct_client, "_request_json", None)
        if request:
            receipt = request("POST", path + "?file_type=" + file_type, body, timeout=8)
        else:
            transport = "cli"
            receipt = (lark_runner or _cli)(
                [
                    "lark-cli",
                    "api",
                    "POST",
                    path,
                    "--profile",
                    "pika",
                    "--as",
                    "bot",
                    "--params",
                    json.dumps({"file_type": file_type}),
                    "--data",
                    json.dumps(body, ensure_ascii=False),
                ]
            )
            if (
                receipt.get("ok") is False
                or receipt.get("dry_run")
                or (receipt.get("ok") is not True and receipt.get("code") != 0)
            ):
                code = receipt.get("code") or _object(receipt.get("error")).get("code")
                return dict(
                    state="rejected" if type(code) is int and code in _DRIVE_REJECTED_CODES else "unknown",
                    transport=transport,
                    diagnostic="code=%s" % code,
                )
            receipt = receipt.get("data") or {}
        reply_id = receipt.get("reply_id")
        if not reply_id:
            return dict(state="unknown", transport=transport, diagnostic="missing_reply_id")
        return dict(state="sent", transport=transport, reply_id=reply_id)
    except Exception as exc:
        code = getattr(exc, "code", None)
        return dict(
            state="rejected" if isinstance(exc, DirectRejected) or code == 1061001 else "unknown",
            transport=transport,
            diagnostic="code=%s" % code if code else type(exc).__name__,
        )
