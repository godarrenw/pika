"""Send and withdraw temporary '收到' acknowledgments on Feishu Drive doc comments."""

import json
import sys
import time

import doc_comments
import feishu_direct

_MISSING_DRIVE_CODES = frozenset({1061002, 1069001, 1069002, 1069003, 1069004, 1069005, 1069006})

_ACKS_SCHEMA = """CREATE TABLE IF NOT EXISTS doc_comment_acks (
    op_id TEXT PRIMARY KEY,
    file_type TEXT NOT NULL,
    file_token TEXT NOT NULL,
    comment_id TEXT NOT NULL,
    reply_id TEXT NOT NULL,
    ack_reply_id TEXT,
    ack_state TEXT NOT NULL DEFAULT 'pending',
    updated_at REAL NOT NULL
)"""


def _ensure_table(conn):
    conn.execute(_ACKS_SCHEMA)


def get_ack(store, event):
    """Return the persisted ack record for a doc comment event, or None."""
    op_id = doc_comments._op_id(doc_comments._event_key(event))
    with store.connection() as conn:
        _ensure_table(conn)
        row = conn.execute(
            """SELECT op_id,ack_reply_id,ack_state FROM doc_comment_acks WHERE op_id=?""",
            (op_id,),
        ).fetchone()
    if row is None:
        return None
    return {"op_id": row[0], "ack_reply_id": row[1], "ack_state": row[2]}


def save_ack(store, event, ack_reply_id, *, state="sent"):
    """Persist the bot's '收到' reply_id for later withdrawal."""
    key = doc_comments._event_key(event)
    op_id = doc_comments._op_id(key)
    with store.connection() as conn:
        _ensure_table(conn)
        conn.execute(
            """INSERT INTO doc_comment_acks
            (op_id,file_type,file_token,comment_id,reply_id,ack_reply_id,ack_state,updated_at)
            VALUES(?,?,?,?,?,?,?,?)
            ON CONFLICT(op_id) DO UPDATE SET
                ack_reply_id=excluded.ack_reply_id,
                ack_state=excluded.ack_state,
                updated_at=excluded.updated_at""",
            (op_id, *key, ack_reply_id, state, time.time()),
        )
    return op_id


def mark_ack_cleaned(store, op_id, state):
    """Mark a persisted ack as deleted or missing."""
    if state not in ("deleted", "missing"):
        raise ValueError("invalid ack cleanup state")
    with store.connection() as conn:
        _ensure_table(conn)
        return bool(
            conn.execute(
                """UPDATE doc_comment_acks SET ack_state=?,updated_at=? WHERE op_id=?""",
                (state, time.time(), op_id),
            ).rowcount
        )


def is_missing_comment_error(*, status=None, code=None, message=""):
    """Return True when the API error indicates the comment or reply no longer exists."""
    if status == 404 or code in _MISSING_DRIVE_CODES:
        return True
    text = (message or "").lower()
    return any(
        token in text
        for token in (
            "not found",
            "not exist",
            "does not exist",
            "deleted",
            "404",
            "不存在",
            "已删除",
        )
    )


def delete_doc_comment_reply(
    file_token,
    file_type,
    comment_id,
    reply_id,
    *,
    direct_client=None,
    lark_runner=None,
):
    """Delete a comment reply; treat missing/deleted comments or replies as already cleaned."""
    doc_comments._thread(dict(file_type=file_type, file_token=file_token, comment_id=comment_id))
    if not doc_comments._valid_key(reply_id):
        raise ValueError("invalid reply identifier")
    path = f"/open-apis/drive/v1/files/{file_token}/comments/{comment_id}/replies/{reply_id}"
    transport = "direct"
    try:
        request = getattr(direct_client, "_request_json", None)
        if request:
            request("DELETE", path + "?file_type=" + file_type, None, timeout=8)
            return dict(state="deleted", cleaned=True, transport=transport)
        transport = "cli"
        receipt = (lark_runner or doc_comments._cli)(
            [
                "lark-cli",
                "api",
                "DELETE",
                path,
                "--profile",
                "pika",
                "--as",
                "bot",
                "--params",
                json.dumps({"file_type": file_type}),
            ]
        )
        if (
            receipt.get("ok") is False
            or receipt.get("dry_run")
            or (receipt.get("ok") is not True and receipt.get("code") != 0)
        ):
            err = doc_comments._object(receipt.get("error"))
            code = receipt.get("code") or err.get("code")
            status = receipt.get("http_status") or err.get("http_status")
            message = doc_comments._text(receipt.get("msg")) or doc_comments._text(err.get("message"))
            diag = f"code={code}" if code is not None else (f"http={status}" if status is not None else "cli_error")
            if is_missing_comment_error(status=status, code=code, message=message):
                return dict(state="missing", cleaned=True, transport=transport, diagnostic=diag)
            return dict(state="failed", cleaned=False, transport=transport, diagnostic=diag)
        return dict(state="deleted", cleaned=True, transport=transport)
    except Exception as exc:
        code = getattr(exc, "code", None)
        status = getattr(exc, "http_status", None)
        message = str(exc)
        diag = f"code={code}" if code is not None else (f"http={status}" if status is not None else type(exc).__name__)
        if is_missing_comment_error(status=status, code=code, message=message):
            return dict(state="missing", cleaned=True, transport=transport, diagnostic=diag)
        return dict(state="failed", cleaned=False, transport=transport, diagnostic=diag)


def send_doc_ack(jobs, event, *, client=None):
    """Send '收到' once per comment event and persist its reply_id."""
    existing = get_ack(jobs, event)
    if existing and existing.get("ack_state") in ("sent", "deleted", "missing"):
        return existing
    try:
        receipt = doc_comments.reply_to_doc_comment(
            event["file_token"],
            event["file_type"],
            event["comment_id"],
            "收到",
            direct_client=client,
        )
    except Exception as exc:
        print(f"Document ack send deferred ({type(exc).__name__})", file=sys.stderr)
        return None
    if receipt.get("state") == "sent" and receipt.get("reply_id"):
        op_id = save_ack(jobs, event, receipt["reply_id"], state="sent")
        return {"op_id": op_id, "ack_reply_id": receipt["reply_id"], "ack_state": "sent"}
    print(f"Document ack send skipped: {receipt.get('diagnostic') or receipt.get('state')}", file=sys.stderr)
    return None


def withdraw_doc_ack(dispatch_db_path, event, *, client=None):
    """Withdraw the persisted '收到' reply if still present; ignore missing/deleted targets."""
    if not dispatch_db_path.exists():
        return None
    try:
        jobs = doc_comments.DocCommentStore(dispatch_db_path)
        ack = get_ack(jobs, event)
        if not ack or ack.get("ack_state") in ("deleted", "missing") or not ack.get("ack_reply_id"):
            return None
        res = delete_doc_comment_reply(
            event["file_token"],
            event["file_type"],
            event["comment_id"],
            ack["ack_reply_id"],
            direct_client=client,
        )
        if res.get("cleaned"):
            mark_ack_cleaned(jobs, ack["op_id"], res["state"])
        else:
            print(f"Document ack withdrawal deferred: {res.get('diagnostic') or res.get('state')}", file=sys.stderr)
        return res
    except Exception as exc:
        print(f"Document ack withdrawal deferred ({type(exc).__name__})", file=sys.stderr)
        return None


def reconcile_doc_replies(store, rows, client, *, bot_open_id, dispatch_db_path):
    """Reconcile interrupted formal doc replies and withdraw any pending '收到' ack."""
    for saved in rows:
        intent, op_id = saved["dispatch"], saved["op_id"]
        args = intent["file_token"], intent["file_type"], intent["comment_id"]
        try:
            try:
                detail = doc_comments.fetch_comment_detail(*args, direct_client=client)
            except (feishu_direct.DirectUnavailable, feishu_direct.DirectFeishuError):
                detail = doc_comments.fetch_comment_detail(*args)
            if doc_comments.recorded_reply(detail, op_id, bot_open_id):
                store.reconcile(op_id, "sent")
                withdraw_doc_ack(dispatch_db_path, saved["event"], client=client)
        except Exception as exc:
            print("Document reply reconciliation deferred:", type(exc).__name__, file=sys.stderr)
