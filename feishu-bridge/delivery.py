"""Upload artifacts and publish documents using Pika's bot identity."""

from concurrent.futures import ThreadPoolExecutor
from contextlib import nullcontext
import errno
import hashlib
import json
import os
from pathlib import Path
import re
import signal
import stat
import subprocess
import sys
import tempfile
import threading
import uuid
from bridge_settings import PRIVATE

CLI = "/opt/homebrew/bin/lark-cli"
CONFIG_DIR = str(PRIVATE)
MESSAGE_ID = re.compile(r"om_[A-Za-z0-9_-]+")
MAX_FILE_BYTES = 30 * 1024 * 1024
FILE_TYPES = {
    ".opus": "opus",
    ".mp4": "mp4",
    ".pdf": "pdf",
    ".doc": "doc",
    ".docx": "doc",
    ".xls": "xls",
    ".xlsx": "xls",
    ".ppt": "ppt",
    ".pptx": "ppt",
}
PERMISSIONS = ("view", "edit", "full_access")


class LarkError(RuntimeError):
    """A CLI failure with the diagnostic fields available in its response."""

    def __init__(self, message, diagnostics=None):
        super().__init__(message)
        self.diagnostics = diagnostics or {}


def _command(*args):
    return [CLI, *args, "--profile", "pika", "--as", "bot"]


def _bounded_argv(argv, limit):
    # Set the file-size limit in the child without using preexec_fn in the bridge.
    script = (
        "import os, resource, sys; limit = int(sys.argv[1]); "
        "resource.setrlimit(resource.RLIMIT_FSIZE, (limit, limit)); "
        "os.execvp(sys.argv[2], sys.argv[2:])"
    )
    return [sys.executable, "-c", script, str(limit), *argv]


def _raise_download_capacity_error(detail):
    if isinstance(detail, bytes):
        detail = detail.decode(errors="replace")
    if not isinstance(detail, str):
        return
    detail = detail.casefold()
    if re.search(r"\b(?:enospc|no space left on device)\b", detail):
        raise OSError(errno.ENOSPC, os.strerror(errno.ENOSPC))
    if re.search(r"\b(?:edquot|disk quota exceeded)\b", detail):
        raise OSError(errno.EDQUOT, os.strerror(errno.EDQUOT))


def _call_lark(argv, runner=None, *, cwd=None, input=None, file_limit=None):
    """The injected runner receives argv and subprocess-style keywords.

    It may return a parsed CLI envelope or subprocess.CompletedProcess.
    """
    options = {
        "cwd": cwd,
        "env": dict(
            os.environ,
            LARKSUITE_CLI_CONFIG_DIR=CONFIG_DIR,
            PATH="/opt/homebrew/bin:" + os.environ.get("PATH", "/usr/bin:/bin"),
        ),
        "timeout": 60,
        "capture_output": True,
        "text": True,
    }
    if input is not None:
        options["input"] = input
    if runner is None:
        runner = subprocess.run
        if file_limit is not None:
            argv = _bounded_argv(argv, file_limit)
    try:
        result = runner(argv, **options)
    except subprocess.TimeoutExpired as exc:
        raise LarkError("飞书命令超时", {"timeout": exc.timeout}) from exc
    except (OSError, RuntimeError, subprocess.SubprocessError) as exc:
        if isinstance(exc, OSError) and exc.errno in (errno.ENOSPC, errno.EDQUOT):
            raise
        if isinstance(exc, LarkError):
            raise
        raise LarkError(f"飞书命令执行失败：{exc}") from exc

    returncode = 0
    if isinstance(result, subprocess.CompletedProcess):
        returncode = result.returncode
        if file_limit is not None and returncode:
            for stream in (result.stderr, result.stdout):
                _raise_download_capacity_error(stream)
        streams = (result.stdout, result.stderr)
        if returncode and result.stderr:
            streams = (result.stderr, result.stdout)
        result = {}
        for stream in streams:
            try:
                candidate = json.loads(stream)
            except (TypeError, ValueError):
                continue
            if isinstance(candidate, dict):
                result = candidate
                break
    if not isinstance(result, dict):
        raise LarkError("飞书未返回有效的 JSON 回执")
    data = result.get("data")
    if returncode or result.get("ok") is not True or result.get("dry_run"):
        error = result.get("error")
        info = {"exit_code": returncode} if returncode else {}
        if isinstance(error, dict):
            info.update(
                {
                    key: error[key]
                    for key in (
                        "code",
                        "type",
                        "subtype",
                        "message",
                        "msg",
                        "hint",
                        "log_id",
                        "missing_scopes",
                    )
                    if key in error
                }
            )
        if isinstance(data, dict):
            info.update(
                {
                    key: data[key]
                    for key in (
                        "missing_member_ids",
                        "mismatched_member_ids",
                        "succeeded_count",
                    )
                    if key in data
                }
            )
        if file_limit is not None and returncode in (-signal.SIGXFSZ, 128 + signal.SIGXFSZ):
            raise LarkError(f"资源超过 {file_limit // (1024 * 1024)} MB 下载上限", info)
        detail = info.get("message") or info.get("msg") or info.get("hint")
        if file_limit is not None:
            _raise_download_capacity_error(detail)
        raise LarkError(f"飞书命令失败：{detail}" if detail else "飞书命令未确认成功", info)
    if not isinstance(data, dict):
        raise LarkError("飞书回执缺少 data")
    return data


def _failure(result, stage, exc):
    result.update(stage=stage, error=str(exc), diagnostics=getattr(exc, "diagnostics", {}))
    return result


def _artifact_digest(path, limit, destination=None):
    digest = hashlib.sha256()
    size = 0
    with path.open("rb") as source:
        while chunk := source.read(1024 * 1024):
            size += len(chunk)
            if size > limit:
                raise ValueError(f"附件超过 {limit // (1024 * 1024)} MB 上传上限")
            digest.update(chunk)
            if destination is not None:
                destination.write(chunk)
    if not size:
        raise ValueError("附件为空")
    return digest.hexdigest()


def _upload_reply(message_id, artifact_path, kind, file_type, lark_runner, dry_run):
    commands = []
    result = {"ok": False, "message_id": None, "thread_id": None, "dry_run": dry_run, "commands": commands}
    stage = "validate"
    try:
        if not isinstance(message_id, str) or not MESSAGE_ID.fullmatch(message_id):
            raise ValueError("需要有效的原消息 ID")
        path = Path(artifact_path).expanduser().absolute()
        if not stat.S_ISREG(path.stat().st_mode):
            raise ValueError("附件必须是普通文件")
        if kind == "file":
            if file_type is None:
                file_type = FILE_TYPES.get(path.suffix.lower(), "stream")
            if file_type not in {*FILE_TYPES.values(), "stream"}:
                raise ValueError("飞书不支持该 file_type")
        limit = 10 * 1024 * 1024 if kind == "image" else MAX_FILE_BYTES
        key_name = f"{kind}_key"
        metadata = {"image_type": "message"} if kind == "image" else {"file_type": file_type, "file_name": path.name}
        metadata_json = json.dumps(metadata, ensure_ascii=False)
        staging_dir = nullcontext() if dry_run else tempfile.TemporaryDirectory(prefix="pika-upload-")
        with staging_dir as staging:
            if dry_run:
                cwd = path.parent
                upload_name = path.name
                digest = _artifact_digest(path, limit)
                result["upload_cwd"] = str(cwd)
            else:
                cwd = Path(staging)
                upload_name = "artifact" + (path.suffix if len(os.fsencode(path.suffix)) <= 32 else "")
                with (cwd / upload_name).open("wb") as destination:
                    digest = _artifact_digest(path, limit, destination)
            token_data = json.dumps([message_id, kind, metadata, digest], sort_keys=True)
            idempotency_key = str(uuid.uuid5(uuid.NAMESPACE_URL, "pika:artifact:" + token_data))
            result["idempotency_key"] = idempotency_key

            stage = "upload"
            upload = _command("im", f"{kind}s", "create", "--data", metadata_json, "--file", f"{kind}=./{upload_name}")
            if dry_run:
                upload.append("--dry-run")
            commands.append(upload)
            key = f"<{key_name}>"
            if not dry_run:
                key = _call_lark(upload, lark_runner, cwd=cwd).get(key_name)
                prefix = "img_" if kind == "image" else "file_"
                if not isinstance(key, str) or not key.startswith(prefix) or len(key) == len(prefix):
                    raise LarkError(f"上传回执缺少有效的 {key_name}")
                result[key_name] = key

            stage = "reply"
            reply = _command(
                "im",
                "+messages-reply",
                "--message-id",
                message_id,
                "--msg-type",
                kind,
                "--content",
                json.dumps({key_name: key}),
                "--idempotency-key",
                idempotency_key,
            )
            if dry_run:
                reply.append("--dry-run")
            commands.append(reply)
            if not dry_run:
                reply_data = _call_lark(reply, lark_runner)
                sent = reply_data.get("message_id")
                if not isinstance(sent, str) or not MESSAGE_ID.fullmatch(sent):
                    raise LarkError("回复回执缺少有效的消息 ID")
                result["message_id"] = sent
                thread_id = reply_data.get("thread_id")
                if isinstance(thread_id, str) and thread_id:
                    result["thread_id"] = thread_id
    except (OSError, TypeError, ValueError, LarkError) as exc:
        return _failure(result, stage, exc)
    result["ok"] = True
    return result


def _upload_one_attachment(spec, lark_runner, dry_run):
    commands = []
    kind = spec.get("kind") if isinstance(spec, dict) else None
    artifact_path = spec.get("path") if isinstance(spec, dict) else None
    file_type = spec.get("file_type") if isinstance(spec, dict) else None
    result = {
        "ok": False,
        "kind": kind,
        "path": str(artifact_path) if artifact_path else "",
        "dry_run": dry_run,
        "commands": commands,
    }
    stage = "validate"
    try:
        if kind not in ("image", "file"):
            raise ValueError("附件类型必须为 image 或 file")
        path = Path(artifact_path).expanduser().absolute()
        if not stat.S_ISREG(path.stat().st_mode):
            raise ValueError("附件必须是普通文件")
        if kind == "file":
            if file_type is None:
                file_type = FILE_TYPES.get(path.suffix.lower(), "stream")
            if file_type not in {*FILE_TYPES.values(), "stream"}:
                raise ValueError("飞书不支持该 file_type")
        limit = 10 * 1024 * 1024 if kind == "image" else MAX_FILE_BYTES
        key_name = f"{kind}_key"
        metadata = {"image_type": "message"} if kind == "image" else {"file_type": file_type, "file_name": path.name}
        metadata_json = json.dumps(metadata, ensure_ascii=False)
        staging_dir = nullcontext() if dry_run else tempfile.TemporaryDirectory(prefix="pika-upload-")
        with staging_dir as staging:
            if dry_run:
                cwd = path.parent
                upload_name = path.name
                digest = _artifact_digest(path, limit)
            else:
                cwd = Path(staging)
                upload_name = "artifact" + (path.suffix if len(os.fsencode(path.suffix)) <= 32 else "")
                with (cwd / upload_name).open("wb") as destination:
                    digest = _artifact_digest(path, limit, destination)
            stage = "upload"
            upload = _command("im", f"{kind}s", "create", "--data", metadata_json, "--file", f"{kind}=./{upload_name}")
            if dry_run:
                upload.append("--dry-run")
            commands.append(upload)
            key = f"<{key_name}>"
            if not dry_run:
                key = _call_lark(upload, lark_runner, cwd=cwd).get(key_name)
                prefix = "img_" if kind == "image" else "file_"
                if not isinstance(key, str) or not key.startswith(prefix) or len(key) == len(prefix):
                    raise LarkError(f"上传回执缺少有效的 {key_name}")
            result.update(ok=True, key_name=key_name, key=key, digest=digest, metadata=metadata)
            result[key_name] = key
    except (OSError, TypeError, ValueError, LarkError) as exc:
        return _failure(result, stage, exc)
    return result


def upload_attachments_parallel(attachments, *, lark_runner=None, dry_run=False, max_workers=3):
    """Pre-upload multiple image/file attachments in parallel, preserving input order."""
    items = list(attachments or ())
    if not items:
        return []
    if len(items) == 1 or max_workers <= 1:
        return [_upload_one_attachment(item, lark_runner, dry_run) for item in items]
    workers = min(max_workers, len(items))
    with ThreadPoolExecutor(max_workers=workers) as pool:
        futures = [pool.submit(_upload_one_attachment, item, lark_runner, dry_run) for item in items]
        return [f.result() for f in futures]


def send_uploaded_reply(message_id, uploaded, *, lark_runner=None, dry_run=False):
    """Reply with a pre-uploaded attachment, returning message_id and thread_id."""
    commands = []
    result = {"ok": False, "message_id": None, "thread_id": None, "dry_run": dry_run, "commands": commands}
    stage = "validate"
    try:
        if not isinstance(message_id, str) or not MESSAGE_ID.fullmatch(message_id):
            raise ValueError("需要有效的原消息 ID")
        if not isinstance(uploaded, dict) or not uploaded.get("ok"):
            raise ValueError("附件尚未成功上传")
        kind = uploaded["kind"]
        key_name = uploaded["key_name"]
        key = uploaded["key"]
        metadata = uploaded["metadata"]
        digest = uploaded["digest"]
        token_data = json.dumps([message_id, kind, metadata, digest], sort_keys=True)
        idempotency_key = str(uuid.uuid5(uuid.NAMESPACE_URL, "pika:artifact:" + token_data))
        result["idempotency_key"] = idempotency_key
        result[key_name] = key
        stage = "reply"
        reply = _command(
            "im",
            "+messages-reply",
            "--message-id",
            message_id,
            "--msg-type",
            kind,
            "--content",
            json.dumps({key_name: key}),
            "--idempotency-key",
            idempotency_key,
        )
        if dry_run:
            reply.append("--dry-run")
        commands.append(reply)
        if not dry_run:
            reply_data = _call_lark(reply, lark_runner)
            sent = reply_data.get("message_id")
            if not isinstance(sent, str) or not MESSAGE_ID.fullmatch(sent):
                raise LarkError("回复回执缺少有效的消息 ID")
            result["message_id"] = sent
            thread_id = reply_data.get("thread_id")
            if isinstance(thread_id, str) and thread_id:
                result["thread_id"] = thread_id
    except (OSError, TypeError, ValueError, KeyError, LarkError) as exc:
        return _failure(result, stage, exc)
    result["ok"] = True
    return result


def send_image_reply(message_id, image_path, *, lark_runner=None, dry_run=False):
    return _upload_reply(message_id, image_path, "image", None, lark_runner, dry_run)


def send_file_reply(message_id, file_path, *, file_type=None, lark_runner=None, dry_run=False):
    return _upload_reply(message_id, file_path, "file", file_type, lark_runner, dry_run)


def _audience(chat_id, user_ids):
    members = []
    if chat_id is not None:
        if not isinstance(chat_id, str) or not re.fullmatch(r"oc_[A-Za-z0-9]+", chat_id):
            raise ValueError("需要有效的飞书群 ID（oc_…）")
        members.append(("openchat", chat_id))
    if isinstance(user_ids, (str, bytes)):
        raise ValueError("audience_user_ids 需要一个 open_id 序列")
    for user_id in dict.fromkeys(user_ids if user_ids is not None else ()):
        if not isinstance(user_id, str) or not re.fullmatch(r"ou_[A-Za-z0-9]+", user_id):
            raise ValueError("需要有效的飞书用户 open_id（ou_…）")
        members.append(("openid", user_id))
    return members


def _verify_members(listing, members, permission):
    items = listing.get("items")
    if not isinstance(items, list) or listing.get("has_more") or listing.get("page_token"):
        raise LarkError("回执未提供完整的协作者列表")

    expected = set(members)
    verified = {}
    for item in items:
        if not isinstance(item, dict):
            raise LarkError("协作者列表包含无效条目")
        member_type = item.get("member_type")
        member_id = item.get("member_id")
        perm = item.get("perm")
        if not all(isinstance(value, str) and value for value in (member_type, member_id, perm)):
            raise LarkError("协作者列表包含缺少身份或权限的条目")
        member = (member_type, member_id)
        entry = {"member_type": member_type, "member_id": member_id, "perm": perm}
        if member not in expected:
            raise LarkError("发现请求名单之外的协作者", {"unexpected_member": entry})
        if perm != permission:
            raise LarkError("协作者实际权限与请求不一致", {**entry, "expected_permission": permission})
        verified[member] = entry

    for member_type, member_id in members:
        if (member_type, member_id) not in verified:
            raise LarkError(
                "协作者列表未核实所请求的权限",
                {
                    "member_id": member_id,
                    "member_type": member_type,
                    "expected_permission": permission,
                },
            )
    return [verified[member] for member in members]


def publish_feishu_doc(
    title,
    markdown_content,
    *,
    audience_chat_id=None,
    audience_user_ids=None,
    permission="view",
    folder_token=None,
    lark_runner=None,
    dry_run=False,
):
    """Publish to the explicitly supplied audiences and verify their stored ACLs."""
    commands = []
    result = {
        "ok": False,
        "doc_token": None,
        "url": None,
        "verified_permissions": [],
        "dry_run": dry_run,
        "commands": commands,
    }
    stage = "validate"

    commands_lock = threading.Lock()

    def run(*args, **kwargs):
        command = _command(*args)
        if dry_run:
            command.append("--dry-run")
        with commands_lock:
            commands.append(command)
        return {} if dry_run else _call_lark(command, lark_runner, **kwargs)

    def _list_all_members(doc_token):
        listing = run("drive", "+member-list", "--type", "docx", "--token", doc_token)
        if dry_run:
            return listing
        items = listing.get("items")
        if not isinstance(items, list):
            return listing
        all_items = list(items)
        has_more = bool(listing.get("has_more"))
        page_token = listing.get("page_token")
        seen_tokens = set()
        pages = 0
        while has_more and isinstance(page_token, str) and page_token and page_token not in seen_tokens and pages < 20:
            seen_tokens.add(page_token)
            pages += 1
            params = json.dumps({"type": "docx", "page_token": page_token}, ensure_ascii=False)
            next_page = run(
                "api",
                "GET",
                f"/open-apis/drive/v1/permissions/{doc_token}/members",
                "--params",
                params,
            )
            page_items = next_page.get("items")
            if not isinstance(page_items, list):
                return {"items": all_items, "has_more": True}
            all_items.extend(page_items)
            has_more = bool(next_page.get("has_more"))
            page_token = next_page.get("page_token")
        return {"items": all_items, "has_more": has_more, "page_token": page_token if has_more else None}

    def _verify_doc_outline(doc_token):
        fetched = run("docs", "+fetch", "--doc", doc_token, "--doc-format", "markdown", "--scope", "outline")
        if not dry_run:
            document = fetched.get("document")
            if not isinstance(document, dict) or document.get("document_id") != doc_token:
                raise LarkError("文档读取回执未确认目标 document_id")

    def _verify_doc_permissions(doc_token):
        listing = _list_all_members(doc_token)
        verified = [] if dry_run else _verify_members(listing, members, permission)
        settings = run("drive", "+permission-get-setting", "--type", "docx", "--token", doc_token)
        if not dry_run:
            public = settings.get("permission_public")
            link_share = public.get("link_share_entity") if isinstance(public, dict) else None
            if link_share != "closed":
                # Proactively try closing enterprise default link-sharing, then re-verify once.
                try:
                    run(
                        "drive",
                        "permission.public",
                        "patch",
                        "--type",
                        "docx",
                        "--token",
                        doc_token,
                        "--data",
                        json.dumps({"link_share_entity": "closed"}),
                        "--yes",
                    )
                    settings = run("drive", "+permission-get-setting", "--type", "docx", "--token", doc_token)
                    public = settings.get("permission_public")
                    link_share = public.get("link_share_entity") if isinstance(public, dict) else None
                except LarkError:
                    pass
            if link_share != "closed":
                raise LarkError("受限文档未确认关闭链接共享", {"link_share_entity": link_share})
            return verified
        return []

    try:
        if not isinstance(title, str) or not title.strip() or not isinstance(markdown_content, str):
            raise ValueError("需要非空文档标题和 Markdown 字符串")
        if permission not in PERMISSIONS:
            raise ValueError("permission 必须为 view、edit 或 full_access")
        members = _audience(audience_chat_id, audience_user_ids)
        parent = ()
        if folder_token is not None:
            if not isinstance(folder_token, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", folder_token):
                raise ValueError("需要有效的目标文件夹 token")
            parent = ("--parent-token", folder_token)

        stage = "create"
        create = run(
            "docs",
            "+create",
            "--title=" + title,
            "--doc-format",
            "markdown",
            "--content",
            "-",
            *parent,
            input=markdown_content,
        )
        token = "<doc_token>"
        if not dry_run:
            doc = create.get("document")
            if not isinstance(doc, dict):
                raise LarkError("文档创建回执缺少 document")
            token, url = doc.get("document_id"), doc.get("url")
            if not isinstance(token, str) or not re.fullmatch(r"[A-Za-z0-9_-]+", token):
                raise LarkError("文档创建回执缺少有效的 document_id")
            result["doc_token"] = token
            if not isinstance(url, str) or not url.startswith("https://"):
                raise LarkError("文档创建回执缺少有效链接")
            result["url"] = url
            if create.get("warnings"):
                result["warnings"] = create["warnings"]
            auto_grant = create.get("permission_grant")
            if members and isinstance(auto_grant, dict) and auto_grant.get("status") == "granted":
                granted_member = (auto_grant.get("member_type"), auto_grant.get("user_open_id"))
                if granted_member not in members or auto_grant.get("perm") != permission:
                    stage = "verify_permissions"
                    raise LarkError(
                        "飞书 CLI 自动授予了请求范围之外的权限",
                        {"permission_grant": auto_grant, "expected_permission": permission},
                    )

        stage = "grant"
        for member_type, member_id in members:
            try:
                # The caller explicitly requests these collaborators and this role.
                grant = run(
                    "drive",
                    "+member-add",
                    "--type",
                    "docx",
                    "--token",
                    token,
                    "--member-type",
                    member_type,
                    "--member-id",
                    member_id,
                    "--perm",
                    permission,
                    "--yes",
                )
                if grant.get("partial") or grant.get("missing_member_ids") or grant.get("mismatched_member_ids"):
                    raise LarkError("授权回执显示部分成功")
            except LarkError as exc:
                raise LarkError(f"授权 {member_id} 失败：{exc}", exc.diagnostics) from exc

        if members and not dry_run:
            # Run independent outline verification and permission verification in parallel.
            stage = "verify_document"
            with ThreadPoolExecutor(max_workers=2) as pool:
                doc_fut = pool.submit(_verify_doc_outline, token)
                perm_fut = pool.submit(_verify_doc_permissions, token)
                doc_fut.result()
                stage = "verify_permissions"
                result["verified_permissions"] = perm_fut.result()
        else:
            stage = "verify_document"
            _verify_doc_outline(token)
            if members:
                stage = "verify_permissions"
                result["verified_permissions"] = _verify_doc_permissions(token)
    except (OSError, TypeError, ValueError, LarkError) as exc:
        return _failure(result, stage, exc)
    result["ok"] = True
    return result
