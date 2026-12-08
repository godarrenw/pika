#!/usr/bin/env python3
"""Store Pika project records and render private or public dashboards."""

import argparse
from contextlib import contextmanager
from copy import deepcopy
from datetime import date, datetime, time, timedelta, timezone
from functools import lru_cache
import fcntl
import json
import os
from pathlib import Path
import re
import stat
import unicodedata
from urllib.parse import unquote

if __package__:
    from . import playbooks, state_files
else:
    import playbooks
    import state_files


ROOT = playbooks.ROOT
STATUSES = ("active", "waiting", "blocked", "done")
FIELDS = (
    "id",
    "name",
    "status",
    "deadline",
    "owner",
    "stakeholders",
    "workspace_paths",
    "milestones",
    "artifacts",
    "blockers",
    "next_action",
    "updated_at",
)
REMINDER_FIELDS = {"lead_days", "next_remind_at"}
OPTIONAL_FIELDS = REMINDER_FIELDS | {"aliases", "notes"}
OPAQUE = re.compile(r"[A-Za-z0-9+/=_-]{24,}")
_NAMED_SECRET = re.compile(r"(?i)(?:^|[^A-Za-z0-9])(?:sk[-_]|gh[pousr]_|github_pat_|xox[baprs]-|akia|aiza|eyj)")
_SLUG_SEGMENT = re.compile(r"[a-z0-9][a-z0-9_-]*")
EXTRA_CREDENTIAL = re.compile(
    r"""-----\s*BEGIN\b[^\r\n]*PRIVATE[ \t]+KEY
    |\b(?:authorization|set.cookie|session[_ -]?id|session[_ -]?key|client[_ -]?secret
       |credentials?|private[_ -]?key|refresh[_ -]?token|sshpass|password|passwd|pwd)
       ["']?\s*[:=：]\s*["']?\S+
    |\b(?:sk-(?:proj|ant)-|sk_live_|sk_test_|rk_live_|glpat-|pypi-|npm_|ya29\.)
       [A-Za-z0-9._-]{8,}
    |\b(?:curl\b[^\r\n]*\s(?:-b|--cookie)(?:\s+|=)|sshpass\s+-p\s+)\S+
    |(?:账号密码|访问密钥|会话凭证|私钥|口令)\s*[:=：]\s*\S+""",
    re.I | re.X,
)


def timestamp():
    return datetime.now(timezone.utc).isoformat(timespec="seconds")


def safe_id(value):
    if not isinstance(value, str) or len(value) > 100 or not playbooks.TOPIC_ID.fullmatch(value):
        raise ValueError("无效的记录 ID")
    return value


def checked_directory(root, *parts, create=False):
    """Treat root as trusted, and reject symlinks in its managed subdirectories."""
    path = Path(root).resolve()
    if create:
        path.mkdir(parents=True, exist_ok=True)
    for part in parts:
        path /= part
        if create:
            path.mkdir(exist_ok=True)
        try:
            mode = path.lstat().st_mode
        except FileNotFoundError:
            if not create:
                continue
            raise
        if not stat.S_ISDIR(mode):
            raise ValueError("存储目录必须是普通目录")
    return path


@contextmanager
def record_lock(path):
    # Match the Playbook lock so both writers serialize across atomic replacement.
    flags = os.O_WRONLY | os.O_CREAT | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(path.with_suffix(".lock"), flags, 0o600), "wb") as lock:
        if not stat.S_ISREG(os.fstat(lock.fileno()).st_mode):
            raise ValueError("锁文件必须是普通文件")
        fcntl.flock(lock, fcntl.LOCK_EX)
        yield


def read_record(path):
    flags = os.O_RDONLY | os.O_NOFOLLOW | os.O_NONBLOCK
    with os.fdopen(os.open(path, flags), "r", encoding="utf-8") as stream:
        mode = os.fstat(stream.fileno()).st_mode
        if not stat.S_ISREG(mode):
            raise ValueError("记录必须是普通文件")
        return stream.read(), stat.S_IMODE(mode)


def contains_credentials(value, *, location=False):
    normalized = unicodedata.normalize("NFKC", unquote(value))
    normalized = "".join(char for char in normalized if unicodedata.category(char) != "Cf")
    if EXTRA_CREDENTIAL.search(normalized):
        return True
    if not location or "/" not in normalized:
        return playbooks.has_credentials(normalized)
    for match in playbooks.CREDENTIAL.finditer(normalized):
        candidate = match[0]
        # Give slash-separated paths the same checks on each component.
        if not OPAQUE.fullmatch(candidate) or "/" not in candidate:
            return True
        for part in candidate.split("/"):
            if not playbooks.has_credentials(part):
                continue
            if not OPAQUE.fullmatch(part) or _NAMED_SECRET.search(part) or not _SLUG_SEGMENT.fullmatch(part):
                return True
    return False


def clean_text(value, *, optional=False, location=False):
    if optional and value is None:
        return None
    if not isinstance(value, str) or not value.strip():
        raise ValueError("文本字段不能为空")
    if contains_credentials(value.strip(), location=location):
        raise ValueError("文本含疑似凭证，请去除后再提交")
    return value.strip()


def valid_date(value):
    if value is None:
        return None
    if isinstance(value, str) and re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
        try:
            return date.fromisoformat(value).isoformat()
        except ValueError:
            pass
    raise ValueError("日期应为 YYYY-MM-DD 或 null")


def valid_status(value):
    if value not in STATUSES:
        raise ValueError("状态应为 active、waiting、blocked 或 done")
    return value


def text_list(values, *, location=False):
    if not isinstance(values, (list, tuple)):
        raise ValueError("列表字段应为数组")
    return [clean_text(value, location=location) for value in values]


def validate(record, project_id):
    if not isinstance(record, dict) or set(record) - OPTIONAL_FIELDS != set(FIELDS) or record["id"] != project_id:
        raise ValueError("项目字段不完整或 ID 与文件名不一致")
    clean_text(record["name"])
    valid_status(record["status"])
    valid_date(record["deadline"])
    lead = record.get("lead_days", 3)
    if type(lead) is not int or lead < 0:
        raise ValueError("提前准备天数应为非负整数")
    if record.get("next_remind_at") is not None:
        reminder_datetime(record["next_remind_at"])
    if "aliases" in record and record["aliases"] is not None:
        text_list(record["aliases"])
    if "notes" in record:
        clean_text(record["notes"], optional=True, location=True)
    clean_text(record["owner"], optional=True)
    clean_text(record["next_action"], optional=True)
    for field in ("stakeholders", "workspace_paths", "blockers"):
        text_list(record[field], location=field == "workspace_paths")
    for field, keys in (
        ("milestones", {"title", "status", "due"}),
        ("artifacts", {"label", "path_or_url", "updated_at"}),
    ):
        if not isinstance(record[field], list):
            raise ValueError("里程碑和产物应为数组")
        for item in record[field]:
            if not isinstance(item, dict) or set(item) != keys:
                raise ValueError("里程碑或产物字段不完整")
            if field == "milestones":
                clean_text(item["title"])
                clean_text(item["status"])
                valid_date(item["due"])
            else:
                clean_text(item["label"])
                clean_text(item["path_or_url"], location=True)
                valid_timestamp(item["updated_at"])
    valid_timestamp(record["updated_at"])
    return record


def valid_timestamp(value):
    try:
        datetime.fromisoformat(value)
    except (TypeError, ValueError):
        raise ValueError("更新时间应为 ISO 8601 格式") from None


def reminder_datetime(value):
    if isinstance(value, str):
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}", value):
            return datetime.combine(date.fromisoformat(value), time.min)
        if re.fullmatch(r"\d{4}-\d{2}-\d{2}[T ].+", value):
            try:
                parsed = datetime.fromisoformat(value[:-1] + "+00:00" if value.endswith("Z") else value)
                return parsed.astimezone().replace(tzinfo=None) if parsed.tzinfo else parsed
            except (ValueError, OverflowError):
                pass
    raise ValueError("提醒时间应为 ISO 日期或时间")


def project_path(root, project_id, *, create=False):
    project_id = safe_id(project_id)
    return checked_directory(root, "memory", "projects", create=create) / f"{project_id}.json"


@lru_cache(maxsize=512)
def _load_project_version(path, version):
    content, _ = read_record(path)
    return validate(json.loads(content), safe_id(path.stem))


def load_project(path):
    info = path.lstat()
    if not stat.S_ISREG(info.st_mode):
        raise ValueError("项目文件必须是普通文件")
    version = (info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns)
    return deepcopy(_load_project_version(path.absolute(), version))


def save_project(path, record):
    validate(record, path.stem)
    state_files.atomic_write_json(path, record)


def create_project(
    project_id,
    name,
    *,
    status,
    deadline=None,
    owner=None,
    stakeholders=(),
    workspace_paths=(),
    milestones=(),
    artifacts=(),
    blockers=(),
    next_action=None,
    root=ROOT,
):
    """Create a project with an explicitly supplied status."""
    path = project_path(root, project_id, create=True)
    record = dict(
        id=project_id,
        name=clean_text(name),
        status=status,
        deadline=deadline,
        owner=clean_text(owner, optional=True),
        stakeholders=text_list(stakeholders),
        workspace_paths=text_list(workspace_paths, location=True),
        milestones=list(milestones),
        artifacts=list(artifacts),
        blockers=text_list(blockers),
        next_action=clean_text(next_action, optional=True),
        updated_at=timestamp(),
    )
    with record_lock(path):
        if path.exists() or path.is_symlink():
            raise FileExistsError("项目已存在")
        save_project(path, record)
    return record


def show_project(project_id, *, root=ROOT):
    return load_project(project_path(root, project_id))


def load_projects_safe(root=ROOT, *, project_dir=None):
    """Return valid projects and per-file errors without exposing record content."""
    directory = checked_directory(root, "memory", "projects") if project_dir is None else Path(project_dir)
    projects, errors = [], []
    for path in sorted(directory.glob("*.json")):
        try:
            projects.append(load_project(path))
        except (OSError, ValueError, RecursionError) as exc:
            errors.append({"file": path.name, "error": type(exc).__name__})
    return projects, errors


def list_projects(root=ROOT, *, errors=None):
    projects, failures = load_projects_safe(root)
    if errors is not None:
        errors.extend(failures)
    return projects


def due_reminders(today=None, root=ROOT, *, errors=None):
    """Return unfinished projects whose preparation or explicit reminder time has arrived."""
    today = datetime.now() if today is None else today
    if isinstance(today, datetime):
        if today.tzinfo:
            today = today.astimezone().replace(tzinfo=None)
        now, day = today, today.date()
    else:
        now, day = datetime.combine(today, time.max), today
    due = []
    for project in list_projects(root, errors=errors):
        if project["status"] == "done":
            continue
        deadline = date.fromisoformat(project["deadline"]) if project["deadline"] else None
        explicit = project.get("next_remind_at")
        if explicit:
            reminder = reminder_datetime(explicit)
        elif deadline:
            lead = min(project.get("lead_days", 3), deadline.toordinal() - 1)
            reminder = datetime.combine(deadline - timedelta(days=lead), time.min)
        else:
            continue
        if reminder <= now or (deadline is not None and deadline < day):
            due.append({**project, "remind_date": reminder.date().isoformat()})
    return due


_UNSET = object()


def update_project(
    project_id,
    *,
    status=None,
    next_action=_UNSET,
    add_blocker=None,
    clear_blocker=None,
    add_artifact=None,
    deadline=_UNSET,
    lead_days=_UNSET,
    next_remind_at=_UNSET,
    root=ROOT,
):
    """Apply one atomic patch. Blocker actions accept a string or a list of strings."""
    path = project_path(root, project_id)
    added = text_list([add_blocker] if isinstance(add_blocker, str) else add_blocker or [])
    cleared = text_list([clear_blocker] if isinstance(clear_blocker, str) else clear_blocker or [])
    artifacts = [add_artifact] if isinstance(add_artifact, str) else add_artifact or []
    with record_lock(path):
        original = load_project(path)
        record = dict(original)
        if status is not None:
            record["status"] = valid_status(status)
        if next_action is not _UNSET:
            record["next_action"] = clean_text(next_action, optional=True)
        for key, value in (("deadline", deadline), ("lead_days", lead_days), ("next_remind_at", next_remind_at)):
            if value is not _UNSET:
                record[key] = value
        blockers = [item for item in record["blockers"] if item not in cleared]
        record["blockers"] = list(dict.fromkeys([*blockers, *added]))
        now = timestamp()
        by_label = {item["label"]: item for item in record["artifacts"]}
        for artifact in artifacts:
            if not isinstance(artifact, str):
                raise ValueError("产物应为 label=path_or_url")
            label, separator, value = artifact.partition("=")
            if not separator:
                raise ValueError("产物应为 label=path_or_url")
            label = clean_text(label)
            value = clean_text(value, location=True)
            if by_label.get(label, {}).get("path_or_url") != value:
                by_label[label] = dict(label=label, path_or_url=value, updated_at=now)
        record["artifacts"] = list(by_label.values())
        if record == original:
            # Validate even if a supplied boolean compares equal to a stored integer.
            validate(record, path.stem)
            return original
        record["updated_at"] = now
        save_project(path, record)
    return record


def delete_project(project_id, *, root=ROOT):
    """Delete an existing project through the Python API."""
    path = project_path(root, project_id)
    with record_lock(path):
        record = load_project(path)
        path.unlink()
        state_files.fsync_directory(path.parent)
    return record


def one_line(value):
    return " ".join(value.split())


def dashboard(root=ROOT, *, public=False):
    projects = list_projects(root)
    counts = " · ".join(f"{status} {sum(record['status'] == status for record in projects)}" for status in STATUSES)
    header = f"项目看板 · {len(projects)} 个项目\n{counts}"
    if public:
        return header
    lines = [header]
    for project in sorted(
        projects, key=lambda item: (item["status"] == "done", item["deadline"] or "9999", item["id"])
    ):
        name = one_line(project["name"])
        due = project["deadline"] or "未登记截止日期"
        action = one_line(project["next_action"] or "待补充下一步")
        blockers = "、".join(map(one_line, project["blockers"]))
        line = f"- {name} [{project['status']}] · {due} · {action}"
        lines.append(f"{line} · 卡点 {blockers}" if blockers else line)
    return "\n".join(lines)


def main():
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--root", type=Path, default=ROOT)
    commands = parser.add_subparsers(dest="command", required=True)
    listing = commands.add_parser("list")
    listing.add_argument("--json", action="store_true")
    show = commands.add_parser("show")
    show.add_argument("id")
    update = commands.add_parser("update")
    update.add_argument("id")
    update.add_argument("--status", choices=STATUSES)
    update.add_argument("--next-action", default=_UNSET)
    update.add_argument("--deadline", default=_UNSET)
    update.add_argument("--lead-days", type=int, default=_UNSET)
    update.add_argument("--next-remind-at", default=_UNSET)
    update.add_argument("--add-blocker", action="append")
    update.add_argument("--clear-blocker", action="append")
    update.add_argument("--add-artifact", action="append")
    board = commands.add_parser("dashboard")
    board.add_argument("--public", action="store_true")
    args = parser.parse_args()
    try:
        if args.command == "dashboard":
            print(dashboard(args.root, public=args.public))
            return
        if args.command == "list":
            result = list_projects(args.root)
            if not args.json:
                for record in result:
                    print(f"{record['id']}\t{record['status']}\t{one_line(record['name'])}")
                return
        elif args.command == "show":
            result = show_project(args.id, root=args.root)
        else:
            result = update_project(
                args.id,
                status=args.status,
                next_action=args.next_action,
                add_blocker=args.add_blocker,
                clear_blocker=args.clear_blocker,
                add_artifact=args.add_artifact,
                deadline=args.deadline,
                lead_days=args.lead_days,
                next_remind_at=args.next_remind_at,
                root=args.root,
            )
        print(json.dumps(result, ensure_ascii=False, indent=2))
    except (OSError, ValueError) as exc:
        message = str(exc) if isinstance(exc, ValueError) else "无法读取或写入项目记录"
        parser.exit(2, f"{message}\n")


if __name__ == "__main__":
    main()
