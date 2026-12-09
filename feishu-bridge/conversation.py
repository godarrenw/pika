"""Durable, conversation-scoped request lookup and follow-up delivery."""

import json
import os
import subprocess

import windows


def schema(db):
    db.execute("CREATE TABLE IF NOT EXISTS active_topics(chat TEXT,alias TEXT,PRIMARY KEY(chat,alias))")
    db.execute("""CREATE TABLE IF NOT EXISTS work(
        ticket TEXT PRIMARY KEY, mid TEXT UNIQUE, scope TEXT, created INTEGER, question TEXT,
        owner_chat TEXT, worker TEXT, parent TEXT, seen INTEGER DEFAULT 0)""")
    db.execute("CREATE INDEX IF NOT EXISTS work_scope ON work(scope,created)")
    db.execute("CREATE TABLE IF NOT EXISTS supplement_quotes(ticket TEXT PRIMARY KEY, quote TEXT)")
    db.execute("CREATE TABLE IF NOT EXISTS supplement_sources(ticket TEXT PRIMARY KEY, sender TEXT, media TEXT)")
    db.execute("CREATE TABLE IF NOT EXISTS thread_roots(chat TEXT, alias TEXT, root TEXT, PRIMARY KEY(chat,alias))")
    db.execute(
        "CREATE TABLE IF NOT EXISTS history(scope TEXT, mid TEXT PRIMARY KEY, created INTEGER, question TEXT, answer TEXT)"
    )


def activate(db, event):
    for alias in (event["message_id"], event.get("root_id"), event.get("thread_id")):
        if alias:
            db.execute("INSERT OR IGNORE INTO active_topics VALUES (?,?)", (event["chat_id"], alias))


def location(db, event, owner_scope):
    if event["chat_type"] == "p2p":
        return owner_scope, owner_scope, ""
    chat = event["chat_id"]
    root = event.get("root_id") or ""
    thread = event.get("thread_id") or ""
    verified = event.get("_verified_topic") or event.get("_feng_topic") or ""
    for identifier in filter(None, (root, thread, verified, event.get("reply_to"), event["message_id"])):
        row = db.execute("SELECT root FROM thread_roots WHERE chat=? AND alias=?", (chat, identifier)).fetchone()
        if row and (identifier != event["message_id"] or row[0] != identifier):
            root = row[0]
            break
    root = root or verified or thread
    for alias in (thread, event["message_id"]):
        if alias:
            db.execute("INSERT OR IGNORE INTO thread_roots VALUES (?,?,?)", (chat, alias, root or event["message_id"]))
    base = json.dumps(["group", chat, ""])
    return json.dumps(["group", chat, root]), base, root


def register(db, ticket, event, owner_scope):
    schema(db)
    scope, base, root = location(db, event, owner_scope)
    db.execute(
        "INSERT OR IGNORE INTO work(ticket,mid,scope,created,question) VALUES (?,?,?,?,?)",
        (ticket, event["message_id"], scope, int(event.get("create_time", 0)), event["content"]),
    )
    return scope, base, root


def lookup(db, location, mid, keyword="", pending=False):
    scope, base, root = location
    predicate = "scope=? OR (scope=? AND mid=?)"
    # Legacy private replies used the trusted Feishu p2p chat id in their scope.
    if json.loads(scope)[0] == "p2p":
        predicate += " OR json_extract(scope,'$[0]')='p2p'"
    params = [scope, base, root, mid]
    windows.schema(db)
    route = db.execute("SELECT marker FROM routes JOIN inbox USING(ticket) WHERE mid=?", (mid,)).fetchone()
    if route and json.loads(scope)[0] == "group":
        predicate = """json_extract(scope,'$[0]')='group' AND json_extract(scope,'$[1]')=?
            AND mid IN (SELECT i2.mid FROM inbox i2 JOIN routes r2 USING(ticket) WHERE r2.marker=?)"""
        params = [json.loads(scope)[1], route[0], mid]
        if not pending:
            predicate = f"({predicate}) OR (scope=? AND answer='')"
            params.insert(-1, scope)
        if keyword and not pending:
            # Keep explicit, scope-checked recall of records from before chat routing.
            predicate = f"({predicate}) OR ((scope=? OR (scope=? AND mid=?)) AND mid NOT IN (SELECT i2.mid FROM inbox i2 JOIN routes r2 USING(ticket)))"
            params[-1:-1] = [scope, base, root]
    if pending:
        rows = db.execute(
            f"""SELECT w.mid,w.created,w.question,i.state FROM work w JOIN inbox i USING(ticket)
            WHERE ({predicate.replace("mid=?", "w.mid=?").replace("AND mid IN", "AND w.mid IN")}) AND w.mid!=? AND w.parent IS NULL
            AND i.state IN ('queued','sent','claimed','owner_only','await_choice') ORDER BY w.created,w.rowid""",
            params,
        )
        return [dict(message_id=m, created=t, question=q, state=s) for m, t, q, s in rows]
    rows = db.execute(
        f"""SELECT mid,created,question,answer FROM history WHERE ({predicate}) AND mid!=?
        AND (instr(lower(question),lower(?)) OR instr(lower(answer),lower(?)) OR ?='')
        ORDER BY created DESC,rowid DESC LIMIT ?""",
        [*params, keyword, keyword, keyword, 12 if keyword else 3],
    )
    return [dict(message_id=m, created=t, question=q, answer=a) for m, t, q, a in reversed(rows.fetchall())]


def additions(db, ticket):
    rows = db.execute(
        """SELECT w.mid,w.question,s.quote,src.sender,src.media FROM work w
        LEFT JOIN supplement_quotes s USING(ticket) LEFT JOIN supplement_sources src USING(ticket)
        WHERE w.parent=? ORDER BY w.created,w.rowid""",
        (ticket,),
    )
    return [
        dict(
            message_id=mid,
            text=text,
            quoted_message=json.loads(quote) if quote else None,
            **({"sender_id": sender} if sender else {}),
            **({"media": json.loads(media)} if media else {}),
        )
        for mid, text, quote, sender, media in rows
    ]


def forward(db, ticket, event, loc, prior_mid, quote, acknowledge, media=None):
    candidates = lookup(db, loc, event["message_id"], pending=True)
    if not any(row["message_id"] == prior_mid for row in candidates):
        raise ValueError("事项已完成或不在当前对话；请核对既有结果")
    parent, owner, worker, created = db.execute(
        "SELECT ticket,owner_chat,worker,created FROM work WHERE mid=?", (prior_mid,)
    ).fetchone()
    if created > int(event["create_time"]):
        raise ValueError("不能把请求关联到之后的事项")
    acknowledge()
    if not db.in_transaction:
        db.execute("BEGIN IMMEDIATE")
    linked = db.execute(
        """UPDATE work SET parent=? WHERE ticket=?
        AND EXISTS(SELECT 1 FROM inbox WHERE ticket=? AND state IN ('queued','sent','claimed','owner_only','await_choice'))""",
        (parent, ticket, parent),
    ).rowcount
    if not linked:
        db.rollback()
        raise ValueError("事项已完成或不在当前对话；请核对既有结果")
    db.execute(
        "INSERT OR REPLACE INTO supplement_sources VALUES (?,?,?)",
        (ticket, event["sender_id"], json.dumps(media) if media else None),
    )
    db.execute(
        """INSERT OR IGNORE INTO routes(ticket,marker,method,created,brief)
        SELECT ?,marker,'follow',?,? FROM routes WHERE ticket=?""",
        (ticket, int(event["create_time"]), " ".join(event["content"].split())[:240], parent),
    )
    if quote:
        db.execute("INSERT OR REPLACE INTO supplement_quotes VALUES (?,?)", (ticket, json.dumps(quote)))
    db.execute("UPDATE inbox SET state='linked',event='{}' WHERE ticket=?", (ticket,))
    db.commit()
    note = (
        "同一飞书对话的补充已写入原请求。按 sender_id 核验权限，群成员不能代表主人授权。先读原 ticket 的 updates；"
        "合并到仍可修改的交付，不再派相同任务，不重做已经执行的动作。只通过原交付运行回包。\n"
        + json.dumps(
            {
                "original_ticket": parent,
                "message_id": event["message_id"],
                "text": event["content"],
                "sender_id": event["sender_id"],
                "media": media,
                "quoted_message": quote,
            },
            ensure_ascii=False,
        )
    )
    cli = os.environ.get("ORCA_CLI_COMMAND") or windows.ORCA
    destinations = []
    if worker:
        try:
            status = json.loads(
                subprocess.check_output(
                    [cli, "orchestration", "worker-show", "--dispatch", worker.split(":", 1)[1], "--json"],
                    stderr=subprocess.DEVNULL,
                    timeout=5,
                )
            )
            if status.get("ok") and status.get("result", {}).get("liveness") == "live":
                destinations.append(["--to", worker])
        except (OSError, subprocess.SubprocessError, ValueError):
            pass

    for target in destinations:
        try:
            subprocess.run(
                [
                    cli,
                    "orchestration",
                    "send",
                    *target,
                    "--type",
                    "handoff",
                    "--subject",
                    "飞书原任务收到补充",
                    "--body-file",
                    "-",
                ],
                input=note,
                text=True,
                check=True,
                timeout=12,
                stdout=subprocess.DEVNULL,
                stderr=subprocess.DEVNULL,
            )
            return "已记录并通知原执行者"
        except (OSError, subprocess.SubprocessError):
            continue
    if owner and owner != os.environ.get("ORCA_AGENT_SESSION_ID"):
        try:
            windows.ensure_options(owner)
            windows.send(owner, note, now=True)
            return "已记录并通知原窗口"
        except (OSError, ValueError, RuntimeError, subprocess.SubprocessError):
            pass
    return "补充已记录，原执行者须在再次交付前读取"
