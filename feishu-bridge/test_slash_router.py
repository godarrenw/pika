import io
import json
from pathlib import Path
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch
from unicodedata import east_asian_width

sys.path.insert(0, str(Path(__file__).resolve().parent))
import control_cards as cards
import slash_router as router


def nodes(value):
    if isinstance(value, dict):
        yield value
        for child in value.values():
            yield from nodes(child)
    elif isinstance(value, list):
        for child in value:
            yield from nodes(child)


def tagged(card, tag):
    return [node for node in nodes(card) if node.get("tag") == tag]


class RouterTests(unittest.TestCase):
    def test_every_command_and_access(self):
        cases = {
            "panel": "",
            "help": "",
            "status": "",
            "topics": "",
            "new": "",
            "stop": "",
            "retry": "",
            "model": "neon",
            "reasoning": "low",
            "resume": "上周",
            "title": "实验 二",
            "watch": "盯同事回周四中午",
            "focus": "2h",
            "catchup": "",
            "memory": "删 旧偏好",
            "footer": "off",
            "restart": "all",
        }
        self.assertEqual(set(cases), set(router.COMMAND_REGISTRY))
        for command, arg in cases.items():
            with self.subTest(command=command):
                intent = router.parse_slash_command(f"/{command} {arg}")
                self.assertEqual((intent.command, intent.argument), (command, arg))
                self.assertEqual(intent.needs_picker, command in ("panel", "help"))
                self.assertTrue(intent.allowed(sender_is_owner=True))
                self.assertFalse(intent.allowed(sender_is_owner=False))
                self.assertFalse(
                    router.parse_slash_command(f"/{command} {arg}", sender_is_owner=False).allowed(
                        sender_is_owner=False
                    )
                )

    def test_aliases_compact_efforts_and_typos_are_local(self):
        guess = Mock()
        for text, command, argument in (
            ("/m hylo", "model", "hydrogen low"),
            ("/model h m", "model", "hydrogen medium"),
            ("/model hydorgen", "model", "hydrogen"),
            ("/model ochestrator\tmed", "model", "orchestrator-neon medium"),
            ("/model noen", "model", "neon"),
            ("/model oc xh", "model", "orchestrator-carbon xhigh"),
            ("/hy hi", "model", "hydrogen high"),
            ("/onmed", "model", "orchestrator-neon medium"),
            ("/orch", "model", "orchestrator-neon"),
            ("/s", "model", "sol"),
            ("/bp hi", "model", "orchestrator-neon high"),
            ("/编排碳", "model", "orchestrator-carbon"),
            ("/hydorgen", "model", "hydrogen"),
            ("/xh", "reasoning", "xhigh"),
            ("/r xh", "reasoning", "xhigh"),
            ("/reasoning l", "reasoning", "low"),
        ):
            with self.subTest(text=text):
                intent = router.parse_slash_command(text, llm_guess_fn=guess, sender_is_owner=True)
                self.assertEqual((intent.command, intent.argument), (command, argument))
                self.assertFalse(intent.allowed(sender_is_owner=False))
                self.assertTrue(router.is_control(text))
                self.assertEqual(
                    router.parse_slash_command(text, llm_guess_fn=guess, sender_is_owner=False).argument, ""
                )
        guess.assert_not_called()

    def test_picker_routes_and_fallbacks(self):
        for command in ("model", "reasoning", "resume", "title", "watch", "focus", "memory", "footer", "restart"):
            intent = router.parse_slash_command("/" + command)
            self.assertTrue(intent.needs_picker)
            self.assertEqual(cards.build_command_picker_card(intent)["schema"], "2.0")
        for command in ("retry", "model", "reasoning", "focus", "memory", "watch", "footer", "restart", "stop"):
            intent = router.parse_slash_command("/" + command + " ???", llm_guess_fn=lambda *_: None)
            self.assertTrue(intent.needs_picker)
        self.assertEqual(router.parse_slash_command("/retry SOL").argument, "sol")

    def test_inline_boundaries(self):
        for model in router.MODELS:
            for effort in router.EFFORTS:
                parsed = router.parse_inline_directives(f" /{model} /{effort}  正文\n/Users/file")
                self.assertEqual(parsed, router.InlineDirective(model, effort, "正文\n/Users/file"))
        for text in ("/Users/foo", "/high/todo", "https://host/sol", "/sol.md", "/medium", "看 /neon 文档"):
            self.assertEqual(router.parse_inline_directives(text), router.InlineDirective(None, None, text))
            self.assertIsNone(router.parse_slash_command(text))
        for text in ("/hy/lo review", "/Users/sol report", "/orch.md notes", "/h/README", "https://host/hy"):
            self.assertFalse(router.is_control(text))
        for slash, alias, effort in (
            ("hy lo", "hydrogen", "low"),
            ("hy hi", "hydrogen", "high"),
            ("on", "orchestrator-neon", None),
            ("or", "orchestrator-neon", None),
            ("orchxh", "orchestrator-neon", "xhigh"),
            ("ne hi", "neon", "high"),
            ("cb", "carbon", None),
            ("sol med", "sol", "medium"),
            ("as", "astra", None),
            ("oc", "orchestrator-carbon", None),
        ):
            text = f"/{slash} /Users/test/file.md"
            self.assertTrue(router.is_control(text))
            self.assertIsNone(router.parse_slash_command(text))
            self.assertEqual(
                router.parse_inline_directives(text), router.InlineDirective(alias, effort, "/Users/test/file.md")
            )

    def test_skills(self):
        intent = router.parse_slash_command("/paper-search 查资料", skill_names=["paper-search"])
        self.assertEqual((intent.is_skill, intent.owner_only, intent.argument), (True, True, "查资料"))
        self.assertFalse(router.parse_slash_command("/help", skill_names=["help"]).is_skill)
        self.assertIsNone(router.parse_slash_command("/uninstalled"))

    def test_normalization_and_guesses(self):
        mock = Mock(return_value={"value": "astra", "confidence": 0.9})
        denied = router.parse_slash_command("/model 换个最强的", llm_guess_fn=mock, sender_is_owner=False)
        self.assertFalse(denied.allowed(sender_is_owner=False))
        for arg, value in [
            ("/model gemini-4-neon", "neon"),
            ("/focus 开会一个半小时", "90m"),
            ("/focus 2 小时", "2h"),
            ("/watch 盯同事回周四中午", "盯同事回周四中午"),
        ]:
            self.assertEqual(router.parse_slash_command(arg, llm_guess_fn=mock).argument, value)
        mock.assert_not_called()
        intent = router.parse_slash_command("/model 换个最强的", llm_guess_fn=mock)
        mock.assert_called_once_with("model", "换个最强的")
        self.assertEqual((intent.argument, intent.needs_picker, intent.echo), ("astra", False, "/model astra"))
        mock.return_value = {"value": "astra", "confidence": 0.5}
        intent = router.parse_slash_command("/model 强一点", llm_guess_fn=mock)
        self.assertEqual(intent.card_type, "confirm")
        confirm = tagged(cards.build_command_picker_card(intent), "button")[0]["behaviors"][0]["value"]
        self.assertEqual(confirm["argument"], "astra")
        for bad in (
            None,
            [],
            {"value": "hacked", "confidence": 1},
            {"value": "astra", "confidence": True},
            {"value": "astra", "confidence": float("nan")},
        ):
            mock.return_value = bad
            self.assertEqual(router.parse_slash_command("/model 强", llm_guess_fn=mock).card_type, "model_picker")
        mock.side_effect = TimeoutError()
        self.assertTrue(router.parse_slash_command("/focus 开个会", llm_guess_fn=mock).needs_picker)

    def test_default_flash_transport(self):
        response = {"choices": [{"message": {"content": '{"value":"90m","confidence":0.96}'}}]}
        with patch("windows.credential", return_value="test") as key, patch("urllib.request.build_opener") as opener:
            opener.return_value.open.return_value = io.BytesIO(json.dumps(response).encode())
            intent = router.parse_slash_command("/focus 等我组会结束")
            request = opener.return_value.open.call_args.args[0]
            self.assertEqual(request.full_url, "http://127.0.0.1:3425/v1/chat/completions")
            self.assertEqual(json.loads(request.data)["model"], "deepseek/deepseek-flash")
            self.assertEqual(opener.call_args.args[0].proxies, {})
            self.assertLessEqual(opener.return_value.open.call_args.kwargs["timeout"], 2)
            key.assert_not_called()
            self.assertEqual(intent.argument, "90m")

    def test_reaction_scope(self):
        for aliases, action, needs_bot in [
            (("Pin", "PIN", "PUSH_PIN"), "archive_memory", False),
            (("OnIt", "EYES", "LOOK"), "watch_reply", False),
            (("REPEAT", "REFRESH", "COUNTERCLOCKWISE"), "retry_stronger", True),
            (("ThumbsDown", "THUMBS_DOWN"), "rewrite_gemini_style", True),
        ]:
            for alias in aliases:
                for owner in (True, False):
                    for bot in (True, False):
                        for draft in (True, False):
                            allowed = owner and (bot or not needs_bot or (draft and action == "rewrite_gemini_style"))
                            self.assertEqual(
                                router.route_reaction_command(
                                    alias, sender_is_owner=owner, target_is_bot=bot, is_draft_card=draft
                                ),
                                action if allowed else None,
                            )

    def test_menu_footer_and_scope_persistence(self):
        self.assertEqual(router.BOT_MENU_SCHEMA["event_type"], "application.bot.menu_v6")
        self.assertEqual(
            [router.route_bot_menu_event(item["event_key"]).command for item in router.BOT_MENU_SCHEMA["items"]],
            ["panel", "status", "memory"],
        )
        self.assertIsNone(router.route_bot_menu_event("pika_restart"))
        menu_payload = router.build_bot_menu_payload("ou_owner")
        self.assertEqual(menu_payload["user_id"], "ou_owner")
        menu_items = menu_payload["bot_menu"]["bot_menu_items"]
        self.assertEqual(len(menu_items), 3)
        for item in menu_items:
            self.assertIn("zh_cn", item["i18n_name"])
            self.assertIn("en_us", item["i18n_name"])
            self.assertEqual(item["behaviors"][0]["type"], "event_key")
            self.assertTrue(item["behaviors"][0]["is_primary"])
        with self.assertRaises(ValueError):
            router.build_bot_menu_payload("")
        self.assertEqual(router.format_runtime_footer("Gemini 4 Hydrogen", 5.83), "Gemini 4 Hydrogen · 5.8s")
        self.assertEqual(router.format_runtime_footer("M", 10, enabled=False), "")
        with tempfile.TemporaryDirectory() as folder:
            path = Path(folder) / "prefs.sqlite"
            router.FooterPreferences(path).set_enabled("chat:1", False)
            prefs = router.FooterPreferences(path)
            self.assertFalse(prefs.enabled("chat:1"))
            self.assertTrue(prefs.enabled("owner:1"))


class CardTests(unittest.TestCase):
    def assert_card(self, card):
        packed = json.dumps(card, ensure_ascii=False, separators=(",", ":")).encode()
        self.assertEqual(json.loads(packed), card)
        self.assertLessEqual(len(packed), cards.MAX_CARD_BYTES)
        self.assertEqual(card["schema"], "2.0")
        self.assertEqual(card["config"], {"update_multi": True, "width_mode": "compact"})
        self.assertEqual(card["header"]["title"]["tag"], "plain_text")
        title = card["header"]["title"]["content"]
        self.assertLessEqual(len(title), 16)
        self.assertNotIn("\n", title)
        self.assertIsInstance(card["body"]["elements"], list)
        for row in tagged(card, "column_set"):
            self.assertEqual((row["flex_mode"], len(row["columns"])), ("bisect", 2))
            for column in row["columns"]:
                (button,) = column["elements"]
                self.assertEqual(column["tag"], "column")
                label = button["text"]["content"]
                self.assertRegex(label, r"^[\w ·]+$")
                self.assertLessEqual(sum(2 if east_asian_width(char) in ("W", "F") else 1 for char in label), 12)
        for button in tagged(card, "button"):
            self.assertEqual(button["text"]["tag"], "plain_text")
            self.assertEqual(button["width"], "fill")
            if "form_action_type" in button:
                self.assertTrue(button["name"])
                self.assertEqual(button["behaviors"], [{"type": "callback", "value": {"form": button["name"]}}])
            else:
                self.assertTrue(button["behaviors"][0]["value"]["action"])

    def test_panel_and_picker_actions(self):
        panel = cards.build_control_panel_card("进行中 2 项", False, "14:00")
        self.assert_card(panel)
        self.assertEqual(
            [btn["text"]["content"] for btn in tagged(panel, "button")],
            ["模型与档位", "停止运行中", "状态与盯单", "记忆与技能", "专注 2h", "开新话题", "底栏开关", "刷新面板"],
        )
        actions = [btn["behaviors"][0]["value"] for btn in tagged(panel, "button")]
        self.assertEqual(
            {value["command"] for value in actions},
            {"model", "stop", "new", "status", "focus", "memory", "footer", "panel"},
        )
        self.assertEqual(actions[-2]["argument"], "on")
        self.assertIn("当前无运行中任务", tagged(panel, "markdown")[0]["content"])
        for name in router.COMMAND_REGISTRY:
            intent = router.parse_slash_command("/" + name)
            if intent.needs_picker:
                self.assert_card(cards.build_command_picker_card(intent, topics=["旧话题"]))
        for picker, current in (
            (cards.build_model_picker_card("gemini-4-neon"), "neon medium"),
            (cards.build_reasoning_picker_card("high"), "high"),
        ):
            (selected,) = [btn for btn in tagged(picker, "button") if btn["type"] == "primary_filled"]
            self.assertEqual(selected["behaviors"][0]["value"]["argument"], current)

    def test_model_picker_ladder_preserves_effort_in_callbacks(self):
        picker = cards.build_model_picker_card()
        self.assertEqual([len(row["columns"]) for row in tagged(picker, "column_set")], [2, 2, 2, 2])
        buttons = tagged(picker, "button")
        self.assertEqual(
            [btn["text"]["content"] for btn in buttons],
            ["Hy · 低快", "Hy · 中默认", "Hy · 高", "Orch Neon", "Neon · 中", "Sol · 中", "Carbon · 高", "返回控制台"],
        )
        self.assertEqual(buttons[-1]["behaviors"][0]["value"]["command"], "panel")
        self.assertEqual(buttons[1]["type"], "primary_filled")
        for button, expected in zip(
            buttons,
            (
                "hydrogen low",
                "hydrogen medium",
                "hydrogen high",
                "orchestrator-neon medium",
                "neon medium",
                "sol medium",
                "carbon high",
            ),
        ):
            value = button["behaviors"][0]["value"]
            intent = router.parse_slash_command(f"/{value['command']} {value['argument']}")
            self.assertEqual(intent.argument, expected)

    def test_live_status_and_memory_cards_keep_compact_two_column_actions(self):
        status = cards.build_live_status_card(
            {
                "items": [("核对同步", "进行中")],
                "running": 1,
                "loops": {"waiting_reply": 2, "my_promise": 1, "summaries": ["等待测试结果"]},
                "inbox": {"count": 3, "titles": ["同步延迟"]},
                "bridge": "正常",
                "sentinel": "正常",
                "quotas": ["Codex · 7天 90%"],
            }
        )
        self.assert_card(status)
        self.assertEqual([button["text"]["content"] for button in tagged(status, "button")], ["刷新状态", "打开控制台"])
        self.assertEqual(status["header"]["template"], "green")
        self.assertIn("等待测试结果", json.dumps(status, ensure_ascii=False))
        memory = cards.build_memory_skills_card(["记忆" * 40], ["飞书历史查询"])
        self.assert_card(memory)
        self.assertEqual(len(tagged(memory, "column_set")), 2)
        self.assertEqual(
            [button["text"]["content"] for button in tagged(memory, "button")],
            ["最近10条记忆", "常用技能", "刷新索引", "返回控制台"],
        )
        body = tagged(memory, "markdown")[0]["content"]
        self.assertLessEqual(len(body.splitlines()[1].removeprefix("1. ")), 36)
        shortcuts = tagged(memory, "markdown")[1]["content"]
        for text in ("/hy hi", "/on", "/ne", "/m", "/focus 2h", "/watch ...", "/stop"):
            self.assertIn(text, shortcuts)
        self.assertEqual(tagged(memory, "markdown")[2]["text_size"], "notation")

    def test_stop_selector_keeps_task_names_in_body_and_tickets_on_numbered_buttons(self):
        tasks = [dict(ticket=str(index), title=f"核对第 {index} 份材料", where="教学群") for index in range(9)]
        for page in (0, 1):
            card = cards.build_stop_selector_card(tasks, page)
            self.assert_card(card)
            body = tagged(card, "markdown")[0]["content"]
            self.assertIn("点编号只停止对应任务", body)
            self.assertIn("教学群", body)
            for button in tagged(card, "button"):
                value = button["behaviors"][0]["value"]
                if value["action"] == "control_stop":
                    self.assertEqual(button["type"], "danger")
                    index = int(button["text"]["content"].removeprefix("停 ")) - 1
                    self.assertEqual(value["ticket"], tasks[index]["ticket"])

    def test_collapsed_progress(self):
        for finished in (False, True):
            card = cards.build_collapsible_progress_card(
                "任务", "摘要", ["读", "写"], finished=finished, body_markdown="答案", model_label="Sol", elapsed_sec=0
            )
            self.assert_card(card)
            (panel,) = tagged(card, "collapsible_panel")
            self.assertEqual(panel["expanded"], not finished)
            self.assertIn("2", panel["header"]["title"]["content"])
            self.assertEqual(panel["elements"][0]["content"], "读\n写")
            self.assertEqual(card["body"]["elements"][0]["content"], "答案")
            self.assertEqual(bool(tagged(card, "button")), not finished)
        self.assertFalse(tagged(cards.build_collapsible_progress_card("T", "", [], show_stop=False), "button"))

    def test_draft_actions_and_edit(self):
        text = "第一行\n<at id=all></at>"
        target = "一个需要放到副标题的很长的草稿收件人名称"
        for editing in (False, True):
            card = cards.build_editable_draft_card(
                "d", target, "```markdown\n## 摘要\n```", text, nonce="n", revision=2, editing=editing
            )
            self.assert_card(card)
            self.assertEqual(card["header"]["subtitle"]["content"], target)
            self.assertEqual(card["body"]["elements"][0]["content"], "**摘要**")
            buttons = tagged(card, "button")
            if editing:
                (form,) = tagged(card, "form")
                self.assertIn(form, card["body"]["elements"])
                self.assertEqual(tagged(form, "input")[0]["default_value"], text)
                self.assertEqual(buttons[0]["form_action_type"], "submit")
                self.assertEqual(buttons[0]["name"], "send_b355daed53e8c3671392bec1")
                old_card = cards.build_editable_draft_card("d", target, "", text, nonce="n", revision=1, editing=True)
                self.assertNotEqual(buttons[0]["name"], tagged(old_card, "button")[0]["name"])
                buttons = buttons[1:]
            else:
                self.assertEqual(len(buttons), 5)
                self.assertFalse(tagged(card, "form"))
                self.assertEqual(card["body"]["elements"][3], buttons[0])
            for button in buttons:
                value = button["behaviors"][0]["value"]
                self.assertEqual((value["card_id"], value["nonce"], value["revision"]), ("d", "n", 2))

    def test_approval_and_limits(self):
        card = cards.build_high_risk_approval_card("id", "审批", "操作", "范围", nonce="nonce")
        self.assert_card(card)
        buttons = tagged(card, "button")
        self.assertEqual([button["type"] for button in buttons], ["primary_filled", "danger"])
        for button in buttons:
            self.assertEqual(button["behaviors"][0]["value"]["nonce"], "nonce")
        with self.assertRaises(ValueError):
            cards.build_high_risk_approval_card("id", "审批", "界" * 10000, "范围", nonce="nonce")
        long_draft = cards.build_editable_draft_card("d", "", "", "字" * 1001, nonce="n", editing=True)
        self.assertEqual(tagged(long_draft, "input")[0]["default_value"], "")
        self.assertIn("编辑框为空", str(long_draft))

    def test_group_panel_hides_dm_only_buttons(self):
        group_panel = cards.build_control_panel_card(scope="本群当前话题", owner_private=False)
        self.assert_card(group_panel)
        labels = [btn["text"]["content"] for btn in tagged(group_panel, "button")]
        self.assertEqual(labels, ["模型与档位", "停止运行中", "状态与盯单", "专注 2h", "底栏开关", "刷新面板"])
        self.assertNotIn("记忆与技能", labels)
        self.assertNotIn("开新话题", labels)
