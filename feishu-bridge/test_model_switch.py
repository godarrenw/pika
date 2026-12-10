import io
import json
import sqlite3
import threading
import unittest
from unittest.mock import Mock, call, patch

import conversation
import model_switch
import windows


OWNER = "ou_testowner"
NEON = "gemini-4-neon"
HYDROGEN = "gemini-4-hydrogen"
HYDROGEN_ROUTE = {"agent": "antigravity", "model": HYDROGEN, "effort": "medium"}
ORCHESTRATOR_NEON = "gemini-pro-orchestrator-neon"
ORCHESTRATOR_CARBON = "gemini-pro-orchestrator"
SOL = "group/6.2-sol-flash-fallback"
ASTRA = "group/6.2-astra-flash-fallback"
OWNER_SESSION = "owner-session"
WORKER_SESSION = "worker-session"
DISPATCH = "dispatch:ctx_original"
WORKSPACE = "repo::/workspace/project"
SCOPE = json.dumps(["group", "oc_room", "om_topic"])


def parse(text, **options):
    options.setdefault("allow_llm", False)
    return model_switch.parse_switch_request(text, sender_id=OWNER, **options)


def runtime(*, models=(NEON,), pages=(), current=None):
    history = iter(pages or ({"working": False, "fence": 7},))

    def respond(method, params):
        if method == "agentSession.options":
            return {
                "models": [model if isinstance(model, dict) else {"id": model} for model in models],
                "current": {"model": current} if current else {},
            }
        if method == "agentSession.history":
            return {"page": next(history)}
        raise AssertionError(method)

    return Mock(side_effect=respond)


def worker_show():
    # Structured workers expose an opaque terminal handle. The process incarnation
    # contains the actual session ID, and the worker row gives its original worktree.
    return Mock(
        return_value={
            "ok": True,
            "result": {
                "worker": {
                    "dispatchId": "ctx_original",
                    "agentTerminalHandle": "structworker_opaque",
                    "worktreeId": WORKSPACE,
                },
                "dispatch": {
                    "id": "ctx_original",
                    "processIncarnation": f"structured:{WORKER_SESSION}",
                    "hostScope": {"kind": "local"},
                },
                "observation": {"exactWorker": True, "status": "live"},
            },
        }
    )


class WorkerRouteTests(unittest.TestCase):
    def test_default_and_unknown_kinds_use_hydrogen(self):
        self.assertEqual(model_switch.resolve_worker_route(), HYDROGEN_ROUTE)
        for kind in ("default", "daily", "light", "medium", "subtask", "", None, "unknown"):
            for allow_fallback in (False, True):
                with self.subTest(kind=kind, allow_fallback=allow_fallback):
                    route = model_switch.resolve_worker_route(kind, allow_codex_fallback=allow_fallback)
                    self.assertEqual(route, HYDROGEN_ROUTE)
                    self.assertIsNot(route, model_switch.DEFAULT_ROUTE)

    def test_planning_and_deep_single_routes(self):
        for kind in ("planning", "multistep", "cross_module", "orchestrate", "  PLANNING  "):
            with self.subTest(kind=kind):
                self.assertEqual(
                    model_switch.resolve_worker_route(kind),
                    {"agent": "antigravity", "model": ORCHESTRATOR_NEON, "effort": "medium"},
                )
        self.assertEqual(
            model_switch.resolve_worker_route("deep_single"),
            {"agent": "antigravity", "model": NEON, "effort": "medium"},
        )

    def test_codex_fallback_requires_explicit_opt_in(self):
        for allow_fallback in (False, 1):
            self.assertEqual(
                model_switch.resolve_worker_route("codex_fallback", allow_codex_fallback=allow_fallback),
                HYDROGEN_ROUTE,
            )
        self.assertEqual(
            model_switch.resolve_worker_route(" Codex_Fallback ", allow_codex_fallback=True),
            {"agent": "codex", "model": SOL, "effort": "medium"},
        )

    def test_explicit_target_overrides_saved_preference(self):
        explicit = {"agent": "codex", "model": ASTRA, "effort": "high", "fastMode": True}
        saved = {"agent": "antigravity", "model": NEON, "effort": "low"}
        self.assertEqual(
            model_switch.resolve_worker_route("daily", explicit_target=explicit, saved_preference=saved),
            {"agent": "codex", "model": ASTRA, "effort": "high"},
        )
        self.assertTrue(explicit["fastMode"])
        self.assertEqual(
            model_switch.resolve_worker_route("daily", explicit_target={"agent": "codex", "model": SOL}),
            {"agent": "codex", "model": SOL, "effort": "medium"},
        )

    def test_saved_preference_overrides_task_routing(self):
        saved = {"agent": "antigravity", "model": NEON, "effort": None, "serviceTier": "fast"}
        self.assertEqual(
            model_switch.resolve_worker_route("codex_fallback", saved_preference=saved, allow_codex_fallback=True),
            {"agent": "antigravity", "model": NEON, "effort": "medium"},
        )
        self.assertIsNone(saved["effort"])

    def test_invalid_targets_cannot_override_defaults_or_valid_preference(self):
        saved = {"agent": "antigravity", "model": NEON, "effort": "low"}
        for invalid in (
            "codex",
            {},
            {"agent": "codex", "model": ""},
            {"model": ASTRA},
            {"agent": "antigravity", "model": SOL},
            {"agent": "codex", "model": "unknown"},
            {"agent": "codex", "model": ASTRA, "effort": "fast"},
            {"agent": "codex", "model": ASTRA, "effort": []},
        ):
            with self.subTest(invalid=repr(invalid)):
                self.assertEqual(
                    model_switch.resolve_worker_route("daily", explicit_target=invalid, saved_preference=invalid),
                    HYDROGEN_ROUTE,
                )
                self.assertEqual(
                    model_switch.resolve_worker_route("daily", explicit_target=invalid, saved_preference=saved), saved
                )


class ParseTests(unittest.TestCase):
    def test_short_models_efforts_and_typos_are_local(self):
        classifier = Mock()
        for aliases, model_id in (
            (("hy", "h", "氢", "hydorgen"), HYDROGEN),
            (
                ("on", "or", "orch", "oneon", "编排", "编排neon", "ochestrator", "orchestator", "orchestrator-neon"),
                ORCHESTRATOR_NEON,
            ),
            (("oc", "ocarb", "编排carbon", "orchestrator-carbon"), ORCHESTRATOR_CARBON),
            (("ne", "neon", "氖", "noen"), NEON),
            (("cb", "carb", "碳", "crabon"), "gemini-4-carbon"),
            (("sol", "s"), SOL),
            (("as", "astra", "atrsa"), ASTRA),
        ):
            for alias in aliases:
                for suffix, effort in ((" lo", "low"), ("med", "medium"), (" hi", "high"), ("xh", "xhigh")):
                    with self.subTest(alias=alias, suffix=suffix):
                        result = parse(f"切换到 {alias}{suffix}", allow_llm=True, intent_classifier=classifier)
                        self.assertEqual((result["model"], result["effort"]), (model_id, effort))
        for alias, effort in (
            ("l", "low"),
            ("低", "low"),
            ("m", "medium"),
            ("中", "medium"),
            ("高", "high"),
            ("max", "xhigh"),
            ("极高", "xhigh"),
        ):
            self.assertEqual(parse(f"切到 {alias}")["effort"], effort)
        self.assertEqual(parse("换 orchestrator-neon")["label"], "Orchestrator (Neon)")
        self.assertEqual(parse("换 orchestrator-carbon")["label"], "Orchestrator (Carbon)")
        for text in ("h and s are variables", "分析 h/s/m/l 的读法", "用 JSON 跑", "换 next month", "换 hello"):
            self.assertIsNone(parse(text, allow_llm=True, intent_classifier=classifier))
        classifier.assert_not_called()
        for text in ("调低风险", "调高价格", "换中号纸箱", "换氢燃料", "改用编排算法"):
            self.assertIsNone(parse(text))

    def test_colloquial_aliases_and_scope_use_only_the_fast_path(self):
        classifier = Mock()
        for text, expected in (
            (
                "切换 gemini 的 hy 模型，用 orca computer use 完成配置",
                (HYDROGEN, "conversation", "用 orca computer use 完成配置"),
            ),
            ("本轮用 Geminineon 模型，跑测试", (NEON, "task", "跑测试")),
            ("以后默认换 Claude 的 sonnet", ("claude-sonnet-5-5", "conversation", "")),
            ("单次换 Codex 的 astra", (ASTRA, "task", "")),
        ):
            with self.subTest(text=text):
                parsed = parse(text, allow_llm=True, intent_classifier=classifier)
                self.assertEqual((parsed["model"], parsed["scope"], parsed["remainder"]), expected)
        classifier.assert_not_called()

    def test_fallback_requires_owner_cue_and_unmasked_text(self):
        classifier = Mock()
        for message in (
            "请把报告里的表格对齐",
            "请把 mythology 和 resolution 两列对齐",
            "示例：「换 Neon」",
            "示例\n> 换 Neon\n```\n切换 Codex\n```",
            "看 https://example.org/switch/neon",
        ):
            with self.subTest(message=message):
                self.assertIsNone(
                    model_switch.parse_switch_request(message, sender_id=OWNER, intent_classifier=classifier)
                )
        self.assertIsNone(
            model_switch.parse_switch_request("帮我换个最强的 gemini", sender_id="guest", intent_classifier=classifier)
        )
        self.assertIsNone(parse("帮我换个最强的 gemini", intent_classifier=classifier))
        classifier.assert_not_called()

    def test_fallback_creates_owner_request_and_preserves_business_fragments(self):
        message = "这个太难了，帮我换个最强的 gemini 跑一下“样例”"
        classifier = Mock(
            return_value={
                "is_switch": True,
                "model": "neon",
                "effort": None,
                "mode": None,
                "scope": "task",
                "remainder": "跑一下〔片段1〕",
            }
        )
        result = model_switch.parse_switch_request(
            message, sender_id=OWNER, intent_classifier=classifier, default_mode="after_turn"
        )
        classifier.assert_called_once_with("这个太难了，帮我换个最强的 gemini 跑一下〔片段1〕")
        self.assertIsInstance(result, model_switch._OwnerRequest)
        self.assertEqual(
            result,
            dict(
                agent="antigravity",
                model=NEON,
                effort=None,
                mode="after_turn",
                scope="task",
                pure_switch=False,
                remainder="跑一下“样例”",
                label="Gemini 4 Neon",
            ),
        )
        classifier.return_value.update(model=None, effort="high", mode="interrupt", remainder="")
        result = model_switch.parse_switch_request(message, sender_id=OWNER, intent_classifier=classifier)
        self.assertEqual(
            (result["model"], result["agent"], result["effort"], result["mode"], result["pure_switch"]),
            (None, None, "high", "interrupt", True),
        )

    def test_quoted_and_url_fragments_are_restored_in_task_remainder(self):
        message = "换个最强的 gemini，把〔片段1〕写进“说明”，再用 https://example.org/a 跑一下"
        classifier = Mock(
            return_value={
                "is_switch": True,
                "model": "neon",
                "effort": None,
                "mode": None,
                "scope": "task",
                "remainder": "把〔片段1〕写进〔片段2〕，再用 〔片段3〕 跑一下",
            }
        )
        result = model_switch.parse_switch_request(message, sender_id=OWNER, intent_classifier=classifier)
        self.assertEqual(result["remainder"], "把〔片段1〕写进“说明”，再用 https://example.org/a 跑一下")

    def test_fallback_rejects_invalid_fields_and_timeouts(self):
        valid = {"is_switch": True, "model": "neon", "effort": None, "mode": None, "scope": "task", "remainder": ""}

        def classify(classifier):
            return parse("这个太难了，帮我换个最强的 gemini 跑一下", allow_llm=True, intent_classifier=classifier)

        for changes in (
            {"model": "gemini-4-neon"},
            {"model": []},
            {"model": None},
            {"effort": "ultra"},
            {"mode": "force"},
            {"scope": None},
            {"remainder": []},
            {"is_switch": False},
            {"is_switch": 1},
            {"extra": True},
            {"remainder": "〔片段1〕"},
        ):
            with self.subTest(changes=changes):
                self.assertIsNone(classify(Mock(return_value=dict(valid, **changes))))
        self.assertIsNone(classify(Mock(return_value={"is_switch": True})))
        self.assertIsNone(classify(Mock(side_effect=TimeoutError)))

    def test_fallback_rejects_rewritten_remainder_and_returns_original_span(self):
        message = "帮我换个最强的 gemini，先  跑一下“样例”"
        classifier = Mock(
            return_value={
                "is_switch": True,
                "model": "neon",
                "effort": None,
                "mode": None,
                "scope": "task",
                "remainder": "先 跑一下〔片段1〕",
            }
        )
        result = parse(message, allow_llm=True, intent_classifier=classifier)
        self.assertEqual(result["remainder"], "先  跑一下“样例”")
        for rewritten in ("把〔片段1〕部署到生产", "先跑一下〔片段1〕", "先 跑一下〔片段1〕，再发出去"):
            with self.subTest(rewritten=rewritten):
                classifier.return_value["remainder"] = rewritten
                self.assertIsNone(parse(message, allow_llm=True, intent_classifier=classifier))

    def test_reported_switches_skip_both_rules_and_classifier(self):
        classifier = Mock()
        for prefix in ("同事说", "他说", "她说", "老板说", "老师说", "有人说", "听说", "对方说", "刚才老师说"):
            with self.subTest(prefix=prefix):
                self.assertIsNone(parse(prefix + "，换 Neon", allow_llm=True, intent_classifier=classifier))
        classifier.assert_not_called()

    def test_url_query_does_not_hide_adjacent_question_punctuation(self):
        url = "https://example.invalid/doc?from=from_copylink"
        classifier = Mock()
        for terminal in ("？", "?"):
            with self.subTest(terminal=terminal):
                self.assertIsNone(parse(f"换 Neon {url}{terminal}", allow_llm=True, intent_classifier=classifier))
        target = parse(f"调用 neon 模型，这里有什么更新？{url}", allow_llm=True, intent_classifier=classifier)
        self.assertEqual((target["model"], target["remainder"]), (NEON, f"这里有什么更新？{url}"))
        classifier.assert_not_called()

    def test_default_classifier_uses_bounded_json_request_and_handles_errors(self):
        intent = {
            "is_switch": True,
            "model": "neon",
            "effort": None,
            "mode": None,
            "scope": "task",
            "remainder": "跑一下",
        }
        receipt = {"choices": [{"message": {"content": json.dumps(intent)}}]}
        with (
            patch("model_switch.windows.credential", return_value="mock-key") as key,
            patch("deepseek_client.urllib.request.build_opener") as build,
        ):
            opener = build.return_value
            opener.open.return_value = io.BytesIO(json.dumps(receipt).encode())
            text = "这个太难了，帮我换个最强的 gemini 跑一下"
            self.assertEqual(parse(text, allow_llm=True)["model"], NEON)
            request = opener.open.call_args.args[0]
            payload = json.loads(request.data)
            self.assertEqual(
                (payload["model"], payload["thinking"], payload["temperature"], payload["max_tokens"]),
                ("deepseek/deepseek-flash", {"type": "disabled"}, 0, 180),
            )
            self.assertEqual(payload["response_format"], {"type": "json_object"})
            self.assertEqual(request.full_url, "http://127.0.0.1:3425/v1/chat/completions")
            self.assertEqual(opener.open.call_args.kwargs["timeout"], 1.25)
            self.assertEqual(build.call_args.args[0].proxies, {})
            self.assertIsInstance(build.call_args.args[1], windows.NoRedirect)
            key.assert_not_called()
            opener.open.side_effect = [OSError, io.BytesIO(json.dumps(receipt).encode())]
            self.assertEqual(parse(text, allow_llm=True)["model"], NEON)
            request = opener.open.call_args.args[0]
            self.assertEqual(request.full_url, "https://api.deepseek.com/chat/completions")
            self.assertEqual(json.loads(request.data)["model"], "deepseek-flash")
            self.assertEqual(build.call_args.args[0].proxies, {"https": "http://127.0.0.1:6152"})
            opener.open.side_effect = OSError
            self.assertIsNone(parse(text, allow_llm=True))
            opener.open.side_effect = None
            opener.open.return_value = io.BytesIO(b"invalid JSON")
            self.assertIsNone(parse(text, allow_llm=True))
            opener.open.reset_mock()
            key.side_effect = ValueError
            self.assertIsNone(parse(text, allow_llm=True))
            opener.open.assert_called_once()

    def test_classifier_accepts_both_orchestrator_variants(self):
        classifier = Mock()
        for model, model_id in (("orchestrator-neon", ORCHESTRATOR_NEON), ("orchestrator-carbon", ORCHESTRATOR_CARBON)):
            classifier.return_value = dict(
                is_switch=True, model=model, effort="medium", mode=None, scope="task", remainder=""
            )
            result = parse("这次换个 Gemini 编排模型", allow_llm=True, intent_classifier=classifier)
            self.assertEqual(result["model"], model_id)

    def test_classifier_returns_when_transport_has_not_finished(self):
        release = threading.Event()
        started = threading.Event()
        finished = threading.Event()

        def transport(*args):
            started.set()
            release.wait()
            finished.set()

        with patch("model_switch._ask_switch_intent", side_effect=transport):
            try:
                self.assertIsNone(model_switch._classify_switch_intent("隐式切换", timeout=0.02))
                self.assertTrue(started.wait(1))
                self.assertFalse(finished.is_set())
            finally:
                release.set()
                self.assertTrue(finished.wait(1))

    def test_only_exact_owner_can_parse_or_execute(self):
        parsed = parse("换 Neon High")
        rpc = Mock()
        setter = Mock()
        db = Mock()
        for sender in (None, "", "ou_another", OWNER.upper(), " " + OWNER):
            with self.subTest(sender=sender):
                # The text can't even be inspected before the guard.
                self.assertIsNone(model_switch.parse_switch_request(object(), sender_id=sender))
                self.assertIsNone(
                    model_switch.apply_session_switch(
                        OWNER_SESSION,
                        parsed,
                        sender_id=sender,
                        runtime_call=rpc,
                        set_option_fn=setter,
                    )
                )
                self.assertIsNone(model_switch.switch_task_model(db, target=parsed, sender_id=sender))
        forged = json.loads(json.dumps(parsed))
        self.assertIsNone(model_switch.apply_session_switch(OWNER_SESSION, forged, runtime_call=rpc))
        self.assertIsNone(model_switch.switch_task_model(db, target=forged))
        self.assertEqual(db.mock_calls, [])
        rpc.assert_not_called()
        setter.assert_not_called()

    def test_models_and_efforts(self):
        cases = [
            ("换 Neon", "antigravity", NEON, None),
            ("切到 Gemini 4 Neon High", "antigravity", NEON, "high"),
            ("Pika：请把当前模型换成 Neon", "antigravity", NEON, None),
            ("用 neon xhigh 接着做", "antigravity", NEON, "xhigh"),
            ("改用 Hydrogen Medium", "antigravity", HYDROGEN, "medium"),
            ("切回hy", "antigravity", HYDROGEN, None),
            ("换 Carbon", "antigravity", "gemini-4-carbon", None),
            ("换 Claude Opus", "antigravity", "claude-opus-5-5", None),
            ("切换到 Claude Sonnet 5.5 Low", "antigravity", "claude-sonnet-5-5", "low"),
            ("改为 opus", "antigravity", "claude-opus-5-5", None),
            ("换 sonnet", "antigravity", "claude-sonnet-5-5", None),
            ("换 Codex", "codex", SOL, None),
            ("换 Codex Sol", "codex", SOL, None),
            ("切 sol", "codex", SOL, None),
            ("用 Codex Astra High 重做", "codex", ASTRA, "high"),
            ("用 astra 来跑", "codex", ASTRA, None),
            ("用 codex 跑", "codex", SOL, None),
            ("切高档", None, None, "high"),
            ("调高档", None, None, "high"),
            ("切中档", None, None, "medium"),
            ("切低档", None, None, "low"),
            ("切超高档", None, None, "xhigh"),
            ("切换到 Neon 高档", "antigravity", NEON, "high"),
            ("切 Neon（超高档）", "antigravity", NEON, "xhigh"),
        ]
        for text, agent, model, effort in cases:
            with self.subTest(text=text):
                result = parse(text)
                self.assertEqual((result["agent"], result["model"], result["effort"]), (agent, model, effort))
                self.assertTrue(result["pure_switch"])
                self.assertEqual(result["remainder"], "")
        self.assertEqual(parse("换 Neon High")["label"], "Gemini 4 Neon (High)")
        self.assertEqual(parse("用 Codex 跑测试")["remainder"], "跑测试")
        self.assertEqual(parse("切换到 Neon 高档，跑测试")["remainder"], "跑测试")

    def test_discussion_questions_and_unrelated_commands(self):
        samples = (
            "我们上次讨论了 Neon 和 Codex 的区别",
            "你现在是什么模型？",
            "用 Neon 比较模型",
            "你上次说换 Neon 也可以",
            "别换 Neon",
            "先不要切到 Neon",
            "换 Neon 会更快吗？",
            "换 Neon 和 Codex 的区别是什么",
            "换 Neon 是个什么操作",
            "切到 Neon 的按钮在哪",
            "换 Neon 可以显著提速",
            "切到 Neon 这个选项也提到了",
            "换 Neonex High",
            "换 Neon Ultra",
            "换 GPT-6",
            "别人说：换 Neon",
            "如果报告失败，就换 Neon",
            "如果失败就换 Neon",
            "换 Neon 要多久",
            "提示词示例是「换 Neon」",
        )
        classifier = Mock(
            return_value={
                "is_switch": False,
                "model": None,
                "effort": None,
                "mode": None,
                "scope": "conversation",
                "remainder": "",
            }
        )
        for text in samples:
            with self.subTest(text=text):
                self.assertIsNone(parse(text, allow_llm=True, intent_classifier=classifier))

    def test_quotes_code_and_questions_cannot_trigger_switch(self):
        for text in (
            "示例\n```md\n换 Neon\n```",
            "示例\n~~~~\n换 Neon\n~~~\n换 Codex\n~~~~",
            "示例\n```\n换 Neon",
            "> 示例，换 Neon\n  > 切超高档",
            "示例：“注意，换 Neon”",
            "示例：'注意，换 Neon'",
            '示例："注意，换 Neon"',
            "示例：「注意，换 Neon」",
            "示例：『注意，换 Neon』",
            "示例：`注意，换 Neon`",
            "立刻换 Neon，继续跑？",
            "切高档，跑测试需要多久?",
            "换 Neon，要多久。",
            "换 Neon 好不好",
            "切高档行不行",
            "换 Neon 怎么样",
            "用 Codex 跑测试可以吗",
            "换 Neon 要不要",
        ):
            with self.subTest(text=text):
                self.assertIsNone(parse(text))
        result = parse("> 示例：立刻换 Codex？\n```\n立刻换 Codex\n```\n等这轮结束再切 Neon")
        self.assertEqual((result["model"], result["mode"], result["remainder"]), (NEON, "after_turn", ""))
        self.assertEqual(parse("换 Neon，跑名为“case?”的测试")["remainder"], "跑名为“case?”的测试")

    def test_mode_and_remaining_task(self):
        target = parse("这个太复杂了，换 Neon High 重新来，把架构图重画一下", default_mode="after_turn")
        self.assertEqual(target["mode"], "interrupt")
        self.assertFalse(target["pure_switch"])
        self.assertEqual(target["remainder"], "把架构图重画一下")
        self.assertEqual(parse("用 Astra High 重做架构图")["remainder"], "重做架构图")
        self.assertEqual(parse("用 Astra 把架构图重做一遍")["remainder"], "把架构图重做一遍")
        self.assertEqual(parse("把图发给我，换 Neon")["remainder"], "把图发给我")
        self.assertEqual(parse("换 Neon", default_mode="after_turn")["mode"], "after_turn")
        self.assertEqual(parse("换 Neon，重新来", default_mode="after_turn")["mode"], "interrupt")
        self.assertEqual(parse("停掉当前任务，换 Neon", default_mode="after_turn")["mode"], "interrupt")
        self.assertTrue(parse("停掉当前任务，换 Neon")["pure_switch"])
        self.assertEqual(parse("等这轮结束再换 Neon")["mode"], "after_turn")
        self.assertEqual(parse("等这轮结束再换 Neon，重做架构图")["mode"], "after_turn")
        self.assertEqual(parse("立刻切回 Neon")["mode"], "interrupt")
        call_neon = parse(
            "调用 neon 模型，基于今天的讨论，我们这里有什么需要更新的吗？给我列出来"
            "https://example.test/wiki/test-page?from=from_copylink"
        )
        self.assertEqual(
            (call_neon["agent"], call_neon["model"], call_neon["pure_switch"]), ("antigravity", NEON, False)
        )
        self.assertEqual(
            call_neon["remainder"],
            "基于今天的讨论，我们这里有什么需要更新的吗？给我列出来"
            "https://example.test/wiki/test-page?from=from_copylink",
        )
        use_opus = parse("使用 opus 模型，帮我检查一下这里哪里不对？")
        self.assertEqual(
            (use_opus["agent"], use_opus["model"], use_opus["remainder"]),
            ("antigravity", "claude-opus-5-5", "帮我检查一下这里哪里不对"),
        )
        use_neon = parse("用 neon 模型，直接开始")
        self.assertEqual(
            (use_neon["agent"], use_neon["model"], use_neon["remainder"]), ("antigravity", NEON, "直接开始")
        )
        self.assertIsNone(parse("调用 neon 模型？"))
        self.assertIsNone(parse("调用 neon 模型，改完需要多久？"))


class SessionTests(unittest.TestCase):
    def test_idle_session_uses_official_setter_and_only_model_and_effort(self):
        rpc = runtime()
        with patch.object(model_switch.orca_runtime, "set_option") as setter:
            result = model_switch.apply_session_switch(OWNER_SESSION, parse("换 Neon High"), runtime_call=rpc)
        self.assertEqual(
            result,
            {
                "status": "switched",
                "scope": "in_place",
                "session_id": OWNER_SESSION,
                "label": "Gemini 4 Neon (High)",
            },
        )
        self.assertEqual(
            setter.call_args_list,
            [
                call(OWNER_SESSION, "model", NEON, fence=7),
                call(OWNER_SESSION, "effort", "high", fence=7),
            ],
        )

    def test_waits_until_idle(self):
        rpc = runtime(pages=[{"working": True}, {"working": False}])
        setter = Mock()
        with patch.object(model_switch.time, "sleep") as sleep:
            result = model_switch.apply_session_switch(
                OWNER_SESSION, parse("换 Neon"), runtime_call=rpc, set_option_fn=setter
            )
        self.assertEqual(result["status"], "switched")
        sleep.assert_called_once()
        setter.assert_called_once_with(OWNER_SESSION, "model", NEON)

    def test_unconfirmed_idle_and_actionable_or_queued_items_are_busy(self):
        for page in (
            {},
            {"working": True},
            {"working": False, "queuedMessages": ["q"]},
            {"working": False, "actionablePromptIds": ["approval"]},
        ):
            with self.subTest(page=page):
                setter = Mock()
                result = model_switch.apply_session_switch(
                    OWNER_SESSION,
                    parse("换 Neon"),
                    runtime_call=runtime(pages=[page]),
                    set_option_fn=setter,
                    wait_idle_sec=0,
                )
                self.assertEqual(result["status"], "busy")
                setter.assert_not_called()

    def test_latest_turn_and_pending_approval_on_current_orca_history(self):
        cases = (
            ({"latestTurn": None}, "switched"),
            ({"latestTurn": {"turn": {"state": "completed"}}}, "switched"),
            ({"latestTurn": {"turn": {"state": "running"}}}, "busy"),
            ({"latestTurn": {"turn": {"state": "unverifiable"}}}, "busy"),
            (
                {
                    "latestTurn": None,
                    "items": [
                        {"body": {"kind": "approval", "resolution": {"state": "pending"}}},
                    ],
                },
                "busy",
            ),
        )
        for page, status in cases:
            with self.subTest(page=page):
                setter = Mock()
                result = model_switch.apply_session_switch(
                    OWNER_SESSION,
                    parse("换 Neon"),
                    runtime_call=runtime(pages=[page]),
                    set_option_fn=setter,
                    wait_idle_sec=0,
                )
                self.assertEqual(result["status"], status)
                self.assertEqual(setter.call_count, int(status == "switched"))

    def test_cross_agent_is_detected_before_waiting(self):
        rpc = runtime(models=(NEON, HYDROGEN))
        setter = Mock()
        result = model_switch.apply_session_switch(
            OWNER_SESSION, parse("换 Codex Astra"), runtime_call=rpc, set_option_fn=setter
        )
        self.assertEqual(result["status"], "cross_agent")
        rpc.assert_called_once_with("agentSession.options", {"sessionId": OWNER_SESSION})
        setter.assert_not_called()

    def test_idle_empty_catalog_allows_same_agent_and_blocks_cross_agent(self):
        setter = Mock()
        same = model_switch.apply_session_switch(
            OWNER_SESSION,
            parse("换 Neon High"),
            runtime_call=runtime(models=(), current=HYDROGEN),
            set_option_fn=setter,
        )
        self.assertEqual(same["status"], "switched")
        self.assertEqual(
            setter.call_args_list,
            [
                call(OWNER_SESSION, "model", NEON),
                call(OWNER_SESSION, "effort", "high"),
            ],
        )
        setter.reset_mock()
        cross = model_switch.apply_session_switch(
            OWNER_SESSION,
            parse("换 Codex Astra"),
            runtime_call=runtime(models=(), current=HYDROGEN),
            set_option_fn=setter,
        )
        self.assertEqual(cross["status"], "cross_agent")
        setter.assert_not_called()

    def test_deferred_cross_agent_waits_for_idle_before_classifying(self):
        rpc = runtime(pages=[{"working": True}, {"working": False}])
        setter = Mock()
        target = parse("等这轮结束再换 Codex")
        first = model_switch.apply_session_switch(
            OWNER_SESSION,
            target,
            runtime_call=rpc,
            set_option_fn=setter,
            wait_idle_sec=0,
        )
        self.assertEqual(first["status"], "busy")
        self.assertEqual([entry.args[0] for entry in rpc.call_args_list], ["agentSession.history"])
        second = model_switch.apply_session_switch(
            OWNER_SESSION,
            target,
            runtime_call=rpc,
            set_option_fn=setter,
            wait_idle_sec=0,
        )
        self.assertEqual(second["status"], "cross_agent")
        setter.assert_not_called()

    def test_effort_only_uses_active_catalog_and_writes_only_effort(self):
        model = {"id": "active-model", "label": "Active", "efforts": [{"value": "high"}]}
        rpc = runtime(models=(model,), current="active-model")
        setter = Mock()
        result = model_switch.apply_session_switch(
            OWNER_SESSION,
            parse("切高档"),
            runtime_call=rpc,
            set_option_fn=setter,
        )
        self.assertEqual((result["status"], result["label"]), ("switched", "Active (High)"))
        setter.assert_called_once_with(OWNER_SESSION, "effort", "high")

    def test_effort_only_rejects_unconfirmed_or_unsupported_effort(self):
        for models, current, reason in (
            ((NEON,), None, "current_model_unavailable"),
            ((NEON,), NEON, "unsupported_effort"),
            (({"id": NEON, "efforts": ["medium"]},), NEON, "unsupported_effort"),
            (({"id": HYDROGEN, "efforts": ["high"]},), NEON, "unsupported_effort"),
        ):
            with self.subTest(models=models, current=current):
                setter = Mock()
                result = model_switch.apply_session_switch(
                    OWNER_SESSION,
                    parse("切高档"),
                    runtime_call=runtime(models=models, current=current),
                    set_option_fn=setter,
                )
                self.assertEqual((result["status"], result["reason"]), ("unavailable", reason))
                setter.assert_not_called()

    def test_unsupported_effort_leaves_session_untouched(self):
        model = {"id": NEON, "efforts": [{"value": "medium"}]}
        setter = Mock()
        result = model_switch.apply_session_switch(
            OWNER_SESSION, parse("换 Neon High"), runtime_call=runtime(models=(model,)), set_option_fn=setter
        )
        self.assertEqual(result["reason"], "unsupported_effort")
        setter.assert_not_called()

    def test_second_write_failure_reports_partial_switch(self):
        setter = Mock(side_effect=[None, RuntimeError("effort rejected")])
        target = dict(parse("换 Neon High"))
        result = model_switch.apply_session_switch(
            OWNER_SESSION, target, sender_id=OWNER, runtime_call=runtime(), set_option_fn=setter
        )
        self.assertEqual(result["status"], "failed")
        self.assertEqual(result["applied"], ["model"])


class TaskTests(unittest.TestCase):
    def setUp(self):
        self.db = sqlite3.connect(":memory:")
        self.addCleanup(self.db.close)
        conversation.schema(self.db)
        windows.schema(self.db)
        with self.db:
            self.db.execute(
                "INSERT INTO work(ticket, scope, owner_chat) VALUES (?, ?, ?)", ("ticket", SCOPE, OWNER_SESSION)
            )
            self.db.execute(
                "INSERT INTO rooms(marker, room, session) VALUES (?, ?, ?)",
                ("marker", "group/oc_room/delegated/om_topic", OWNER_SESSION),
            )

    def attach(self):
        with self.db:
            self.db.execute("UPDATE work SET worker=? WHERE ticket='ticket'", (DISPATCH,))

    def switch(self, text, **kwargs):
        options = dict(
            ticket="ticket", target=parse(text), runtime_call=runtime(), set_option_fn=Mock(), wait_idle_sec=0
        )
        options.update(kwargs)
        return model_switch.switch_task_model(self.db, **options)

    def worker(self):
        return self.db.execute("SELECT worker FROM work WHERE ticket='ticket'").fetchone()[0]

    def test_pre_dispatch_window_and_scope_from_routed_room(self):
        rpc, setter = runtime(), Mock()
        result = self.switch(
            "换 Neon High", ticket=None, session_id=OWNER_SESSION, runtime_call=rpc, set_option_fn=setter
        )
        self.assertEqual(result["status"], "switched")
        self.assertEqual(result["preference_scope"], SCOPE)
        self.assertIn("当前窗口", result["message"])
        setter.assert_has_calls([call(OWNER_SESSION, "model", NEON), call(OWNER_SESSION, "effort", "high")])
        self.assertEqual(
            model_switch.get_model_preference(self.db, SCOPE),
            {
                "agent": "antigravity",
                "model": NEON,
                "effort": "high",
            },
        )

    def test_task_scope_switch_does_not_overwrite_conversation_preference(self):
        self.switch("换 Neon High")
        setter = Mock()
        result = self.switch("这次换 Hydrogen", runtime_call=runtime(models=(HYDROGEN,)), set_option_fn=setter)
        self.assertEqual((result["status"], result["preference_scope"]), ("switched", None))
        setter.assert_called_once_with(OWNER_SESSION, "model", HYDROGEN)
        self.assertEqual(model_switch.get_model_preference(self.db, SCOPE)["model"], NEON)

    def test_dispatch_worker_takes_priority_and_preference_upserts(self):
        self.attach()
        setter, cli = Mock(), worker_show()
        for instruction in ("换 Neon Low", "换 Neon High"):
            rpc = runtime()
            result = self.switch(
                instruction,
                session_id=OWNER_SESSION,
                worker_dispatch=DISPATCH,
                runtime_call=rpc,
                set_option_fn=setter,
                orca_cli=cli,
            )
            self.assertEqual(result["session_id"], WORKER_SESSION)
            self.assertEqual(result["status"], "switched")
            for _, params in (c.args for c in rpc.call_args_list):
                self.assertEqual(params["sessionId"], WORKER_SESSION)
        cli.assert_called_with("orchestration", "worker-show", "--dispatch", "ctx_original", "--full", "--json")
        setter.assert_called_with(WORKER_SESSION, "effort", "high")
        row = self.db.execute("SELECT scope,agent,model,effort,updated_at FROM model_preferences").fetchall()
        self.assertEqual(len(row), 1)
        self.assertEqual(row[0][:4], (SCOPE, "antigravity", NEON, "high"))
        self.assertIsInstance(row[0][4], int)

    def test_busy_interrupt_and_after_turn(self):
        self.attach()
        launch = Mock(side_effect=AssertionError("deferred switch launched"))
        result = self.switch(
            "等这轮结束再换 Neon",
            runtime_call=runtime(pages=[{"working": True}]),
            orca_cli=worker_show(),
            handoff_fn=launch,
        )
        self.assertEqual(result["status"], "pending")
        self.assertEqual(result["plan"]["action"], "apply_after_turn")
        self.assertEqual(result["plan"]["session_id"], WORKER_SESSION)
        self.assertEqual(model_switch.get_model_preference(self.db, SCOPE)["model"], NEON)
        launch.assert_not_called()

        result = self.switch(
            "立刻换 Neon High",
            runtime_call=runtime(pages=[{"working": True}]),
            orca_cli=worker_show(),
            default_mode="after_turn",
        )
        self.assertEqual((result["status"], result["reason"]), ("handoff_required", "busy"))
        self.assertEqual(result["plan"]["workspace"], WORKSPACE)
        self.assertEqual(result["plan"]["effort"], "high")
        self.assertEqual(result["plan"]["worker_dispatch"], DISPATCH)
        self.assertEqual(self.worker(), DISPATCH)

    def test_cross_agent_plan_and_injected_handoff_update_worker(self):
        self.attach()
        rpc = runtime()
        first = self.switch("换 Codex Astra High，把图重画一下", runtime_call=rpc, orca_cli=worker_show())
        self.assertEqual((first["status"], first["reason"]), ("handoff_required", "cross_agent"))
        self.assertEqual(first["plan"]["agent"], "codex")
        self.assertEqual(first["plan"]["model"], ASTRA)
        self.assertEqual(first["plan"]["workspace"], WORKSPACE)
        self.assertEqual(first["plan"]["remainder"], "把图重画一下")
        self.assertEqual(self.worker(), DISPATCH)

        handoff = Mock(return_value="ctx_replacement")
        second = self.switch(
            "换 Codex Astra High，把图重画一下", runtime_call=rpc, orca_cli=worker_show(), handoff_fn=handoff
        )
        handoff.assert_called_once_with(first["plan"])
        self.assertEqual(second["status"], "handed_off")
        self.assertEqual(self.worker(), "dispatch:ctx_replacement")
        self.assertEqual(model_switch.get_model_preference(self.db, SCOPE)["model"], ASTRA)

    def test_cross_agent_after_turn_does_not_launch_a_busy_worker(self):
        self.attach()
        rpc = runtime(pages=[{"working": True}, {"working": False}])
        handoff = Mock(return_value="ctx_replacement")
        options = dict(runtime_call=rpc, orca_cli=worker_show(), handoff_fn=handoff)
        result = self.switch("等这轮结束再换 Codex", **options)
        self.assertEqual((result["status"], result["mode"], result["reason"]), ("pending", "after_turn", "busy"))
        self.assertEqual(result["plan"]["action"], "apply_after_turn")
        self.assertEqual(self.worker(), DISPATCH)
        handoff.assert_not_called()
        self.assertEqual(self.switch("等这轮结束再换 Codex", **options)["status"], "handed_off")

    def test_effort_only_targets_attached_worker_and_preserves_room_preference(self):
        self.switch("换 Neon Medium")
        self.attach()
        setter = Mock()
        rpc = runtime(models=({"id": SOL, "label": "Codex Sol", "efforts": ["high"]},), current=SOL)
        result = self.switch("调高档", runtime_call=rpc, orca_cli=worker_show(), set_option_fn=setter)
        self.assertEqual(result["status"], "switched")
        self.assertIn("Codex Sol (High)", result["message"])
        setter.assert_called_once_with(WORKER_SESSION, "effort", "high")
        self.assertEqual(model_switch.get_model_preference(self.db, SCOPE)["effort"], "medium")

    def test_failed_handoff_does_not_replace_worker_and_stale_retry_does_not_launch(self):
        self.attach()
        handoff = Mock(side_effect=TimeoutError("no receipt"))
        result = self.switch("换 Codex", orca_cli=worker_show(), handoff_fn=handoff)
        self.assertEqual(result["status"], "handoff_unconfirmed")
        self.assertEqual(self.worker(), DISPATCH)
        with self.db:
            self.db.execute("UPDATE work SET worker='dispatch:ctx_new' WHERE ticket='ticket'")
        handoff.reset_mock()
        result = self.switch("换 Codex", worker_dispatch=DISPATCH, orca_cli=worker_show(), handoff_fn=handoff)
        self.assertEqual(result["status"], "handoff_conflict")
        handoff.assert_not_called()

    def test_unresolved_worker_cannot_change_owner_window(self):
        self.attach()
        rpc = Mock()
        setter = Mock()
        cli = Mock(return_value={"ok": False, "error": {"code": "dispatch_not_found"}})
        result = self.switch("换 Neon", orca_cli=cli, runtime_call=rpc, set_option_fn=setter)
        self.assertEqual(result["reason"], "worker_session_unavailable")
        rpc.assert_not_called()
        setter.assert_not_called()

    def test_cross_agent_before_dispatch_plans_handoff_from_current_window(self):
        setter = Mock()
        result = self.switch("换 Codex Sol", set_option_fn=setter)
        self.assertEqual(result["status"], "handoff_required")
        self.assertEqual(result["plan"]["session_id"], OWNER_SESSION)
        self.assertIsNone(result["plan"]["worker_dispatch"])
        setter.assert_not_called()

    def test_preference_write_does_not_commit_the_callers_transaction(self):
        self.db.execute("BEGIN")
        self.db.execute("UPDATE work SET question='uncommitted' WHERE ticket='ticket'")
        self.switch("换 Neon")
        self.assertTrue(self.db.in_transaction)
        self.db.rollback()
        self.assertIsNone(model_switch.get_model_preference(self.db, SCOPE))
        self.assertIsNone(self.db.execute("SELECT question FROM work WHERE ticket='ticket'").fetchone()[0])

    def test_handoff_releases_sqlite_write_lock_and_bumps_generation(self):
        import tempfile

        with tempfile.TemporaryDirectory() as tmp:
            db_path = f"{tmp}/bridge.sqlite"
            conn = sqlite3.connect(db_path, timeout=5.0)
            conn.execute("PRAGMA journal_mode=WAL")
            conn.execute("""CREATE TABLE work(
                ticket TEXT PRIMARY KEY, mid TEXT, scope TEXT, created INTEGER,
                question TEXT, owner_chat TEXT, worker TEXT, parent TEXT, seen INTEGER DEFAULT 0)""")
            conn.execute(
                "INSERT INTO work(ticket, mid, scope, created, question, owner_chat, worker) VALUES (?,?,?,?,?,?,?)",
                ("t1", "om_1", SCOPE, 1, "q", OWNER_SESSION, DISPATCH),
            )
            conn.commit()
            concurrent_write_ok = []

            def slow_handoff(plan):
                # Must be able to acquire a write lock from a second connection while handoff runs!
                other = sqlite3.connect(db_path, timeout=0.5)
                try:
                    with other:
                        other.execute("CREATE TABLE IF NOT EXISTS concurrent_probe(x INTEGER)")
                        other.execute("INSERT INTO concurrent_probe VALUES (1)")
                    concurrent_write_ok.append(True)
                finally:
                    other.close()
                return "dispatch:ctx_after"

            result = model_switch.switch_task_model(
                conn,
                target=model_switch.parse_switch_request("换 Codex", sender_id=model_switch.OWNER),
                ticket="t1",
                orca_cli=worker_show(),
                runtime_call=lambda method, params: (
                    {"models": [{"id": "gemini-4-hydrogen"}]}
                    if method == "agentSession.options"
                    else {"page": {"working": False, "fence": 1}}
                ),
                handoff_fn=slow_handoff,
            )
            self.assertEqual(result["status"], "handed_off")
            self.assertEqual(result["new_worker_dispatch"], "dispatch:ctx_after")
            self.assertEqual(result["generation"], 1)
            self.assertEqual(concurrent_write_ok, [True])
            self.assertTrue(model_switch.check_work_generation(conn, "t1", 1))
            self.assertFalse(model_switch.check_work_generation(conn, "t1", 0))
            self.assertEqual(model_switch.bump_work_generation(conn, "t1"), 2)
            conn.close()

    def test_parse_with_meta_reports_timeout_hint_when_cue_matched(self):
        with patch.object(model_switch, "_ask_switch_intent", side_effect=TimeoutError("slow")):
            req, meta = model_switch.parse_switch_request_with_meta(
                "感觉这个任务用最强的模型是不是会更好一点",
                sender_id=model_switch.OWNER,
            )
        self.assertIsNone(req)
        self.assertTrue(meta["cue_matched"])
        self.assertTrue(meta["llm_timed_out"])
        self.assertIn("当前模型", meta["hint"])


if __name__ == "__main__":
    unittest.main()
