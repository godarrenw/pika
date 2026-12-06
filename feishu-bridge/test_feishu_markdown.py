import unittest

from feishu_markdown import (
    find_forbidden_terms,
    sanitize_for_feishu_card,
    strip_markdown_for_plain_text,
    unwrap_outer_markdown_fence,
)


class FeishuMarkdownTest(unittest.TestCase):
    def test_style_check_ignores_code_and_quotes_and_keeps_first_occurrence_order(self):
        source = (
            "> 抓手\n  > 闭环\n\n"
            "~~~text\n夹具\n~~~\n"
            "````text\n```\n代币\n````\n"
            '「闭环」、“兜底”、『夹具』、"代币"、`抓手`\n'
            "正文用了抓手、门禁、抓手。\n"
            r"原话还包括 \"夹具\"。"
            "\n"
            "“跨行原话\n仍含闭环”"
        )
        self.assertEqual(find_forbidden_terms(source), ["抓手", "门禁"])
        self.assertEqual(find_forbidden_terms(source, terms=("闭环", "门禁")), ["门禁"])

    def test_unwraps_outer_markdown_fences_and_incomplete_wrapper(self):
        body = "## **要点**\n### C#\n#### 下一步 ####\n**来源**：巡检"
        for opening, closing in (
            ("```markdown", "```"),
            ("```md", "```"),
            ("```", "```"),
            ("~~~MD", "~~~"),
            ("```markdown", ""),
        ):
            with self.subTest(opening=opening, closing=closing):
                wrapped = f"\n  {opening}\n{body}\n{closing}\n"
                self.assertEqual(unwrap_outer_markdown_fence(wrapped), body)
                self.assertEqual(
                    sanitize_for_feishu_card(wrapped, allow_code_blocks=False),
                    "**要点**\n**C#**\n**下一步**\n**来源** ：巡检",
                )

    def test_card_preserves_literal_code_text_without_block_fences(self):
        source = "````markdown\n## 进度\n```text\n## literal\n\t<tag> & [x]($5)\n```\n原价 $5\n````"
        self.assertEqual(
            sanitize_for_feishu_card(source, allow_code_blocks=False),
            "**进度**\n"
            r"\#\# literal"
            "\n"
            r"&#160;&#160;&#160;&#160;&lt;tag&gt; &amp; \[x\]\(\$5\)"
            "\n"
            r"原价 \$5",
        )
        self.assertEqual(unwrap_outer_markdown_fence("```python\nprint(1)\n```"), "```python\nprint(1)\n```")

    def test_headings_outside_literal_code(self):
        source = "#### 小节\n##### 详情\n```python\n#### literal"
        self.assertEqual(sanitize_for_feishu_card(source), "**小节**\n**详情**\n```python\n#### literal\n```")

    def test_converts_all_heading_levels_with_or_without_code_blocks(self):
        source = "\n".join(f"{'#' * level} 标题{level}" for level in range(1, 7))
        source += "\n### **已加粗**\n### 左 | 右"
        expected = "\n".join(f"**标题{level}**" for level in range(1, 7))
        expected += "\n**已加粗**\n**左 | 右**"
        for allow_code_blocks in (True, False):
            with self.subTest(allow_code_blocks=allow_code_blocks):
                rendered = sanitize_for_feishu_card(source, allow_code_blocks=allow_code_blocks)
                self.assertEqual(rendered, expected)
                self.assertEqual(sanitize_for_feishu_card(rendered, allow_code_blocks=allow_code_blocks), expected)

    def test_removes_horizontal_rules_outside_literal_code(self):
        code = "### 标题\n---\n***\n___\n| 项目 | 结果 |\n|---|---|\n| 卡片 | 通过 |"
        for fence in ("```", "~~~"):
            with self.subTest(fence=fence):
                block = f"{fence}text\n{code}\n{fence}"
                source = f"---\n开头\n***\n\n___\n中间\n  - - -\n{block}\n***\n结尾\n___"
                expected = f"开头\n\n中间\n\n{block}\n\n结尾"
                rendered = sanitize_for_feishu_card(source)
                self.assertEqual(rendered, expected)
                self.assertEqual(sanitize_for_feishu_card(rendered), expected)

    def test_table_with_pipe_and_line_break(self):
        source = "| 名称 | 示例 |\n| --- | --- |\n| a<br>b | `x|y` |"
        self.assertEqual(sanitize_for_feishu_card(source), "- 名称：a / b\n- 示例：`x|y`")

    def test_wide_table_preserves_values(self):
        source = "| A | B | C | D |\n|---|---|---|---|\n|1|2|3|4|"
        self.assertEqual(sanitize_for_feishu_card(source), "- A：1\n- B：2\n- C：3\n- D：4")

    def test_downgrades_tables_that_exceed_mobile_limits(self):
        cases = (
            ("row count", "\n".join(["1 | 2 | 3"] * 9), "\n\n".join(["- A：1\n- B：2\n- C：3"] * 9)),
            ("cell length", "abcdefghijklmnopqrstuvwxy | 2 | 3", "- A：abcdefghijklmnopqrstuvwxy\n- B：2\n- C：3"),
            (
                "row length",
                "abcdefghijklmnopqrstuvwx | abcdefghijklmnopqrstuvwx | abcdefghijklmnopq",
                "- A：abcdefghijklmnopqrstuvwx\n- B：abcdefghijklmnopqrstuvwx\n- C：abcdefghijklmnopq",
            ),
        )
        for limit, rows, expected in cases:
            with self.subTest(limit=limit):
                source = "A | B | C\n--- | --- | ---\n" + rows
                rendered = sanitize_for_feishu_card(source)
                self.assertEqual(rendered, expected)
                self.assertEqual(sanitize_for_feishu_card(rendered), expected)

    def test_currency_escape_counts_toward_mobile_cell_limit(self):
        header = "| Item | Price |\n| --- | ---: |\n"
        for cell, expected in (
            ("123456789012345678901$1", header + r"| A | 123456789012345678901\$1 |"),
            ("1234567890123456789012$1", "- Item：A\n" + r"- Price：1234567890123456789012\$1"),
        ):
            with self.subTest(cell=cell):
                rendered = sanitize_for_feishu_card(header + f"| A | {cell} |")
                self.assertEqual(rendered, expected)
                self.assertEqual(sanitize_for_feishu_card(rendered), expected)

    def test_preserves_compact_tables_with_alignment_at_mobile_limits(self):
        two_columns = "| A | B |\n| :--- | ---: |\n| 甲 | 乙 |"
        three_columns = "| A | B | C |\n| --- | :---: | --- |" + (f"\n| {'甲' * 24} | {'乙' * 24} | {'丙' * 16} |" * 8)
        for table in (two_columns, three_columns):
            with self.subTest(columns=table.splitlines()[0]):
                rendered = sanitize_for_feishu_card(table)
                self.assertEqual(rendered, table)
                self.assertEqual(sanitize_for_feishu_card(rendered), table)

    def test_malformed_table_keeps_cells_without_a_table_block(self):
        source = "```md\n| 名称 | 值 |\n| --- | --- | --- |\n| 同步 | 延迟 | 需核对 |\n```"
        self.assertEqual(
            sanitize_for_feishu_card(source, allow_code_blocks=False), "- 名称：同步\n- 值：延迟\n- 补充：需核对"
        )

    def test_plain_text_preserves_code_and_links(self):
        source = "### 标题\n**完成** [报告](https://example.org)\n```python\nx ** 2\n```"
        self.assertEqual(strip_markdown_for_plain_text(source), "标题\n完成 报告（https://example.org）\nx ** 2")

    def test_bom_nested_backticks_chinese_punctuation_and_emoji(self):
        text = "\ufeff````markdown\r\n**路径 `/tmp`**：``x`**y**``，好 👩‍💻\r\n````"
        self.assertEqual(sanitize_for_feishu_card(text), "**路径 `/tmp`** ：``x`**y**``，好 👩‍💻")
        self.assertEqual(strip_markdown_for_plain_text(text), "路径 /tmp ：x`**y**，好 👩‍💻")
        self.assertEqual(sanitize_for_feishu_card(None), "")

    def test_tall_table_preserves_data_and_following_prose(self):
        rows = "\n".join(f"|{index}|``x`|y``|" for index in range(14))
        output = sanitize_for_feishu_card(f"| 编号 | 示例 |\n|---|---|\n{rows}\n左 | 右")
        self.assertIn("- 编号：13\n- 示例：``x`|y``", output)
        self.assertTrue(output.endswith("左 | 右"))

    def test_multiple_wrappers_and_unclosed_code(self):
        self.assertEqual(sanitize_for_feishu_card("```md\n```markdown\n~~~md\n**“重点”**\n~~~\n```\n```"), "“**重点**”")
        self.assertEqual(sanitize_for_feishu_card("运行 `pytest\n继续"), "运行 `pytest`\n继续")
        self.assertEqual(sanitize_for_feishu_card("```py\npass\n\n## 总结\n完成"), "```py\npass\n```\n\n**总结**\n完成")

    def test_currency_dollars_and_bold_with_cjk_punctuation(self):
        source = (
            "- **$165.20**（2,555 次，$118.25 + $46.95，另有 50 次未计价）\n"
            "- **GPT-6.2 占 71.7%（$253.98）**\n"
            "- 总计**$165.20**（含税），**GPT-6.2 占 71.7%（$253.98）**是主力\n"
            "- 保留代码 `$165.20` 与 `**$118.25**`，已转义 \\$46.95 不重复转义"
        )
        expected = (
            "- **\\$165.20** （2,555 次，\\$118.25 + \\$46.95，另有 50 次未计价）\n"
            "- **GPT-6.2 占 71.7%（\\$253.98）**\n"
            "- 总计 **\\$165.20** （含税），**GPT-6.2 占 71.7%（\\$253.98）** 是主力\n"
            "- 保留代码 `$165.20` 与 `**$118.25**`，已转义 \\$46.95 不重复转义"
        )
        rendered = sanitize_for_feishu_card(source)
        self.assertEqual(rendered, expected)
        # Idempotency check
        self.assertEqual(sanitize_for_feishu_card(rendered), expected)
        # Plain text fallback restores unescaped $
        plain = strip_markdown_for_plain_text(source)
        self.assertIn("$165.20 （2,555 次，$118.25 + $46.95，另有 50 次未计价）", plain)
        self.assertIn("GPT-6.2 占 71.7%（$253.98）", plain)
        self.assertNotIn("\\$", plain)
        self.assertNotIn("**", plain.replace("**$118.25**", ""))

    def test_bold_wrapped_by_chinese_brackets_and_quotes(self):
        self.assertEqual(sanitize_for_feishu_card("**「结论」**（补充）"), "「**结论**」（补充）")
        self.assertEqual(sanitize_for_feishu_card("**《报告》**：已完成"), "《**报告**》：已完成")
        self.assertEqual(sanitize_for_feishu_card("**【重点】**请确认"), "【**重点**】请确认")
        self.assertEqual(sanitize_for_feishu_card("```sh\necho $100\n```"), "```sh\necho $100\n```")
