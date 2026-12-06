"""Mocked Pika CLI workflows with real temporary attachment files."""

import errno
import json
import os
from pathlib import Path
import subprocess
import sys
import tempfile
import unittest
from unittest.mock import Mock, patch
import uuid
import zipfile

import delivery
import media


def success(**data):
    return {"ok": True, "identity": "bot", "data": data}


def argument(command, flag):
    return command[command.index(flag) + 1]


def event(kind, content, **fields):
    return {"message_type": kind, "message_id": "om_original", "content": json.dumps(content), **fields}


class MediaTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name).resolve()
        self.media_dir = self.root / "media"

    def extract(self, message, runner=None, **options):
        return media.extract_media_event(
            message,
            media_dir=self.media_dir,
            lark_runner=runner,
            **options,
        )

    def download(self, payload=b"attachment", extension="", *, expected_id="om_original"):
        def download(command, *, cwd, env, **kwargs):
            self.assertEqual(command[1:3], ["im", "+messages-resources-download"])
            self.assertEqual(command[-4:], ["--profile", "pika", "--as", "bot"])
            self.assertEqual(env["LARKSUITE_CLI_CONFIG_DIR"], delivery.CONFIG_DIR)
            self.assertEqual(argument(command, "--message-id"), expected_id)
            self.assertEqual(cwd.parent, Path(tempfile.gettempdir()).resolve())
            self.assertTrue(cwd.name.startswith("pika-media-"))
            self.assertNotIn(Path(env["LARKSUITE_CLI_CONFIG_DIR"]).resolve(), cwd.parents)
            output_arg = argument(command, "--output")
            self.assertTrue(output_arg.startswith("./resource"))
            relative = Path(output_arg)
            self.assertFalse(relative.is_absolute())
            output = cwd / relative
            if extension and not output.suffix:
                output = output.with_suffix(extension)
            output.write_bytes(payload)
            return success(saved_path=str(output), size_bytes=len(payload))

        return Mock(side_effect=download)

    def archive_payload(self, entries):
        source = self.root / "office.zip"
        with zipfile.ZipFile(source, "w", zipfile.ZIP_DEFLATED) as archive:
            for name, xml in entries.items():
                archive.writestr(name, xml)
        return source.read_bytes()

    def test_text_is_supported_and_accepts_flat_and_native_events(self):
        runner = Mock()
        for kind in ("text", "post", "image", "file", "audio", "merge_forward"):
            self.assertTrue(media.is_supported_message(event(kind, {})))
        self.assertFalse(media.is_supported_message(event("interactive", {})))
        self.assertFalse(media.is_supported_message({"message_type": []}))
        flat = {"message_type": "text", "content": "直接文本"}
        native = {
            "event": {
                "message": event(
                    "text",
                    {"text": "@_user_1 好"},
                    mentions=[{"key": "@_user_1", "id": {"open_id": "ou_Tom"}, "name": "Tom"}],
                )
            }
        }
        self.assertEqual(self.extract(flat, runner)["text"], "直接文本")
        flat_json = {"type": "im.message.receive_v1", "message_type": "text", "content": '{"text":"用户正在展示 JSON"}'}
        self.assertEqual(self.extract(flat_json, runner)["text"], flat_json["content"])
        self.assertEqual(
            self.extract(native, runner),
            {
                "message_type": "text",
                "text": "@Tom 好",
                "attachments": [],
                "summary": "@Tom 好",
                "warnings": [],
            },
        )
        runner.assert_not_called()
        self.assertFalse(self.media_dir.exists())

    def test_post_recurses_paragraphs_languages_mentions_and_images(self):
        download = self.download(extension=".png")
        post = {
            "post": {
                "zh_cn": {
                    "title": "项目",
                    "content": [
                        [
                            {"tag": "text", "text": "询问 "},
                            {"tag": "at", "user_id": "ou_Tom"},
                            {"tag": "img", "image_key": "img_diagram"},
                        ],
                        [
                            {"tag": "a", "text": "第二段", "href": "https://example.test"},
                            {"tag": "img", "image_key": "img_diagram"},
                        ],
                    ],
                },
                "en_us": {"title": "Project", "content": [[{"tag": "text", "text": "Third"}]]},
            }
        }
        result = self.extract(event("post", post, mentions=[{"id": "ou_Tom", "name": "Tom"}]), download)
        self.assertEqual(result["text"], "项目\n询问 @Tom\n[第二段](https://example.test)\nProject\nThird")
        self.assertEqual(len(result["attachments"]), 1)
        path = Path(result["attachments"][0]["path"])
        self.assertEqual(path.suffix, ".png")
        self.assertIn(str(path), result["summary"])
        download.assert_called_once()

    def test_image_returns_private_absolute_path(self):
        runner = self.download(payload=b"image", extension=".jpg")
        result = self.extract(event("image", {"image_key": "img_example"}), runner)
        (attachment,) = result["attachments"]
        path = Path(attachment["path"])
        self.assertEqual(path.parent, self.media_dir / "om_original")
        self.assertEqual(path.read_bytes(), b"image")
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        self.assertEqual(attachment["kind"], "image")
        self.assertEqual(attachment["key"], "img_example")
        self.assertIn("图片", result["summary"])
        self.assertEqual(argument(runner.call_args.args[0], "--type"), "image")
        self.assertEqual(result["warnings"], [])
        self.assertFalse(runner.call_args.kwargs["cwd"].exists())

    def test_markdown_post_images_are_validated_and_deduplicated(self):
        md = "正文 ![图](img_v2_first) ![图](img_v3_second) `ximg_v2_ignored` img_v2_ img_v3_" + "a" * 198
        message = {
            "event": {
                "message": event(
                    "post",
                    {
                        "content": [
                            [
                                {"tag": "img", "image_key": "img_v2_first"},
                                {"tag": "md", "text": md},
                                {"tag": "text", "text": " img_v3_plain"},
                            ]
                        ]
                    },
                )
            }
        }
        with patch.object(media, "_call_lark") as lark:
            self.assertEqual(media.extract_post_text(message), md + " img_v3_plain")
            self.assertEqual(media.extract_post_text({"message_type": "post", "content": "富文本"}), "富文本")
            self.assertEqual(media.extract_post_text(event("image", {})), "")
        lark.assert_not_called()
        self.assertFalse(self.media_dir.exists())
        runner = self.download(extension=".png")
        result = self.extract(message, runner)
        self.assertEqual([item["key"] for item in result["attachments"]], ["img_v2_first", "img_v3_second"])
        self.assertEqual(runner.call_count, 2)
        self.assertEqual(result["warnings"], [])

    def test_download_stages_outside_config_and_moves_across_volumes(self):
        config = self.root / ".pika-feishu"
        self.media_dir = config / "media"
        runner = self.download(extension=".png")
        replace = os.replace

        def cross_volume(source, destination):
            if source.parent.name.startswith("pika-media-"):
                raise OSError(errno.EXDEV, "different volume")
            return replace(source, destination)

        with (
            patch.object(delivery, "CONFIG_DIR", str(config)),
            patch.object(media, "CONFIG_DIR", str(config)),
            patch.object(media.os, "replace", side_effect=cross_volume),
        ):
            result = self.extract(event("image", {"image_key": "img_x"}), runner)
        (attachment,) = result["attachments"]
        path = Path(attachment["path"])
        self.assertEqual(list(path.parent.iterdir()), [path])
        self.assertEqual(path.read_bytes(), b"attachment")
        self.assertEqual(path.stat().st_mode & 0o777, 0o600)
        self.assertFalse(runner.call_args.kwargs["cwd"].exists())

    def test_download_cleans_staging_for_invalid_output_and_cli_failure(self):
        outside = self.root / "private.txt"
        outside.write_bytes(b"private")
        for outcome in ("missing", "symlink", "cli_error", "size_mismatch"):
            with self.subTest(outcome=outcome):

                def run(command, *, cwd, **kwargs):
                    path = cwd / argument(command, "--output")
                    if outcome == "symlink":
                        path.symlink_to(outside)
                    if outcome == "cli_error":
                        path.write_bytes(b"partial")
                        raise subprocess.TimeoutExpired(command, 60)
                    if outcome == "size_mismatch":
                        path.write_bytes(b"data")
                    return success(saved_path=path.name, size_bytes=12)

                runner = Mock(side_effect=run)
                result = self.extract(event("image", {"image_key": "img_x"}), runner)
                self.assertEqual(result["attachments"], [])
                self.assertTrue(result["warnings"])
                self.assertFalse(runner.call_args.kwargs["cwd"].exists())
        self.assertEqual(outside.read_bytes(), b"private")

    def test_download_refuses_a_temp_directory_under_config(self):
        config = self.root / ".pika-feishu"
        config.mkdir()
        runner = Mock()
        with patch.object(media, "CONFIG_DIR", str(config)), patch.object(media.tempfile, "tempdir", str(config)):
            result = self.extract(event("image", {"image_key": "img_x"}), runner)
        self.assertEqual(result["attachments"], [])
        self.assertIn("配置目录", result["warnings"][0])
        self.assertEqual(list(config.iterdir()), [])
        runner.assert_not_called()

    def test_rendered_cli_events_recover_raw_resource_keys_and_post_elements(self):
        cases = (
            ("image", {"image_key": "img_example"}, "img_example", ".jpg"),
            (
                "post",
                {"content": [[{"tag": "text", "text": "第一行"}, {"tag": "img", "image_key": "img_post"}]]},
                "img_post",
                ".png",
            ),
            ("file", {"file_key": "file_example", "file_name": "notes.txt"}, "file_example", ""),
            ("audio", {"file_key": "file_audio", "duration": 2000}, "file_audio", ".opus"),
        )
        for kind, raw, key, extension in cases:
            with self.subTest(kind=kind):
                flattened = {
                    "type": "im.message.receive_v1",
                    "message_type": kind,
                    "message_id": "om_original",
                    "chat_id": "oc_source",
                    "content": "[预览]",
                }
                download = self.download(b"data", extension=extension)
                payload = {
                    "message_id": "om_original",
                    "msg_type": kind,
                    "chat_id": "oc_source",
                    "body": {"content": json.dumps(raw)},
                }

                def run(command, **kwargs):
                    if command[1] == "api":
                        self.assertEqual(command[3], "/open-apis/im/v1/messages/om_original")
                        return success(items=[payload])
                    return download(command, **kwargs)

                runner = Mock(side_effect=run)
                result = self.extract(flattened, runner, transcribe_fn=lambda _: "转写")
                self.assertEqual(result["warnings"], [])
                self.assertEqual(result["attachments"][0]["key"], key)
                self.assertEqual(runner.call_count, 2)
                if kind == "post":
                    self.assertEqual(result["text"], "第一行")

    def test_rendered_event_keeps_display_text_when_raw_lookup_is_unavailable(self):
        flat = {
            "message_type": "post",
            "message_id": "om_original",
            "content": "飞书渲染的富文本",
            "chat_id": "oc_source",
        }
        runner = Mock(
            return_value=success(
                items=[
                    {"message_id": "om_original", "msg_type": "post", "chat_id": "oc_different"},
                ]
            )
        )
        result = self.extract(flat, runner)
        self.assertEqual(result["text"], flat["content"])
        self.assertEqual(result["attachments"], [])
        self.assertIn("会话不匹配", result["warnings"][0])
        runner.assert_called_once()

    def test_plain_file_formats_limit_preview_and_strip_control_characters(self):
        payload = "\x00你好\n".encode("utf-8-sig") + b"x" * 10000
        for extension in (".txt", ".md", ".json", ".csv"):
            with self.subTest(extension=extension):
                result = self.extract(
                    event(
                        "file",
                        {
                            "file_key": "file_plain",
                            "file_name": "sample" + extension,
                        },
                    ),
                    self.download(payload),
                )
                (attachment,) = result["attachments"]
                self.assertEqual(attachment["preview"][:3], "你好\n")
                self.assertEqual(len(attachment["preview"]), 4000)
                self.assertEqual(Path(attachment["path"]).read_bytes(), payload)
                self.assertEqual(result["warnings"], [])

    def test_docx_preview_reads_real_zip_xml(self):
        document = """<w:document xmlns:w="http://schemas.openxmlformats.org/wordprocessingml/2006/main">
        <w:body><w:p><w:r><w:t>计划</w:t></w:r><w:r><w:t> A</w:t></w:r></w:p>
        <w:p><w:r><w:t>第二段</w:t></w:r></w:p></w:body></w:document>"""
        payload = self.archive_payload({"word/document.xml": document})
        result = self.extract(
            event("file", {"file_key": "file_docx", "file_name": "计划.docx"}), self.download(payload)
        )
        (attachment,) = result["attachments"]
        self.assertEqual(attachment["preview"], "计划 A\n第二段")
        self.assertIn(attachment["path"], result["summary"])

    def test_xlsx_preview_reads_inline_and_shared_strings(self):
        entries = {
            "xl/sharedStrings.xml": "<sst><si><t>项目</t></si></sst>",
            "xl/workbook.xml": (
                '<workbook xmlns:r="http://schemas.openxmlformats.org/officeDocument/2006/relationships">'
                '<sheets><sheet name="项目总览" r:id="rId5"/></sheets></workbook>'
            ),
            "xl/_rels/workbook.xml.rels": (
                '<Relationships><Relationship Id="rId5" Target="worksheets/sheet2.xml"'
                ' Type="http://schemas.openxmlformats.org/officeDocument/2006/relationships/worksheet"/>'
                "</Relationships>"
            ),
            "xl/worksheets/sheet1.xml": "<worksheet/>",
            "xl/worksheets/sheet2.xml": (
                '<worksheet><sheetData><row><c t="s"><v>0</v></c><c><v>23</v></c>'
                '<c t="inlineStr"><is><t>完成</t></is></c></row></sheetData></worksheet>'
            ),
        }
        result = self.extract(
            event("file", {"file_key": "file_sheet", "file_name": "表.xlsx"}),
            self.download(self.archive_payload(entries)),
        )
        self.assertEqual(result["attachments"][0]["preview"], "[项目总览]\n项目\t23\t完成")

    def test_missing_pdf_tools_and_bad_office_zip_keep_original(self):
        with (
            patch.object(media.shutil, "which", return_value=None),
            patch.object(media.importlib.util, "find_spec", return_value=None),
        ):
            for extension in (".pdf", ".docx"):
                with self.subTest(extension=extension):
                    result = self.extract(
                        event(
                            "file",
                            {
                                "file_key": "file_bad",
                                "file_name": "invalid" + extension,
                            },
                        ),
                        self.download(),
                    )
                    (attachment,) = result["attachments"]
                    self.assertEqual(attachment["preview"], "")
                    self.assertTrue(Path(attachment["path"]).is_file())
                    self.assertTrue(result["warnings"])

    def test_office_preview_bounds_expanded_zip_entry(self):
        payload = self.archive_payload({"word/document.xml": "<xml>" + "x" * 100 + "</xml>"})
        with patch.object(media, "MAX_XML_BYTES", 32):
            result = self.extract(
                event("file", {"file_key": "file_zip", "file_name": "zip.docx"}), self.download(payload)
            )
        self.assertTrue(result["warnings"])
        self.assertEqual(result["attachments"][0]["preview"], "")

    def test_audio_transcribes_and_preserves_duration(self):
        transcribe = Mock(return_value="语音内容")
        runner = self.download(extension=".opus")
        result = self.extract(
            event("audio", {"file_key": "file_audio", "duration": 3400}), runner, transcribe_fn=transcribe
        )
        (attachment,) = result["attachments"]
        self.assertEqual(attachment["kind"], "audio")
        self.assertEqual(attachment["preview"], "时长 3.4 秒\n语音内容")
        self.assertEqual(result["text"], "语音内容")
        transcribe.assert_called_once_with(Path(attachment["path"]))
        self.assertEqual(argument(runner.call_args.args[0], "--type"), "file")

    def test_audio_degrades_on_missing_tool_and_transcriber_failure(self):
        message = event("audio", {"file_key": "file_audio"})
        with (
            patch.object(media.shutil, "which", return_value=None),
            patch.object(media.importlib.util, "find_spec", return_value=None),
        ):
            for transcriber in (None, Mock(side_effect=RuntimeError("no model"))):
                result = self.extract(message, self.download(), transcribe_fn=transcriber)
                (attachment,) = result["attachments"]
                self.assertEqual(attachment["preview"], "时长未知")
                self.assertTrue(Path(attachment["path"]).is_file())
                self.assertTrue(result["warnings"])

    def test_merge_forward_fetches_timeline_and_uses_container_for_resources(self):
        def item(mid, kind, content, timestamp, name, upper=None):
            row = {
                "message_id": mid,
                "msg_type": kind,
                "create_time": str(timestamp),
                "sender": {"name": name},
                "body": {"content": json.dumps(content)},
            }
            if upper:
                row["upper_message_id"] = upper
            return row

        root = "om_original"
        forwarded = [
            item(root, "merge_forward", {}, 1733000009000, "转发人"),
            item("om_second", "text", {"text": "后发"}, 1733000002000, "小张", root),
            item("om_first", "text", {"text": "先发"}, 1733000001000, "小李", root),
            item("om_nested", "merge_forward", {}, 1733000002500, "小李", root),
            item("om_picture", "image", {"image_key": "img_nested"}, 1733000003000, "小王", "om_nested"),
            item("om_other", "text", {"text": "不相关"}, 1733000000000, "别人", "om_unrelated"),
        ]
        download = self.download(extension=".png")

        def request(command, **kwargs):
            if command[1] == "api":
                self.assertEqual(command[2:4], ["GET", "/open-apis/im/v1/messages/" + root])
                return success(items=forwarded)
            return download(command, **kwargs)

        result = self.extract(event("merge_forward", {}), Mock(side_effect=request))
        self.assertIn("小李 · [text] 先发", result["text"])
        self.assertLess(result["text"].index("先发"), result["text"].index("后发"))
        self.assertNotIn("不相关", result["text"])
        self.assertIn("小王 · [image]", result["text"])
        self.assertEqual(result["attachments"][0]["key"], "img_nested")
        download.assert_called_once()

    def test_rejects_unsafe_resource_ids_and_sanitizes_remote_names(self):
        runner = self.download(b"text")
        invalid = {"file_key": "file_x", "file_name": "text.txt"}
        unsafe_events = [
            dict(event("file", invalid), message_id="om_../../outside"),
            event("file", dict(invalid, file_key="file_/../../outside")),
        ]
        for message in unsafe_events:
            result = self.extract(message, runner)
            self.assertTrue(result["warnings"])
            self.assertEqual(result["attachments"], [])
        runner.assert_not_called()
        result = self.extract(event("file", dict(invalid, file_name="../..\\outside.txt")), runner)
        path = Path(result["attachments"][0]["path"])
        self.assertEqual(path.parent, self.media_dir / "om_original")
        self.assertEqual(result["attachments"][0]["name"], "outside.txt")
        self.assertFalse((self.root / "outside.txt").exists())

    def test_rejects_download_paths_and_message_directory_symlinks(self):
        outside = self.root / "private.txt"
        outside.write_bytes(b"private")
        bad_response = Mock(return_value=success(saved_path=str(outside)))
        message = event("image", {"image_key": "img_x"})
        self.assertEqual(self.extract(message, bad_response)["attachments"], [])
        self.assertEqual(outside.read_bytes(), b"private")
        message_dir = self.media_dir / "om_original"
        message_dir.rmdir()
        message_dir.symlink_to(self.root, target_is_directory=True)
        bad_response.reset_mock()
        self.assertEqual(self.extract(message, bad_response)["attachments"], [])
        bad_response.assert_not_called()

    def test_oversize_is_rejected_before_download_or_removed_after_download(self):
        runner = Mock()
        payload = {"file_key": "file_large", "file_name": "big.txt"}
        result = self.extract(event("file", dict(payload, file_size=media.MAX_FILE_BYTES + 1)), runner)
        runner.assert_not_called()
        self.assertIn("30 MB", result["warnings"][0])

        def sparse_download(command, *, cwd, **kwargs):
            path = cwd / argument(command, "--output")
            with path.open("wb") as resource:
                resource.truncate(media.MAX_FILE_BYTES + 1)
            return success(saved_path=str(path))

        runner = Mock(side_effect=sparse_download)
        result = self.extract(event("file", payload), runner)
        self.assertEqual(result["attachments"], [])
        self.assertIn("30 MB", result["warnings"][0])
        self.assertEqual(list((self.media_dir / "om_original").iterdir()), [])
        self.assertFalse(runner.call_args.kwargs["cwd"].exists())

    def test_real_child_enforces_file_size_during_write(self):
        target = self.root / "limited"
        command = delivery._bounded_argv(
            [sys.executable, "-c", "import sys; open(sys.argv[1], 'wb').write(b'x' * 8192)", str(target)],
            1024,
        )
        completed = subprocess.run(command, capture_output=True)
        self.assertNotEqual(completed.returncode, 0)
        self.assertLessEqual(target.stat().st_size, 1024)


class DeliveryTests(unittest.TestCase):
    def setUp(self):
        temp = tempfile.TemporaryDirectory()
        self.addCleanup(temp.cleanup)
        self.root = Path(temp.name)

    def artifact_runner(self, kind, contents):
        def run(command, *, cwd, env, **kwargs):
            self.assertEqual(env["LARKSUITE_CLI_CONFIG_DIR"], delivery.CONFIG_DIR)
            self.assertEqual(command[-4:], ["--profile", "pika", "--as", "bot"])
            if command[2] in {"images", "files"}:
                field, path = argument(command, "--file").split("=", 1)
                self.assertEqual(field, kind)
                self.assertFalse(Path(path).is_absolute())
                self.assertEqual((cwd / path).read_bytes(), contents)
                return success(**{kind + "_key": "img_uploaded" if kind == "image" else "file_uploaded"})
            self.assertEqual(command[2], "+messages-reply")
            self.assertEqual(argument(command, "--message-id"), "om_original")
            return success(message_id="om_sent")

        return Mock(side_effect=run)

    def test_picture_reply_uploads_then_targets_original_with_stable_uuid(self):
        path = self.root / "图表.png"
        path.write_bytes(b"png")
        runner = self.artifact_runner("image", b"png")
        first = delivery.send_image_reply("om_original", path, lark_runner=runner)
        retry = delivery.send_image_reply("om_original", path, lark_runner=runner)
        self.assertTrue(first["ok"], first)
        self.assertEqual(first["message_id"], "om_sent")
        upload, reply = first["commands"]
        self.assertEqual(json.loads(argument(upload, "--data")), {"image_type": "message"})
        self.assertEqual(json.loads(argument(reply, "--content")), {"image_key": "img_uploaded"})
        self.assertEqual(argument(reply, "--msg-type"), "image")
        self.assertEqual(first["idempotency_key"], retry["idempotency_key"])
        self.assertEqual(uuid.UUID(first["idempotency_key"]).version, 5)
        path.write_bytes(b"new image")
        changed = delivery.send_image_reply("om_original", path, lark_runner=runner, dry_run=True)
        self.assertNotEqual(first["idempotency_key"], changed["idempotency_key"])

    def test_file_reply_infers_or_accepts_override(self):
        for ext, expected in (
            ("OPUS", "opus"),
            ("mp4", "mp4"),
            ("pdf", "pdf"),
            ("docx", "doc"),
            ("xlsx", "xls"),
            ("pptx", "ppt"),
            ("txt", "stream"),
        ):
            with self.subTest(ext=ext):
                path = self.root / f"报告.{ext}"
                path.write_bytes(b"file")
                runner = self.artifact_runner("file", b"file")
                result = delivery.send_file_reply("om_original", path, lark_runner=runner)
                self.assertTrue(result["ok"], result)
                upload, reply = result["commands"]
                self.assertEqual(
                    json.loads(argument(upload, "--data")), {"file_name": path.name, "file_type": expected}
                )
                self.assertEqual(json.loads(argument(reply, "--content")), {"file_key": "file_uploaded"})
        result = delivery.send_file_reply("om_original", path, file_type="pdf", dry_run=True)
        self.assertEqual(json.loads(argument(result["commands"][0], "--data"))["file_type"], "pdf")

    def test_file_reply_reports_upload_and_reply_failures(self):
        path = self.root / "report.pdf"
        path.write_bytes(b"file")
        missing_key = Mock(return_value=success())
        result = delivery.send_file_reply("om_original", path, lark_runner=missing_key)
        self.assertFalse(result["ok"])
        self.assertEqual(result["stage"], "upload")
        missing_key.assert_called_once()

        runner = Mock(side_effect=[success(file_key="file_uploaded"), success()])
        result = delivery.send_file_reply("om_original", path, lark_runner=runner)
        self.assertFalse(result["ok"])
        self.assertEqual(result["stage"], "reply")
        self.assertEqual(result["file_key"], "file_uploaded")

    def doc_runner(self, *, listed=None, error_at=None, link_share="closed", auto_grant=None):
        grants = []

        def run(command, *, env, **kwargs):
            self.assertEqual(env["LARKSUITE_CLI_CONFIG_DIR"], delivery.CONFIG_DIR)
            self.assertEqual(command[-4:], ["--profile", "pika", "--as", "bot"])
            action = command[2]
            if action == error_at:
                error = {
                    "ok": False,
                    "error": {"code": 99991679, "message": "missing scope", "missing_scopes": ["docs:test"]},
                }
                return subprocess.CompletedProcess(command, 1, "", json.dumps(error))
            if action == "+create":
                self.assertEqual(argument(command, "--doc-format"), "markdown")
                self.assertEqual(argument(command, "--content"), "-")
                self.assertEqual(kwargs["input"], "# 摘要\n\n正文")
                return success(
                    document={"document_id": "doxcnToken", "url": "https://example.feishu.cn/docx/doxcnToken"},
                    permission_grant=auto_grant,
                )
            if action == "+member-add":
                self.assertEqual(argument(command, "--token"), "doxcnToken")
                self.assertEqual(argument(command, "--type"), "docx")
                self.assertIn("--yes", command)
                grants.append(
                    {
                        "member_type": argument(command, "--member-type"),
                        "member_id": argument(command, "--member-id"),
                        "perm": argument(command, "--perm"),
                    }
                )
                return success(member=grants[-1])
            if action == "+fetch":
                self.assertEqual(argument(command, "--doc"), "doxcnToken")
                return success(document={"document_id": "doxcnToken", "content": "摘要"})
            if action == "+member-list":
                self.assertEqual(argument(command, "--token"), "doxcnToken")
                return success(items=grants if listed is None else listed)
            if action == "+permission-get-setting":
                self.assertEqual(argument(command, "--token"), "doxcnToken")
                return success(permission_public={"link_share_entity": link_share})
            if action == "permission.public":
                return success()
            self.fail(f"Unexpected command {command}")

        return Mock(side_effect=run)

    def publish(self, runner, **kwargs):
        return delivery.publish_feishu_doc("交付", "# 摘要\n\n正文", lark_runner=runner, **kwargs)

    def test_doc_grants_chat_and_explicit_users_and_verifies_all(self):
        runner = self.doc_runner()
        result = self.publish(
            runner,
            audience_chat_id="oc_team",
            audience_user_ids=["ou_one", "ou_two", "ou_one"],
            folder_token="fldFolder",
        )
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["doc_token"], "doxcnToken")
        self.assertEqual(result["url"], "https://example.feishu.cn/docx/doxcnToken")
        self.assertEqual(
            result["verified_permissions"],
            [
                {"member_type": "openchat", "member_id": "oc_team", "perm": "view"},
                {"member_type": "openid", "member_id": "ou_one", "perm": "view"},
                {"member_type": "openid", "member_id": "ou_two", "perm": "view"},
            ],
        )
        self.assertEqual(
            [argv[2] for argv in result["commands"]],
            [
                "+create",
                "+member-add",
                "+member-add",
                "+member-add",
                "+fetch",
                "+member-list",
                "+permission-get-setting",
            ],
        )
        self.assertEqual(argument(result["commands"][0], "--parent-token"), "fldFolder")

    def test_doc_with_no_audience_only_checks_readback(self):
        result = self.publish(self.doc_runner())
        self.assertTrue(result["ok"], result)
        self.assertEqual(result["verified_permissions"], [])
        self.assertEqual([argv[2] for argv in result["commands"]], ["+create", "+fetch"])

    def test_doc_missing_or_insufficient_member_permissions_are_failures(self):
        for listed in ([], [{"member_type": "openid", "member_id": "ou_one", "perm": "view"}]):
            result = self.publish(self.doc_runner(listed=listed), audience_user_ids=["ou_one"], permission="edit")
            self.assertFalse(result["ok"])
            self.assertEqual(result["stage"], "verify_permissions")
            self.assertEqual(result["doc_token"], "doxcnToken")
            self.assertEqual(result["verified_permissions"], [])
            self.assertEqual(result["diagnostics"]["expected_permission"], "edit")

    def test_doc_rejects_excess_permissions_and_unexpected_members(self):
        requested = {"member_type": "openid", "member_id": "ou_one", "perm": "view"}
        for perm in ("edit", "full_access"):
            with self.subTest(perm=perm):
                runner = self.doc_runner(listed=[requested, dict(requested, perm=perm)])
                result = self.publish(runner, audience_user_ids=["ou_one"])
                self.assertFalse(result["ok"])
                self.assertEqual(result["stage"], "verify_permissions")
                self.assertEqual(result["verified_permissions"], [])
                self.assertEqual(result["diagnostics"]["perm"], perm)
        extra = dict(requested, member_id="ou_extra")
        result = self.publish(self.doc_runner(listed=[requested, extra]), audience_user_ids=["ou_one"])
        self.assertFalse(result["ok"])
        self.assertEqual(result["diagnostics"]["unexpected_member"], extra)

    def test_doc_blocks_an_automatic_grant_outside_the_requested_acl(self):
        for member_id in ("ou_extra", "ou_one"):
            auto_grant = {
                "status": "granted",
                "member_type": "openid",
                "user_open_id": member_id,
                "perm": "full_access",
            }
            with self.subTest(member_id=member_id):
                runner = self.doc_runner(auto_grant=auto_grant)
                result = self.publish(runner, audience_user_ids=["ou_one"])
                self.assertFalse(result["ok"])
                self.assertEqual(result["stage"], "verify_permissions")
                self.assertEqual(result["diagnostics"]["permission_grant"], auto_grant)
                runner.assert_called_once()
        result = self.publish(
            self.doc_runner(auto_grant=auto_grant), audience_user_ids=["ou_one"], permission="full_access"
        )
        self.assertTrue(result["ok"], result)

    def test_doc_requires_explicitly_closed_link_sharing(self):
        for sharing in ("anyone_readable", "tenant_editable", "partner_tenant_readable", None):
            with self.subTest(sharing=sharing):
                result = self.publish(self.doc_runner(link_share=sharing), audience_chat_id="oc_team")
                self.assertFalse(result["ok"])
                self.assertEqual(result["stage"], "verify_permissions")
                self.assertEqual(result["verified_permissions"], [])
                self.assertEqual(result["diagnostics"]["link_share_entity"], sharing)

    def test_doc_refuses_an_incomplete_collaborator_list(self):
        runner = self.doc_runner()
        original = runner.side_effect

        def run(command, **kwargs):
            response = original(command, **kwargs)
            if command[2] == "+member-list":
                response["data"]["has_more"] = True
            return response

        runner.side_effect = run
        result = self.publish(runner, audience_chat_id="oc_team")
        self.assertFalse(result["ok"])
        self.assertEqual(result["stage"], "verify_permissions")
        self.assertIn("完整", result["error"])

    def test_shared_lark_subprocess_uses_launchagent_path(self):
        for environment, path in (({}, "/usr/bin:/bin"), ({"PATH": "/custom/bin"}, "/custom/bin")):
            with (
                self.subTest(environment=environment),
                patch.dict(os.environ, environment, clear=True),
                patch.object(delivery.subprocess, "run", return_value=success()) as run,
            ):
                delivery._call_lark(delivery._command("whoami"))
                self.assertEqual(run.call_args.kwargs["env"]["PATH"], "/opt/homebrew/bin:" + path)

    def test_doc_rejects_invalid_audiences_before_creating(self):
        runner = Mock()
        result = self.publish(runner, audience_user_ids=["oc_bad"])
        self.assertFalse(result["ok"])
        self.assertEqual(result["stage"], "validate")
        self.assertEqual(result["commands"], [])
        runner.assert_not_called()

    def test_doc_cli_failures_expose_stage_and_diagnostics(self):
        for failure, stage in (
            ("+create", "create"),
            ("+member-add", "grant"),
            ("+fetch", "verify_document"),
            ("+member-list", "verify_permissions"),
            ("+permission-get-setting", "verify_permissions"),
        ):
            with self.subTest(stage=stage):
                result = self.publish(self.doc_runner(error_at=failure), audience_chat_id="oc_team")
                self.assertFalse(result["ok"])
                self.assertEqual(result["stage"], stage)
                self.assertEqual(result["verified_permissions"], [])
                self.assertEqual(result["diagnostics"]["missing_scopes"], ["docs:test"])

    def test_dry_runs_never_call_runner_and_preview_full_sequence(self):
        path = self.root / "image.png"
        path.write_bytes(b"png")
        runner = Mock(side_effect=AssertionError("dry_run called lark"))
        image = delivery.send_image_reply("om_original", path, lark_runner=runner, dry_run=True)
        file = delivery.send_file_reply("om_original", path, lark_runner=runner, dry_run=True)
        document = self.publish(runner, audience_chat_id="oc_team", audience_user_ids=["ou_one"], dry_run=True)
        for result, count in ((image, 2), (file, 2), (document, 6)):
            self.assertTrue(result["ok"], result)
            self.assertTrue(result["dry_run"])
            self.assertEqual(len(result["commands"]), count)
            self.assertTrue(all("--dry-run" in command for command in result["commands"]))
        self.assertIsNone(image["message_id"])
        self.assertIsNone(document["doc_token"])
        self.assertEqual(document["verified_permissions"], [])
        runner.assert_not_called()

    def test_upload_reply_returns_thread_id_and_parallel_upload(self):
        p1 = self.root / "a.png"
        p2 = self.root / "b.pdf"
        p1.write_bytes(b"pngdata")
        p2.write_bytes(b"%PDF-1.4")

        def run(command, **kwargs):
            if command[2] == "images":
                return success(image_key="img_v3_a")
            if command[2] == "files":
                return success(file_key="file_v3_b")
            if command[2] == "+messages-reply":
                return success(message_id="om_reply_1", thread_id="omt_thread_1")
            self.fail(f"Unexpected command {command}")

        runner = Mock(side_effect=run)
        single = delivery.send_image_reply("om_original", p1, lark_runner=runner)
        self.assertTrue(single["ok"])
        self.assertEqual(single["thread_id"], "omt_thread_1")

        uploaded = delivery.upload_attachments_parallel(
            [{"kind": "image", "path": p1}, {"kind": "file", "path": p2}],
            lark_runner=runner,
        )
        self.assertEqual(len(uploaded), 2)
        self.assertTrue(all(item["ok"] for item in uploaded))
        self.assertEqual(uploaded[0]["image_key"], "img_v3_a")
        self.assertEqual(uploaded[1]["file_key"], "file_v3_b")
        sent = delivery.send_uploaded_reply("om_original", uploaded[1], lark_runner=runner)
        self.assertTrue(sent["ok"])
        self.assertEqual(sent["thread_id"], "omt_thread_1")

    def test_parallel_partial_failure_cleans_both_staging_directories(self):
        long_name = "a." + "x" * 252
        files = [self.root / name for name in (long_name, "bad.txt")]
        for path in files:
            path.write_bytes(b"content")
        staging = []

        def upload(command, *, cwd, **kwargs):
            staging.append(cwd)
            if json.loads(argument(command, "--data"))["file_name"] == "bad.txt":
                raise ConnectionResetError("reset")
            return success(file_key="file_good")

        results = delivery.upload_attachments_parallel(
            [dict(kind="file", path=path) for path in files], lark_runner=upload
        )
        self.assertEqual([item["ok"] for item in results], [True, False])
        self.assertEqual(results[1]["stage"], "upload")
        self.assertIn("reset", results[1]["error"])
        self.assertEqual(len(staging), 2)
        self.assertFalse(any(path.exists() for path in staging))

    def test_doc_auto_closes_link_sharing_and_paginates_member_list(self):
        state = {"link_share": "tenant_readable"}
        grants = []

        def run(command, **kwargs):
            action = command[2]
            if action == "+create":
                return success(
                    document={"document_id": "doxcnToken", "url": "https://example.feishu.cn/docx/doxcnToken"}
                )
            if action == "+member-add":
                grants.append(
                    {
                        "member_type": argument(command, "--member-type"),
                        "member_id": argument(command, "--member-id"),
                        "perm": argument(command, "--perm"),
                    }
                )
                return success(member=grants[-1])
            if action == "+fetch":
                return success(document={"document_id": "doxcnToken", "content": "ok"})
            if action == "+member-list":
                return success(items=grants[:1], has_more=True, page_token="pg2")
            if command[1] == "api" and command[2] == "GET":
                return success(items=grants[1:], has_more=False)
            if action == "+permission-get-setting":
                return success(permission_public={"link_share_entity": state["link_share"]})
            if action == "permission.public":
                state["link_share"] = "closed"
                return success()
            self.fail(f"Unexpected command {command}")

        result = self.publish(Mock(side_effect=run), audience_chat_id="oc_team", audience_user_ids=["ou_one"])
        self.assertTrue(result["ok"], result)
        self.assertEqual(len(result["verified_permissions"]), 2)

    def test_media_merge_forward_child_cap_and_audio_timeout_warning(self):
        children = [
            {
                "message_id": f"om_child_{i}",
                "upper_message_id": "om_mf_1",
                "create_time": str(1764800000000 + i),
                "msg_type": "text",
                "body": {"content": json.dumps({"text": f"msg {i}"})},
            }
            for i in range(35)
        ]
        items = [{"message_id": "om_mf_1", "chat_id": "oc_1", "msg_type": "merge_forward"}, *children]
        runner = Mock(return_value=success(items=items))
        res = media.extract_media_event(
            {"message_id": "om_mf_1", "chat_id": "oc_1", "message_type": "merge_forward", "content": "{}"},
            lark_runner=runner,
            media_dir=self.root,
        )
        self.assertEqual(len(res["text"].splitlines()), 30)
        self.assertTrue(any("截取前 30 条" in w for w in res["warnings"]))

        # Audio timeout keeps local file and adds readable warning
        def dl_runner(command, *, cwd=None, **kwargs):
            (Path(cwd) / "resource.opus").write_bytes(b"OggS")
            return success(saved_path="resource.opus", size_bytes=4, file_name="voice.opus")

        res_audio = media.extract_media_event(
            {
                "message_id": "om_aud_1",
                "chat_id": "oc_1",
                "message_type": "audio",
                "content": json.dumps({"file_key": "file_abc", "duration": 5000}),
            },
            lark_runner=Mock(side_effect=dl_runner),
            media_dir=self.root,
            transcribe_fn=Mock(side_effect=TimeoutError("timeout")),
        )
        self.assertEqual(len(res_audio["attachments"]), 1)
        self.assertTrue(any("转写超时" in w for w in res_audio["warnings"]))


if __name__ == "__main__":
    unittest.main()
