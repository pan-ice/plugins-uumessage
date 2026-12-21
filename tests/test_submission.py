"""在真实 SDK 上模拟 MaiBot 的 RPC 响应，使用临时语录库验证投稿和 WebUI 列表。"""

from io import BytesIO
from pathlib import Path
from tempfile import TemporaryDirectory
from typing import Tuple
from unittest.mock import patch

from maibot_sdk.context import PluginContext, PluginPaths
from PIL import Image

import base64
import hashlib
import json
import unittest

import plugin


MANIFEST = json.loads(Path(plugin.__file__).with_name("_manifest.json").read_text(encoding="utf-8"))
IMAGE = "iVBORw0KGgoAAAANSUhEUgAAAAEAAAABCAQAAAC1HAwCAAAAC0lEQVR42mNk+A8AAQUBAScY42YAAAAASUVORK5CYII="
HASH = hashlib.sha256(base64.b64decode(IMAGE)).hexdigest()


class SubmissionTest(unittest.IsolatedAsyncioTestCase):
    async def asyncSetUp(self):
        root = Path(self.enterContext(TemporaryDirectory())).resolve()
        self.enterContext(patch.object(plugin, "LEGACY_DATA_DIR", root / "legacy"))
        self.segment = {"type": "image", "hash": HASH}
        self.media = {"success": True, "image": {"hash": HASH, "base64": IMAGE}}
        self.sent = []
        self.lookups = []
        self.bot = plugin.create_plugin()
        self.bot._set_context(PluginContext(MANIFEST["id"], self.rpc, PluginPaths(root, root)))
        self.bot.set_plugin_config({})
        await self.bot.on_load()
        self.addAsyncCleanup(self.bot.on_unload)

    async def rpc(self, method, plugin_id, payload, **kwargs):
        capability, args = payload["capability"], payload["args"]
        self.assertIn(capability, MANIFEST["capabilities"])
        if capability == "message.get_by_id":
            self.assertEqual(args["stream_id"], self.stream_id)
            self.assertEqual(args["message_id"], "123")
            self.assertFalse(args["include_binary_data"])
            return {"success": True, "message": {"raw_message": [self.segment]}}
        if capability == "image.get_by_hash":
            self.lookups.append(args["hash"])
            if isinstance(self.media, Exception):
                raise self.media
            return self.media
        if capability in ("send.text", "send.hybrid"):
            self.sent.append(args)
            return {"success": True}
        self.fail(f"意外调用 {capability}")

    async def submit(
        self, *, group_id: str = "10", user_id: str = "20", nickname: str = ""
    ) -> Tuple[bool, str, bool]:
        self.stream_id = f"group-stream-{group_id}"
        return await self.bot.handle_submit_quote(
            platform="qq", group_id=group_id, user_id=user_id, stream_id=self.stream_id,
            message={
                "message_info": {"user_info": {"user_nickname": nickname}},
                "raw_message": [{"type": "reply", "data": {"target_message_id": "123"}}],
            },
        )

    async def test_submit_and_retrieve_image_from_hash(self):
        await self.submit()
        self.assertIn("投稿成功", self.sent[-1]["text"])
        self.assertEqual(self.lookups, [HASH])
        await self.bot.handle_random_quote(
            platform="qq", group_id="10", stream_id=self.stream_id, matched_groups={"quote_id": "1"}
        )
        self.assertEqual(self.sent[-1]["segments"][1]["content"], IMAGE)

    async def test_duplicate_submission_keeps_original_quote_number(self):
        self.assertTrue((await self.submit())[0])
        self.assertFalse((await self.submit())[0])
        self.assertIn("已经投稿过了，语录编号：#1", self.sent[-1]["text"])
        self.assertEqual((await self.bot.webui_list())["total"], 1)

    async def test_webui_filters_by_submitter_with_group_and_quote_number(self):
        self.assertTrue((await self.submit(user_id="12345", nickname="小Mai_100%"))[0])
        self.assertTrue((await self.submit(group_id="11", user_id="123456", nickname="小Mai"))[0])

        exact = await self.bot.webui_list(submitter=" 12345 ")
        self.assertEqual([row["id"] for row in exact["rows"]], ["1"])
        self.assertEqual((await self.bot.webui_list(submitter="小mai"))["total"], 2)
        self.assertEqual((await self.bot.webui_list(submitter="_100%"))["total"], 1)
        self.assertEqual((await self.bot.webui_list(submitter="%"))["total"], 1)
        self.assertEqual((await self.bot.webui_list(submitter="  "))["total"], 2)
        filtered = await self.bot.webui_list(group_id="11", submitter="Mai", quote_id="#2")
        self.assertEqual([row["user_id"] for row in filtered["rows"]], ["123456"])
        self.assertEqual((await self.bot.webui_list(group_id="11", submitter="12345"))["total"], 0)
        self.assertEqual((await self.bot.webui_list(quote_id="#2", submitter="12345"))["total"], 0)

    async def test_webui_lists_quotes_in_numeric_order_across_pages(self):
        for color in range(22):
            with BytesIO() as buffer, Image.new("L", (1, 1), color) as image:
                image.save(buffer, format="PNG")
                data = buffer.getvalue()
            digest = hashlib.sha256(data).hexdigest()
            self.segment["hash"] = digest
            self.media["image"] = {"hash": digest, "base64": base64.b64encode(data).decode("ascii")}
            self.assertTrue((await self.submit(user_id="120" if color == 0 else "20"))[0])

        for group_id in ("", "10"):
            for options, expected in (
                ({}, range(1, 23)),
                ({"descending": True}, range(22, 0, -1)),
                ({"descending": False}, range(1, 23)),
                ({"submitter": "20"}, range(2, 23)),
                ({"submitter": "20", "descending": True}, range(22, 1, -1)),
            ):
                with self.subTest(group_id=group_id, options=options):
                    first = await self.bot.webui_list(group_id=group_id, page=1, **options)
                    second = await self.bot.webui_list(group_id=group_id, page=2, **options)
                    self.assertEqual((first["total"], first["pages"]), (len(expected), 2))
                    self.assertEqual([row["id"] for row in first["rows"]], [str(n) for n in expected[:20]])
                    self.assertEqual([row["id"] for row in second["rows"]], [str(n) for n in expected[20:]])

    async def test_inline_image_cannot_replace_missing_library_image(self):
        self.media = {"success": True, "image": None}
        self.segment["binary_data_base64"] = IMAGE
        self.assertFalse((await self.submit())[0])
        self.assertEqual(self.lookups, [HASH])
        self.assertEqual((await self.bot.webui_list())["total"], 0)

    async def test_inline_image_without_hash_is_rejected(self):
        self.segment = {"type": "image", "binary_data_base64": IMAGE}
        self.assertFalse((await self.submit())[0])
        self.assertIn("图片哈希", self.sent[-1]["text"])
        self.assertEqual(self.lookups, [])
        self.assertEqual((await self.bot.webui_list())["total"], 0)

    async def test_hash_is_normalized_for_lookup(self):
        self.segment["hash"] = HASH.upper()
        self.assertTrue((await self.submit())[0])
        self.assertEqual(self.lookups, [HASH])

    async def test_missing_or_invalid_hash_never_queries_the_library(self):
        for segment in ({"type": "image"}, {"type": "image", "hash": "invalid"}):
            with self.subTest(segment=segment):
                self.segment = segment
                self.assertFalse((await self.submit())[0])
                self.assertIn("无法获取图片数据", self.sent[-1]["text"])
        self.assertEqual(self.lookups, [])

    async def test_lookup_failure_does_not_create_a_quote(self):
        for failure in (TimeoutError(), RuntimeError("拒绝调用"), {"success": True, "image": None}):
            with self.subTest(failure=failure):
                self.media = failure
                self.assertFalse((await self.submit())[0])
                self.assertIn("无法获取图片数据", self.sent[-1]["text"])
        await self.bot.handle_random_quote(platform="qq", group_id="10", stream_id="group-stream")
        self.assertIn("本群还没有语录", self.sent[-1]["text"])

    async def test_wrong_or_corrupted_image_cannot_be_saved(self):
        for image in (
            {"hash": "0" * 64, "base64": IMAGE},
            {"hash": HASH, "base64": "!!!"},
            {"hash": HASH, "base64": "d3Jvbmc="},
        ):
            with self.subTest(image=image):
                self.media["image"] = image
                self.assertFalse((await self.submit())[0])
        await self.bot.handle_random_quote(platform="qq", group_id="10", stream_id="group-stream")
        self.assertIn("本群还没有语录", self.sent[-1]["text"])
