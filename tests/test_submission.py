"""在真实 SDK 上模拟 MaiBot 的 RPC 响应，使用临时语录库验证投稿。"""

import base64
import hashlib
import json
import unittest
from pathlib import Path
from tempfile import TemporaryDirectory
from unittest.mock import patch

from maibot_sdk.context import PluginContext, PluginPaths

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
            self.assertEqual(args["stream_id"], "group-stream")
            self.assertEqual(args["message_id"], "123")
            self.assertTrue(args["include_binary_data"])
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

    async def submit(self):
        return await self.bot.handle_submit_quote(
            platform="qq", group_id="10", user_id="20", stream_id="group-stream",
            message={"raw_message": [{"type": "reply", "data": {"target_message_id": "123"}}]},
        )

    async def test_submit_and_retrieve_image_from_hash(self):
        await self.submit()
        self.assertIn("投稿成功", self.sent[-1]["text"])
        self.assertEqual(self.lookups, [HASH])
        await self.bot.handle_random_quote(
            platform="qq", group_id="10", stream_id="group-stream", matched_groups={"quote_id": "1"}
        )
        self.assertEqual(self.sent[-1]["segments"][1]["content"], IMAGE)

    async def test_inline_image_and_hash_lookup_share_one_quote(self):
        self.segment = {"type": "image", "binary_data_base64": IMAGE}
        self.assertTrue((await self.submit())[0])
        self.assertEqual(self.lookups, [])
        self.segment = {"type": "image", "hash": HASH, "binary_data_base64": None}
        await self.submit()
        self.assertIn("已经投稿过了，语录编号：#1", self.sent[-1]["text"])
        self.assertEqual(self.lookups, [HASH])

    async def test_complete_image_does_not_need_the_library(self):
        self.media = RuntimeError("未注册的能力: image.get_by_hash")
        self.segment["binary_data_base64"] = IMAGE
        self.assertTrue((await self.submit())[0])
        self.assertEqual(self.lookups, [])

    async def test_old_host_missing_image_can_retry_with_inline_image(self):
        self.media = RuntimeError("未注册的能力: image.get_by_hash")
        self.assertFalse((await self.submit())[0])
        self.assertIn("重新发送原图", self.sent[-1]["text"])
        self.segment["binary_data_base64"] = IMAGE
        self.assertTrue((await self.submit())[0])
        self.assertIn("语录编号：#1", self.sent[-1]["text"])

    async def test_invalid_inline_image_can_be_recovered(self):
        self.segment["binary_data_base64"] = "!!!"
        self.assertTrue((await self.submit())[0])
        self.assertEqual(self.lookups, [HASH])

    async def test_missing_hash_never_queries_the_library(self):
        self.segment = {"type": "image"}
        self.assertFalse((await self.submit())[0])
        self.assertEqual(self.lookups, [])
        self.assertIn("无法获取图片数据", self.sent[-1]["text"])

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
