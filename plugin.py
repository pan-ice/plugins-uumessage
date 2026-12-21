"""群友语录 — 群聊图片投稿与随机语录插件"""

from __future__ import annotations

from contextlib import closing
from io import BytesIO
from pathlib import Path
from shutil import copytree
from stat import S_ISDIR, S_ISREG
from tempfile import TemporaryDirectory, TemporaryFile
from typing import Any, BinaryIO, Callable, Dict, List, Literal, NamedTuple, Optional, Tuple, TypeVar, Union
from uuid import uuid4
from zipfile import ZIP_FILECOUNT_LIMIT, ZIP_STORED, ZipFile

import asyncio
import base64
import hashlib
import json
import re
import sqlite3
import time

from maibot_sdk import API, Command, Field, MaiBotPlugin, PluginConfigBase
from PIL import Image


# ---------------------------------------------------------------------------
# 路径常量
# ---------------------------------------------------------------------------

LEGACY_DATA_DIR = Path(__file__).resolve().parent / "data"
QUOTE_DB_NAME = "quotes.db"
QUOTE_DB_FILES = frozenset(f"{QUOTE_DB_NAME}{suffix}" for suffix in ("", "-journal", "-shm", "-wal"))
QUOTE_MIGRATION_VERSION = 1
MAX_QUOTE_ID = 2**63 - 1
GROUP_ROLE_TIMEOUT_SECONDS = 8
MIB = 1024 * 1024
GROUP_EXPORT_CHUNK_BYTES = MIB
GROUP_EXPORT_RETENTION_MS = 5 * 60 * 1000
_QuoteIOResult = TypeVar("_QuoteIOResult")
ZIP_DIRECTORY_END_BYTES = 22
ZIP_ENTRY_HEADER_BYTES = 76
WEBUI_PAGE_SIZE = 20
WEBUI_PREVIEW_MAX_BYTES = 360 * 1024
QUOTE_PREVIEW_MAX_PIXELS = 32_000_000


# ---------------------------------------------------------------------------
# 配置模型
# ---------------------------------------------------------------------------


class PluginSectionConfig(PluginConfigBase):
    """插件基础配置。"""

    __ui_label__ = "插件"
    __ui_icon__ = "package"
    __ui_order__ = 0

    enabled: bool = Field(default=True, description="是否启用群友语录插件")
    config_version: str = Field(default="1.1.1", description="配置版本")


class LimitsConfig(PluginConfigBase):
    """限制配置。"""

    __ui_label__ = "限制"
    __ui_icon__ = "shield"
    __ui_order__ = 1

    max_quotes_per_group: int = Field(
        default=500,
        ge=1,
        description="每个群最大语录数量，至少为 1，超出后自动清理最旧记录",
    )
    export_zip_max_mib: int = Field(
        default=200,
        ge=1,
        le=1024,
        description="/语录列表导出的单个 ZIP 最大体积（MiB），超出时自动分卷",
        json_schema_extra={"label": "导出 ZIP 单卷上限（MiB）"},
    )


class GroupQuotesConfig(PluginConfigBase):
    """群友语录插件配置。"""

    plugin: PluginSectionConfig = Field(default_factory=PluginSectionConfig)
    limits: LimitsConfig = Field(default_factory=LimitsConfig)


# ---------------------------------------------------------------------------
# 插件主类
# ---------------------------------------------------------------------------


class GroupQuotesPlugin(MaiBotPlugin):
    """群友语录插件：群内图片投稿与随机语录。"""

    config_model = GroupQuotesConfig

    def __init__(self) -> None:
        super().__init__()
        self._export_task: Optional[asyncio.Task[None]] = None

    @property
    def _storage_dir(self) -> Path:
        return self.ctx.paths.data_dir / "quotes"

    # ---- 生命周期 ----

    async def on_load(self) -> None:
        """插件加载时初始化数据目录和数据库。"""
        migrated_from = await asyncio.to_thread(
            _initialize_storage, self._storage_dir, LEGACY_DATA_DIR, plugin_id=self.ctx.plugin_id
        )
        if migrated_from is not None:
            self.ctx.logger.info("已从 %s 迁移群友语录至 %s，旧数据已保留", migrated_from, self._storage_dir)
        self.ctx.logger.info("群友语录插件已加载")

    async def on_unload(self) -> None:
        """停止导出后卸载插件。"""
        task = self._export_task
        if task is not None and not task.done():
            task.cancel()
            await asyncio.gather(task, return_exceptions=True)
        self.ctx.logger.info("群友语录插件已卸载")

    async def on_config_update(self, scope: str, config_data: Dict[str, Any], version: str) -> None:
        """配置热重载时执行。"""

    @API("quotes_webui_groups", public=False)
    async def webui_groups(self) -> Dict[str, Any]:
        group_ids = await asyncio.to_thread(_list_quote_group_ids, self._storage_dir)
        if not group_ids:
            return {"groups": []}
        streams = await self.ctx.chat.get_group_streams(platform="qq")
        if not isinstance(streams, list):
            raise RuntimeError("未能从 MaiBot 读取群聊列表")
        names = {str(stream["group_id"]): stream["group_name"] for stream in streams if stream["group_name"]}
        return {"groups": [{"id": group_id, "name": names.get(group_id, "")} for group_id in group_ids]}

    @API("quotes_webui_list", public=False)
    async def webui_list(
        self,
        group_id: str = "",
        quote_id: str = "",
        page: int = 1,
        descending: bool = False,
        submitter: str = "",
    ) -> Dict[str, Any]:
        number = _parse_quote_id(quote_id)
        if quote_id.strip() and number is None:
            return {"error": "请输入有效的语录编号，例如 #12。"}
        return await asyncio.to_thread(
            _list_quotes, self._storage_dir, group_id, number, page, descending, submitter.strip()
        )

    @API("quotes_webui_preview", public=False)
    async def webui_preview(self, quote_id: str, group_id: str) -> Dict[str, str]:
        number = _parse_quote_id(quote_id)
        if number is None or not group_id:
            return {"error": "缺少有效的语录编号或群号。"}
        try:
            return await asyncio.to_thread(_preview_quote, self._storage_dir, number, group_id)
        except (OSError, ValueError) as error:
            self.ctx.logger.error("预览群 %s 的语录 #%d 失败：%s", group_id, number, error)
            return {"error": "无法读取语录图片，请检查插件日志。"}

    @API("quotes_webui_delete", public=False)
    async def webui_delete(self, quote_id: str, group_id: str) -> Dict[str, str]:
        number = _parse_quote_id(quote_id)
        if number is None or not group_id:
            return {"error": "缺少有效的语录编号或群号。"}
        try:
            outcome, _ = await asyncio.to_thread(_delete_quote, self._storage_dir, number, group_id=group_id)
        except ValueError as error:
            return {"error": str(error)}
        if outcome != "deleted":
            return {"error": "这条语录已不存在，请刷新列表。"}
        return {"message": f"已删除语录 #{number}。"}

    # ---- /投稿 ----

    @Command("submit_quote", description="投稿群友语录（回复图片使用）", pattern=r"/投稿")
    async def handle_submit_quote(
        self,
        stream_id: str = "",
        group_id: str = "",
        user_id: str = "",
        message: Optional[Dict[str, Any]] = None,
        platform: str = "",
        **kwargs: Any,
    ) -> Tuple[bool, str, bool]:
        """处理 /投稿 命令：回复一条含图片的消息，将该图片投稿到本群语录库。"""
        del kwargs

        # 1. 仅支持群聊
        if platform != "qq" or not group_id:
            await self.ctx.send.text("群友语录仅支持 QQ 群聊使用", stream_id)
            return False, "非群聊消息", True

        # 2. 从当前消息中找 reply 组件
        if not message or not isinstance(message, dict):
            await self.ctx.send.text("无法获取消息内容", stream_id)
            return False, "消息为空", True

        raw_message = message.get("raw_message", [])
        reply_component = _find_component(raw_message, "reply")

        if not reply_component:
            await self.ctx.send.text("请回复一张图片来投稿 /投稿", stream_id)
            return False, "无回复", True

        # 3. 提取被回复消息 ID
        reply_data = reply_component.get("data", {})
        if isinstance(reply_data, dict):
            target_message_id = str(reply_data.get("target_message_id", "")).strip()
        else:
            target_message_id = str(reply_data).strip()

        if not target_message_id:
            await self.ctx.send.text("无法获取被回复的消息", stream_id)
            return False, "无目标消息 ID", True

        # 4. 仅在当前聊天流查询被回复的消息，不请求图片二进制。
        # ctx.message.get_by_id 成功时直接返回消息字典（SDK 已解包 success/message），
        # 失败时返回 None 或包含 error 的字典。
        replied_message = await self.ctx.message.get_by_id(target_message_id, stream_id=stream_id)
        if not isinstance(replied_message, dict) or not replied_message or "error" in replied_message:
            error_msg = replied_message.get("error", "未知错误") if isinstance(replied_message, dict) else "返回为空"
            self.ctx.logger.warning(f"获取被回复消息失败: {error_msg}")
            await self.ctx.send.text("被回复的消息不存在或已过期", stream_id)
            return False, "获取消息失败", True

        # 5. 从被回复消息中找图片组件
        replied_raw = replied_message.get("raw_message", [])
        image_component = _find_component(replied_raw, "image")

        if not image_component:
            await self.ctx.send.text("被回复的消息中没有图片", stream_id)
            return False, "无图片", True

        # 6. 用被回复消息中的 SHA-256 哈希从 MaiBot 图片库读取原图。
        image_hash = str(image_component.get("hash") or "").strip().lower()
        if not re.fullmatch(r"[0-9a-f]{64}", image_hash):
            await self.ctx.send.text(
                "无法获取图片数据，缺少有效的图片哈希。请重新发送原图后再回复 /投稿。", stream_id
            )
            return False, "无有效图片哈希", True

        image_bytes = await self._get_image_by_hash(image_hash)
        if not image_bytes:
            await self.ctx.send.text("无法获取图片数据，请重新发送原图后再回复 /投稿。", stream_id)
            return False, "无图片数据", True

        # 7. 获取投稿者昵称
        user_nickname = _extract_user_nickname(message)

        quote_id, created = await asyncio.to_thread(
            _save_quote,
            self._storage_dir,
            group_id=group_id,
            user_id=user_id,
            user_nickname=user_nickname,
            message_id=target_message_id,
            image_hash=image_hash,
            image_bytes=image_bytes,
            max_quotes=self.config.limits.max_quotes_per_group,
        )
        if not created:
            await self.ctx.send.text(f"这张图片已经投稿过了，语录编号：#{quote_id}", stream_id)
            return False, "重复投稿", True

        await self.ctx.send.text(f"投稿成功！语录编号：#{quote_id}", stream_id)
        return True, "投稿成功", True

    async def _get_image_by_hash(self, image_hash: str) -> Optional[bytes]:
        """仅使用本群被回复消息里的图片哈希查询 MaiBot 图片库。"""
        try:
            result = await self.ctx.call_capability("image.get_by_hash", hash=image_hash, timeout_ms=8000)
        except Exception as exc:
            # Runner 的 RPC 异常类型不属于 SDK，取消任务仍由 asyncio 向上传递。
            self.ctx.logger.warning("投稿调用 image.get_by_hash 失败（%s）", type(exc).__name__)
            return None
        image = result.get("image") if isinstance(result, dict) and result.get("success") else None
        if not isinstance(image, dict) or image.get("hash") != image_hash:
            self.ctx.logger.warning("投稿时 MaiBot 图片库未返回匹配的图片")
            return None
        data = await asyncio.to_thread(_decode_quote_image, image.get("base64"), image_hash)
        if not data:
            self.ctx.logger.warning("投稿时 MaiBot 图片库返回的图片数据无效或与原图哈希不符")
        return data

    # ---- /群友语录 ----

    @Command(
        "random_quote",
        description="随机获取群友语录，或按编号查看",
        pattern=r"^/(?:群友语录|uu语录|群u语录)(?:[ \t]+(?P<quote_id>.*))?$",
    )
    async def handle_random_quote(
        self,
        stream_id: str = "",
        group_id: str = "",
        platform: str = "",
        matched_groups: Optional[Dict[str, Optional[str]]] = None,
        **kwargs: Any,
    ) -> Tuple[bool, str, bool]:
        """随机发送或按编号发送一条本群语录图片。"""
        del kwargs

        # 1. 仅支持群聊
        if platform != "qq" or not group_id:
            await self.ctx.send.text("群友语录仅支持 QQ 群聊使用", stream_id)
            return False, "非群聊消息", True

        # 2. 查询本群语录
        raw_id = matched_groups.get("quote_id") if matched_groups is not None else None
        quote_id = _parse_quote_id(raw_id)
        if raw_id is not None and quote_id is None:
            await self.ctx.send.text("用法：/群友语录 [编号]，例如 /群友语录 12", stream_id)
            return False, "无效的语录编号", True

        quote = await asyncio.to_thread(_read_quote, self._storage_dir, group_id, quote_id)
        if quote is None:
            reply = "本群还没有语录，快来 /投稿 吧！" if quote_id is None else f"本群没有语录 #{quote_id}。"
            await self.ctx.send.text(reply, stream_id)
            return False, "找不到语录", True

        selected_id, image_base64 = quote
        if image_base64 is None:
            await self.ctx.send.text(f"语录 #{selected_id} 缺少原图，编号仍保留。可补回文件或重新投稿同一张原图。", stream_id)
            return False, "文件丢失", True

        # 3. 将编号与图片作为同一条消息发送
        caption = f"语录 #{selected_id}"
        sent = await self.ctx.send.hybrid(
            [{"type": "text", "content": f"{caption}\n"}, {"type": "image", "content": image_base64}],
            stream_id,
            processed_plain_text=caption,
        )
        if not sent:
            await self.ctx.send.text(f"语录 #{selected_id} 发送失败。", stream_id)
            return False, "发送语录失败", True
        return True, "已发送语录", True

    @Command(
        "list_quotes",
        description="将本群语录导出为 ZIP 群文件",
        pattern=r"^/语录列表$",
    )
    async def handle_list_quotes(
        self,
        stream_id: str = "",
        group_id: str = "",
        platform: str = "",
        message: Optional[Dict[str, Any]] = None,
        **kwargs: Any,
    ) -> Tuple[bool, str, bool]:
        """从当前 QQ 群启动语录导出。"""
        del kwargs
        if platform != "qq" or not stream_id or not re.fullmatch(r"[1-9][0-9]{0,18}", group_id):
            reply = "语录列表仅支持在 QQ 群聊中导出。"
            await self.ctx.send.text(reply, stream_id)
            return False, reply, True

        message_info = message.get("message_info") if message is not None else None
        metadata = message_info.get("additional_config") if isinstance(message_info, dict) else None
        adapter_id = _quote_export_adapter(metadata)
        if adapter_id is None:
            reply = "当前 QQ 适配器不支持语录文件导出，请使用 NapCat 或 SnowLuma 适配器。"
            await self.ctx.send.text(reply, stream_id)
            return False, reply, True

        if self._export_task is not None and not self._export_task.done():
            reply = "已有语录导出正在进行，请稍后再试。"
            await self.ctx.send.text(reply, stream_id)
            return False, reply, True

        self._export_task = asyncio.create_task(
            self._send_quote_export(stream_id, group_id, adapter_id), name=f"quote-export:{group_id}"
        )
        self._export_task.add_done_callback(self._finish_quote_export)
        return True, "已开始导出语录", True

    def _finish_quote_export(self, task: asyncio.Task[None]) -> None:
        if self._export_task is task:
            self._export_task = None
        if not task.cancelled() and (error := task.exception()) is not None:
            self.ctx.logger.error("语录导出任务 %s 异常退出", task.get_name(), exc_info=error)

    async def _send_quote_export(self, stream_id: str, group_id: str, adapter_id: str) -> None:
        volumes_sent = 0
        volume_count = 0
        try:
            data_dir = self._storage_dir
            max_bytes = self.config.limits.export_zip_max_mib * MIB
            plan = await asyncio.to_thread(_plan_quote_export, data_dir, group_id, max_bytes)
            volume_count = len(plan.volumes)
            if not volume_count and not plan.missing_ids:
                await self.ctx.send.text("本群还没有语录，快来 /投稿 吧！", stream_id)
                return

            export_name = f"群友语录-{group_id}-{uuid4().hex[:8]}"
            for index, entries in enumerate(plan.volumes, start=1):
                suffix = f"-{index:03d}-of-{volume_count:03d}" if volume_count > 1 else ""
                filename = f"{export_name}{suffix}.zip"
                await self._upload_quote_volume(adapter_id, group_id, filename, entries, max_bytes)
                volumes_sent += 1
        except (OSError, RuntimeError, sqlite3.Error, ValueError) as error:
            self.ctx.logger.error(
                "群 %s 语录导出失败（已确认 %d/%d 卷）：%s", group_id, volumes_sent, volume_count, error
            )
            reply = "语录导出失败，请检查插件日志。"
            if volume_count:
                reply = f"语录导出未完成，已确认发送 {volumes_sent}/{volume_count} 个 ZIP，请检查插件日志。"
            await self.ctx.send.text(reply, stream_id)
            return

        notes: List[str] = []
        if plan.missing_ids:
            labels = "、".join(f"#{quote_id}" for quote_id in plan.missing_ids[:8])
            if len(plan.missing_ids) > 8:
                labels += " 等"
            notes.append(f"{len(plan.missing_ids)} 条语录的原图缺失或为空，未导出：{labels}。")
        if plan.split_images:
            notes.append(f"{plan.split_images} 张原图超过单卷上限；解压后按 .part 编号顺序合并可恢复原图。")
        if notes:
            await self.ctx.send.text("\n".join(notes), stream_id)

    async def _upload_quote_volume(
        self, adapter_id: str, group_id: str, filename: str, entries: List[_QuoteArchiveEntry], max_bytes: int
    ) -> None:
        api_prefix = f"{adapter_id}.adapter.napcat.file"
        with TemporaryFile(mode="w+b", dir=self.ctx.paths.runtime_dir) as archive_file:
            size = await _quote_file_io(
                _write_quote_volume, archive_file, self._storage_dir, group_id, entries, max_bytes
            )
            remote_path = await self._stage_quote_volume(f"{api_prefix}.upload_file_stream", archive_file, size)

        result = await self._call_quote_file_api(
            f"{api_prefix}.upload_group_file",
            {"group_id": group_id, "file": remote_path, "name": filename, "upload_file": True},
        )
        if not result.get("file_id"):
            raise RuntimeError("适配器未返回已发送的群文件 ID")

    async def _stage_quote_volume(self, api_name: str, archive_file: BinaryIO, size: int) -> str:
        upload_id = uuid4().hex
        total_chunks = (size + GROUP_EXPORT_CHUNK_BYTES - 1) // GROUP_EXPORT_CHUNK_BYTES
        metadata = {
            "stream_id": upload_id,
            "filename": f"quotes-{upload_id}.zip",
            "file_size": size,
            "total_chunks": total_chunks,
            "file_retention": GROUP_EXPORT_RETENTION_MS,
        }
        try:
            for index in range(total_chunks):
                chunk_size = min(GROUP_EXPORT_CHUNK_BYTES, size - index * GROUP_EXPORT_CHUNK_BYTES)
                chunk_data = await _quote_file_io(_read_quote_chunk, archive_file, chunk_size)
                result = await self._call_quote_file_api(
                    api_name, {**metadata, "chunk_index": index, "chunk_data": chunk_data}
                )
                if (
                    result.get("status") != "chunk_received"
                    or result.get("stream_id") != upload_id
                    or result.get("received_chunks") != index + 1
                    or result.get("total_chunks") != total_chunks
                ):
                    raise RuntimeError(f"适配器未确认 ZIP 分块 {index + 1}/{total_chunks}")

            result = await self._call_quote_file_api(api_name, {"stream_id": upload_id, "is_complete": True})
            remote_path = result.get("file_path")
            if (
                result.get("status") != "file_complete"
                or result.get("stream_id") != upload_id
                or result.get("file_size") != size
                or not isinstance(remote_path, str)
                or not remote_path.strip()
            ):
                raise RuntimeError("适配器未返回完整的 ZIP 文件")
            return remote_path
        except (OSError, RuntimeError, ValueError, asyncio.CancelledError):
            await self._reset_quote_upload(api_name, upload_id)
            raise

    async def _reset_quote_upload(self, api_name: str, upload_id: str) -> None:
        """取消本次未完成的流；OneBot 用错误帧确认重置。"""
        try:
            response = await asyncio.wait_for(
                self.ctx.api.call(api_name, version="1", params={"stream_id": upload_id, "reset": True}), timeout=5
            )
        except (OSError, RuntimeError, ValueError) as error:
            self.ctx.logger.warning("清理语录上传流 %s 失败：%s", upload_id, error)
            return
        if not isinstance(response, dict) or response.get("wording") != "Stream reset completed":
            self.ctx.logger.warning("清理语录上传流 %s 未收到重置确认", upload_id)

    async def _call_quote_file_api(self, api_name: str, params: Dict[str, Any]) -> Dict[str, Any]:
        response = await self.ctx.api.call(api_name, version="1", params=params)
        if not isinstance(response, dict):
            raise RuntimeError(f"{api_name} 未返回上传结果")
        if response.get("status") != "ok" or response.get("retcode") != 0:
            reason = response.get("error") or response.get("wording") or response.get("message")
            raise RuntimeError(f"{api_name} 上传失败：{str(reason)[:300]}" if reason else f"{api_name} 拒绝上传")
        result = response.get("data")
        if not isinstance(result, dict):
            raise RuntimeError(f"{api_name} 未确认上传结果")
        return result

    @Command(
        "delete_quote",
        description="按编号删除本群语录，MaiBot 管理员可在私聊删除任意群的语录",
        pattern=r"^/删除语录(?:[ \t]+(?P<quote_id>.*))?$",
    )
    async def handle_delete_quote(
        self,
        stream_id: str = "",
        group_id: str = "",
        platform: str = "",
        user_id: str = "",
        message: Optional[Dict[str, Any]] = None,
        matched_groups: Optional[Dict[str, Optional[str]]] = None,
        **kwargs: Any,
    ) -> Tuple[bool, str, bool]:
        """按编号删除语录及图片；仅管理员可在私聊操作任意群。"""
        if platform != "qq":
            await self.ctx.send.text("删除语录仅支持 QQ 群聊或私聊。", stream_id)
            return False, "不是 QQ 消息", True

        message_info = message.get("message_info") if message is not None else None
        if not user_id.strip() or not isinstance(message_info, dict):
            await self.ctx.send.text("无法核验发送者身份，请直接在 QQ 发送删除命令。", stream_id)
            return False, "无法核验发送者身份", True
        metadata = message_info.get("additional_config")
        if not isinstance(metadata, dict) or metadata.get("relayed_by_plugin"):
            await self.ctx.send.text("无法核验发送者身份，请直接在 QQ 发送删除命令。", stream_id)
            return False, "无法核验发送者身份", True

        if not group_id:
            if message_info.get("group_info") is not None or metadata.get("napcat_message_type") == "group":
                await self.ctx.send.text("无法核验当前群，未删除语录。", stream_id)
                return False, "无法核验当前群", True
            if not await self._is_maibot_admin(user_id):
                await self.ctx.send.text("只有 MaiBot 管理员可以在私聊删除群语录。", stream_id)
                return False, "没有私聊删除权限", True

        raw_id = matched_groups.get("quote_id") if matched_groups is not None else None
        quote_id = _parse_quote_id(raw_id)
        if quote_id is None:
            await self.ctx.send.text("用法：/删除语录 <编号>，例如 /删除语录 12", stream_id)
            return False, "无效的语录编号", True

        try:
            if not group_id:
                outcome, quote_group_id = await asyncio.to_thread(_delete_quote, self._storage_dir, quote_id)
            else:
                outcome, quote_group_id = await self._delete_in_group(quote_id, group_id, user_id, metadata)
        except (OSError, ValueError, sqlite3.Error) as exc:
            self.ctx.logger.error("删除语录 #%s 失败：%s", quote_id, exc)
            await self.ctx.send.text(f"删除语录 #{quote_id} 失败，请检查插件日志。", stream_id)
            return False, "删除语录失败", True
        if outcome == "deleted":
            reply = f"已删除语录 #{quote_id}。" if group_id else f"已删除群 {quote_group_id} 的语录 #{quote_id}。"
        elif outcome == "unverified":
            reply = "无法核验 QQ 群管理身份，这次没有删除语录。"
        elif outcome == "denied":
            reply = "只有这条语录的投稿人、群主、群管理员和 MaiBot 管理员可以删除。"
        else:
            reply = f"本群没有语录 #{quote_id}。" if group_id else f"未找到语录 #{quote_id}。"

        await self.ctx.send.text(reply, stream_id)
        return outcome == "deleted", reply, True

    async def _delete_in_group(
        self, quote_id: int, group_id: str, user_id: str, metadata: Dict[str, Any]
    ) -> Tuple[Literal["deleted", "not_submitter", "not_found", "unverified", "denied"], Optional[str]]:
        """检查当前群的投稿人和管理身份，再删除本群语录。"""
        outcome, stored_group_id = await asyncio.to_thread(
            _delete_quote, self._storage_dir, quote_id, group_id=group_id, submitter_id=user_id
        )
        if outcome != "not_submitter":
            return outcome, stored_group_id
        if not await self._is_maibot_admin(user_id):
            is_group_manager = await self._is_group_manager(group_id, user_id, metadata)
            if is_group_manager is None:
                return "unverified", None
            if not is_group_manager:
                return "denied", None
        return await asyncio.to_thread(_delete_quote, self._storage_dir, quote_id, group_id=group_id)

    async def _is_maibot_admin(self, user_id: str) -> bool:
        """读取 MaiBot 当前的全局插件管理权限。"""
        try:
            async with asyncio.timeout(GROUP_ROLE_TIMEOUT_SECONDS):
                permissions = await self.ctx.config.get("plugin.permission")
        except (OSError, RuntimeError) as exc:
            self.ctx.logger.warning("读取 MaiBot 管理员权限失败：%s", exc)
            return False

        if not isinstance(permissions, list):
            self.ctx.logger.warning("MaiBot 管理员权限不是列表")
            return False
        for permission in permissions:
            if not isinstance(permission, str):
                continue
            platform, _, account = permission.partition(":")
            if platform.strip().lower() == "qq" and account.strip() == user_id:
                return True
        return False

    async def _is_group_manager(self, group_id: str, user_id: str, metadata: Dict[str, Any]) -> Optional[bool]:
        """核验当前群成员角色；无法确认角色时返回 None。"""
        if metadata.get("napcat_message_type") != "group":
            return None
        if not all(re.fullmatch(r"[1-9][0-9]{0,18}", identifier) for identifier in (group_id, user_id)):
            return None

        client_type = metadata.get("client_type")
        if client_type is None:
            adapter_id = "maibot-team.napcat-adapter"
        elif client_type in ("napcat", "snowluma", "onebot_v11"):
            adapter_id = "maibot-team.snowluma-adapter"
        else:
            return None

        try:
            async with asyncio.timeout(GROUP_ROLE_TIMEOUT_SECONDS):
                member = await self.ctx.api.call(
                    f"{adapter_id}.adapter.napcat.group.get_group_member_info",
                    version="1",
                    group_id=group_id,
                    user_id=user_id,
                    no_cache=True,
                )
        except (OSError, RuntimeError) as exc:
            self.ctx.logger.warning("查询 QQ 群成员身份失败（%s）：%s", adapter_id, exc)
            return None

        if isinstance(member, dict) and member.get("success") is not False:
            if str(member.get("group_id")) == group_id and str(member.get("user_id")) == user_id:
                role = member.get("role")
                if role in ("owner", "admin", "member"):
                    return role != "member"
        self.ctx.logger.warning("%s 未返回与当前群和发送者一致的 QQ 群成员身份", adapter_id)
        return None


# ---------------------------------------------------------------------------
# 辅助函数
# ---------------------------------------------------------------------------


def _check_storage_path(path: Path) -> None:
    if path.is_symlink() or path.is_junction() or path.resolve() != path:
        raise ValueError(f"语录数据路径不能使用链接：{path}")


def _find_legacy_storage(legacy_dir: Path, plugin_id: str) -> Optional[Path]:
    """优先使用原目录，否则使用 WebUI 非 Git 分支更新留下的最新同插件备份。"""
    legacy_dir = legacy_dir.absolute()
    legacy_db = legacy_dir / QUOTE_DB_NAME
    _check_storage_path(legacy_dir)
    _check_storage_path(legacy_db)
    if legacy_db.exists():
        return legacy_dir

    backup_root = legacy_dir.parents[1] / ".update_backups"
    _check_storage_path(backup_root)
    if not backup_root.exists():
        return None

    candidates = sorted(backup_root.iterdir(), key=lambda path: path.name, reverse=True)
    pattern = re.compile(rf"{re.escape(plugin_id)}\.[0-9]{{20}}", re.IGNORECASE)
    for backup in candidates:
        if not pattern.fullmatch(backup.name):
            continue
        _check_storage_path(backup)
        source = backup / "data"
        source_db = source / QUOTE_DB_NAME
        _check_storage_path(source)
        _check_storage_path(source_db)
        if not source_db.exists():
            continue
        manifest_path = backup / "_manifest.json"
        _check_storage_path(manifest_path)
        manifest = json.loads(manifest_path.read_text(encoding="utf-8-sig"))
        if (
            not isinstance(manifest, dict)
            or not isinstance(manifest.get("id"), str)
            or manifest["id"].casefold() != plugin_id.casefold()
        ):
            raise ValueError(f"语录更新备份的插件 ID 不匹配：{backup.name}")
        return source
    return None


def _quote_db_can_receive_migration(db_path: Path) -> bool:
    """只允许替换从未收录语录且未经迁移的数据库。"""
    if not db_path.exists():
        return True
    if not db_path.is_file():
        raise ValueError(f"语录数据库不是普通文件：{db_path}")
    with closing(sqlite3.connect(f"{db_path.as_uri()}?mode=ro", uri=True)) as db:
        if db.execute("PRAGMA user_version").fetchone()[0]:
            return False
        tables = {name for (name,) in db.execute("SELECT name FROM sqlite_master WHERE type = 'table'")}
        if tables - {"group_quotes", "sqlite_sequence", "sqlite_stat1", "sqlite_stat4"}:
            return False
        if "group_quotes" in tables and db.execute("SELECT 1 FROM group_quotes LIMIT 1").fetchone() is not None:
            return False
        return "sqlite_sequence" not in tables or db.execute(
            "SELECT 1 FROM sqlite_sequence WHERE name = 'group_quotes' AND seq > 0"
        ).fetchone() is None


def _check_empty_migration_target(data_dir: Path) -> None:
    """只接受空目录或本插件尚未使用的库及其 SQLite 附属文件。"""
    _check_storage_path(data_dir)
    if not data_dir.exists():
        return
    for entry in data_dir.iterdir():
        _check_storage_path(entry)
        if entry.name in QUOTE_DB_FILES and entry.is_file():
            continue
        if entry.name == "images" and entry.is_dir() and not any(entry.iterdir()):
            continue
        raise FileExistsError(f"语录迁移目标含有需保留的文件，请先检查：{entry}")
    if not _quote_db_can_receive_migration(data_dir / QUOTE_DB_NAME):
        raise FileExistsError("持久语录库已有投稿或迁移历史，不会覆盖")


def _initialize_storage(data_dir: Path, legacy_dir: Path, *, plugin_id: str) -> Optional[Path]:
    """打开持久语录库，必要时迁移同插件的旧数据。"""
    data_dir = data_dir.parent.resolve() / data_dir.name
    db_path = data_dir / QUOTE_DB_NAME
    images_dir = data_dir / "images"
    for path in (data_dir, images_dir, *(data_dir / name for name in QUOTE_DB_FILES)):
        _check_storage_path(path)

    if _quote_db_can_receive_migration(db_path):
        source = _find_legacy_storage(legacy_dir, plugin_id)
        if source is not None:
            _migrate_legacy_storage(source, data_dir)
            return source

    images_dir.mkdir(parents=True, exist_ok=True)
    _prepare_quote_db(db_path)
    return None


def _prepare_quote_db(db_path: Path) -> None:
    with closing(sqlite3.connect(db_path)) as db, db:
        db.execute("PRAGMA journal_mode=WAL")
        db.execute(
            """
            CREATE TABLE IF NOT EXISTS group_quotes (
                id INTEGER PRIMARY KEY AUTOINCREMENT,
                group_id TEXT NOT NULL,
                user_id TEXT NOT NULL,
                user_nickname TEXT NOT NULL DEFAULT '',
                image_hash TEXT NOT NULL,
                image_path TEXT NOT NULL,
                message_id TEXT NOT NULL DEFAULT '',
                created_at REAL NOT NULL
            )
            """
        )
        db.execute("CREATE INDEX IF NOT EXISTS idx_group_quotes_group_id ON group_quotes(group_id)")
        db.execute("CREATE UNIQUE INDEX IF NOT EXISTS idx_group_quotes_dedup ON group_quotes(group_id, image_hash)")


def _migrate_legacy_storage(legacy_dir: Path, data_dir: Path) -> None:
    """复制旧 data 目录，仅在副本上校验数据库并更新图片路径。"""
    if data_dir.is_relative_to(legacy_dir) or legacy_dir.is_relative_to(data_dir):
        raise ValueError("新旧语录数据目录不能重叠")
    legacy_db = legacy_dir / QUOTE_DB_NAME
    for path in (legacy_dir, legacy_dir / "images", *(legacy_dir / name for name in QUOTE_DB_FILES)):
        _check_storage_path(path)
    if not legacy_db.is_file():
        raise ValueError("旧语录数据库不是旧数据目录内的普通文件")
    _check_empty_migration_target(data_dir)

    data_dir.parent.mkdir(parents=True, exist_ok=True)
    with (
        TemporaryDirectory(prefix=".quotes-migrate-", dir=data_dir.parent) as temporary,
        closing(sqlite3.connect(f"{legacy_db.as_uri()}?mode=ro", uri=True)) as source,
    ):
        source_version = source.execute("PRAGMA data_version").fetchone()[0]
        source_snapshot = _snapshot_migration_tree(legacy_dir)
        staged = Path(temporary) / data_dir.name
        wal_index = f"{QUOTE_DB_NAME}-shm"
        copytree(
            legacy_dir,
            staged,
            symlinks=True,
            ignore=lambda directory, names: [wal_index] if Path(directory) == legacy_dir and wal_index in names else [],
        )
        staged_snapshot = _snapshot_migration_tree(staged)
        if staged_snapshot.keys() != source_snapshot.keys() - {Path(wal_index)}:
            raise OSError("旧语录数据目录副本不完整")

        staged_db = staged / QUOTE_DB_NAME
        with closing(sqlite3.connect(f"{staged_db.as_uri()}?mode=rw", uri=True)) as target, target:
            integrity = target.execute("PRAGMA quick_check").fetchone()
            if integrity != ("ok",):
                raise ValueError(f"旧语录数据库副本未通过完整性检查：{integrity}")
            rows = target.execute("SELECT id, group_id, image_hash FROM group_quotes").fetchall()
            if rows and not (staged / "images").is_dir():
                raise FileNotFoundError("旧语录库缺少 images 目录，请恢复完整备份后再迁移")
            for quote_id, group_id, image_hash in rows:
                image_path = _relative_image_path(group_id, image_hash)
                old_image = _validate_image_path(legacy_dir, group_id, image_path)
                new_image = _validate_image_path(staged, group_id, image_path)
                _verify_migration_image(old_image, new_image, quote_id)
                target.execute("UPDATE group_quotes SET image_path = ? WHERE id = ?", (image_path, quote_id))
            target.execute(f"PRAGMA user_version = {QUOTE_MIGRATION_VERSION}")
        (staged / "images").mkdir(exist_ok=True)
        _prepare_quote_db(staged_db)
        if (
            source.execute("PRAGMA data_version").fetchone()[0] != source_version
            or _snapshot_migration_tree(legacy_dir) != source_snapshot
        ):
            raise RuntimeError("迁移期间检测到旧语录数据有变化，请停止所有写入旧目录的实例后重试")
        _publish_migrated_storage(staged, data_dir)


def _snapshot_migration_tree(root: Path) -> Dict[Path, Tuple[int, int, int, int, int, int]]:
    """记录普通目录和文件的状态，拒绝复制链接或特殊文件。"""
    snapshot = {}
    pending = [root]
    while pending:
        path = pending.pop()
        _check_storage_path(path)
        info = path.stat()
        if S_ISDIR(info.st_mode):
            pending.extend(path.iterdir())
        elif not S_ISREG(info.st_mode):
            raise ValueError(f"旧语录数据目录含有特殊文件：{path}")
        snapshot[path.relative_to(root)] = (
            info.st_mode, info.st_dev, info.st_ino, info.st_size, info.st_mtime_ns, info.st_ctime_ns
        )
    return snapshot


def _verify_migration_image(source: Path, target: Path, quote_id: int) -> None:
    """确认被数据库引用的非空原图与整目录副本一致。"""
    try:
        source_stat = source.stat()
        if not S_ISREG(source_stat.st_mode) or not source_stat.st_size:
            raise ValueError(f"旧语录 #{quote_id} 的原图不是非空普通文件：{source}")
        with source.open("rb") as old_image, target.open("rb") as new_image:
            if hashlib.file_digest(old_image, "sha256").digest() != hashlib.file_digest(new_image, "sha256").digest():
                raise ValueError(f"旧语录 #{quote_id} 的原图副本与旧文件不一致：{source}")
    except FileNotFoundError as error:
        raise FileNotFoundError(f"旧语录 #{quote_id} 的原图文件缺失，无法迁移：{error.filename}") from error


def _publish_migrated_storage(staged: Path, data_dir: Path) -> None:
    _check_empty_migration_target(data_dir)
    _check_storage_path(staged)
    unused_dir = staged.parent / "unused-target"
    _check_storage_path(unused_dir)
    if not all(path.is_relative_to(data_dir.parent) for path in (staged, unused_dir)):
        raise ValueError("语录迁移路径超出插件持久化目录")

    had_target = data_dir.exists()
    if had_target:
        data_dir.rename(unused_dir)
    try:
        staged.rename(data_dir)
    except OSError:
        if had_target:
            unused_dir.rename(data_dir)
        raise


def _relative_image_path(group_id: str, image_hash: str) -> str:
    return f"images/{group_id}/{image_hash}.png"


def _validate_image_path(data_dir: Path, group_id: str, image_path: str) -> Path:
    data_dir = data_dir.resolve()
    root = data_dir / "images"
    group_dir = root / group_id
    relative = Path(image_path)
    path = data_dir / relative
    if (
        relative.anchor
        or group_dir.parent != root
        or path.parent != group_dir
        or path.resolve() != path
        or path.is_symlink()
    ):
        raise ValueError("语录图片路径不属于当前群")
    return path


def _list_quote_group_ids(data_dir: Path) -> List[str]:
    with closing(sqlite3.connect(data_dir / QUOTE_DB_NAME)) as db:
        return [row[0] for row in db.execute("SELECT DISTINCT group_id FROM group_quotes ORDER BY group_id")]


def _list_quotes(
    data_dir: Path, group_id: str, quote_id: Optional[int], page: int, descending: bool, submitter: str
) -> Dict[str, Any]:
    """在同一读取事务中取得计数和当前页，不加载图片文件。"""
    conditions: List[str] = []
    params: List[Union[int, str]] = []
    if group_id:
        conditions.append("group_id = ?")
        params.append(group_id)
    if quote_id is not None:
        conditions.append("id = ?")
        params.append(quote_id)
    if submitter:
        if re.fullmatch(r"[0-9]+", submitter):
            conditions.append("user_id = ?")
        else:
            conditions.append("instr(lower(user_nickname), lower(?)) > 0")
        params.append(submitter)
    where = " WHERE " + " AND ".join(conditions) if conditions else ""
    with closing(sqlite3.connect(data_dir / QUOTE_DB_NAME)) as db, db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")
        total = db.execute(f"SELECT COUNT(*) FROM group_quotes{where}", params).fetchone()[0]
        pages = max(1, (total + WEBUI_PAGE_SIZE - 1) // WEBUI_PAGE_SIZE)
        page = min(max(1, page), pages)
        # 返回字符串以保留大编号的精度，排序使用表中的整数主键。
        direction = "DESC" if descending else "ASC"
        rows = db.execute(
            "SELECT CAST(id AS TEXT) AS id, group_id, user_id, substr(user_nickname, 1, 100) AS user_nickname, "
            "created_at "
            f"FROM group_quotes{where} ORDER BY group_quotes.id {direction} LIMIT ? OFFSET ?",
            (*params, WEBUI_PAGE_SIZE, (page - 1) * WEBUI_PAGE_SIZE),
        ).fetchall()
    return {"rows": [dict(row) for row in rows], "total": total, "page": page, "pages": pages}


class _PreviewImageTooLarge(ValueError):
    pass


def _load_preview_image(path: Path, edge: int) -> Image.Image:
    with Image.open(path, formats=("JPEG", "PNG", "WEBP", "GIF", "BMP")) as original:
        if original.width * original.height > QUOTE_PREVIEW_MAX_PIXELS:
            raise _PreviewImageTooLarge("图片尺寸过大，无法预览。")
        original.thumbnail((edge, edge), Image.Resampling.LANCZOS)
        if "A" not in original.getbands() and "transparency" not in original.info:
            return original.convert("RGB")
        with original.convert("RGBA") as transparent:
            image = Image.new("RGB", transparent.size, "white")
            image.paste(transparent, mask=transparent.getchannel("A"))
        return image


def _quote_export_adapter(metadata: Any) -> Optional[str]:
    if not isinstance(metadata, dict) or metadata.get("relayed_by_plugin"):
        return None
    if metadata.get("napcat_message_type") != "group":
        return None
    client_type = metadata.get("client_type")
    if client_type is None:
        return "maibot-team.napcat-adapter"
    if client_type in ("napcat", "snowluma"):
        return "maibot-team.snowluma-adapter"
    return None


class _QuoteArchiveEntry(NamedTuple):
    image_path: str
    name: str
    offset: int
    size: int


class _QuoteExportPlan(NamedTuple):
    volumes: List[List[_QuoteArchiveEntry]]
    missing_ids: List[int]
    split_images: int


def _export_image_extension(header: bytes) -> str:
    for magic, extension in (
        (b"\x89PNG\r\n\x1a\n", ".png"),
        (b"\xff\xd8\xff", ".jpg"),
        (b"GIF87a", ".gif"),
        (b"GIF89a", ".gif"),
        (b"BM", ".bmp"),
        (b"II*\x00", ".tiff"),
        (b"MM\x00*", ".tiff"),
    ):
        if header.startswith(magic):
            return extension
    if header.startswith(b"RIFF") and header[8:12] == b"WEBP":
        return ".webp"
    if header[4:8] == b"ftyp" and header[8:12] in (b"avif", b"avis"):
        return ".avif"
    return ".bin"


def _zip_entry_overhead(name: str) -> int:
    """ZIP_STORED 条目的本地头和中央目录条目均包含一次文件名。"""
    return ZIP_ENTRY_HEADER_BYTES + 2 * len(name.encode("ascii"))


def _plan_quote_export(data_dir: Path, group_id: str, max_bytes: int) -> _QuoteExportPlan:
    """按 ZIP 实际字节开销分卷，单张超限图片按原字节切片。"""
    if not group_id:
        raise ValueError("语录导出必须指定群号")
    with closing(sqlite3.connect(data_dir / QUOTE_DB_NAME)) as db:
        rows = db.execute(
            "SELECT id, image_path FROM group_quotes WHERE group_id = ? ORDER BY id DESC", (group_id,)
        ).fetchall()

    volumes: List[List[_QuoteArchiveEntry]] = []
    current: List[_QuoteArchiveEntry] = []
    missing_ids: List[int] = []
    split_images = 0
    used = ZIP_DIRECTORY_END_BYTES

    def add_entry(entry: _QuoteArchiveEntry) -> None:
        nonlocal current, used
        entry_bytes = _zip_entry_overhead(entry.name) + entry.size
        if used + entry_bytes > max_bytes or len(current) == ZIP_FILECOUNT_LIMIT:
            if current:
                volumes.append(current)
            current = []
            used = ZIP_DIRECTORY_END_BYTES
        current.append(entry)
        used += entry_bytes

    for quote_id, image_path in rows:
        path = _validate_image_path(data_dir, group_id, image_path)
        try:
            file_stat = path.stat()
            if not S_ISREG(file_stat.st_mode):
                raise ValueError(f"语录 #{quote_id} 的图片不是普通文件")
            with path.open("rb") as image:
                header = image.read(12)
        except FileNotFoundError:
            missing_ids.append(quote_id)
            continue
        if not header:
            missing_ids.append(quote_id)
            continue

        filename = f"#{quote_id}{_export_image_extension(header)}"
        if ZIP_DIRECTORY_END_BYTES + _zip_entry_overhead(filename) + file_stat.st_size <= max_bytes:
            add_entry(_QuoteArchiveEntry(image_path, filename, 0, file_stat.st_size))
            continue

        split_images += 1
        offset = 0
        part_number = 1
        while offset < file_stat.st_size:
            part_name = f"{filename}.part{part_number:04d}"
            capacity = max_bytes - ZIP_DIRECTORY_END_BYTES - _zip_entry_overhead(part_name)
            if capacity <= 0:
                raise ValueError("ZIP 大小上限不足以写入文件头")
            size = min(file_stat.st_size - offset, capacity)
            add_entry(_QuoteArchiveEntry(image_path, part_name, offset, size))
            offset += size
            part_number += 1

    if current:
        volumes.append(current)
    return _QuoteExportPlan(volumes, missing_ids, split_images)


def _write_quote_volume(
    output: BinaryIO, data_dir: Path, group_id: str, entries: List[_QuoteArchiveEntry], max_bytes: int
) -> int:
    """生成单卷，核对最终大小并将文件指针移回开头。"""
    with ZipFile(output, mode="w", compression=ZIP_STORED, allowZip64=False) as archive:
        for entry in entries:
            path = _validate_image_path(data_dir, group_id, entry.image_path)
            with path.open("rb") as image:
                image.seek(entry.offset)
                with archive.open(entry.name, mode="w") as member:
                    remaining = entry.size
                    while remaining:
                        chunk = image.read(min(remaining, 256 * 1024))
                        if not chunk:
                            raise OSError(f"打包时 {entry.name} 的原图大小已变化")
                        member.write(chunk)
                        remaining -= len(chunk)
    size = output.tell()
    if size > max_bytes:
        raise ValueError("ZIP 实际大小超过配置的单卷上限")
    output.seek(0)
    return size


def _read_quote_chunk(archive_file: BinaryIO, size: int) -> str:
    chunk = archive_file.read(size)
    if len(chunk) != size:
        raise OSError("临时 ZIP 读取不完整")
    return base64.b64encode(chunk).decode("ascii")


async def _quote_file_io(operation: Callable[..., _QuoteIOResult], *args: Any) -> _QuoteIOResult:
    """取消时等线程结束读写，再让调用方关闭临时文件。"""
    worker = asyncio.create_task(asyncio.to_thread(operation, *args))
    try:
        return await asyncio.shield(worker)
    except asyncio.CancelledError:
        await asyncio.gather(worker, return_exceptions=True)
        raise


def _preview_quote(data_dir: Path, quote_id: int, group_id: str) -> Dict[str, str]:
    """读取指定群的预览；原图缺失或不可解码时不改动语录记录。"""
    with closing(sqlite3.connect(data_dir / QUOTE_DB_NAME)) as db:
        row = db.execute(
            "SELECT image_path FROM group_quotes WHERE group_id = ? AND id = ?", (group_id, quote_id)
        ).fetchone()
    if row is None:
        return {"error": "这条语录已不存在，请刷新列表。"}

    path = _validate_image_path(data_dir, group_id, row[0])
    try:
        with _load_preview_image(path, 1600) as image:
            for edge, quality in ((1600, 85), (1200, 78), (800, 70)):
                image.thumbnail((edge, edge), Image.Resampling.LANCZOS)
                with BytesIO() as output:
                    image.save(output, format="JPEG", quality=quality)
                    if output.tell() <= WEBUI_PREVIEW_MAX_BYTES:
                        encoded = base64.b64encode(output.getbuffer()).decode("ascii")
                        return {"src": f"data:image/jpeg;base64,{encoded}"}
    except _PreviewImageTooLarge as error:
        return {"error": str(error)}
    except FileNotFoundError:
        return {"error": "语录图片文件已丢失。"}
    except PermissionError:
        raise
    except OSError as error:
        if error.errno is not None:
            raise
        return {"error": "语录图片无效或不可读取。"}
    except (ValueError, SyntaxError, Image.DecompressionBombError):
        return {"error": "语录图片无效或不可读取。"}
    return {"error": "图片超过 WebUI 预览大小限制。"}


def _decode_quote_image(encoded: Any, image_hash: str) -> Optional[bytes]:
    """拒绝无效的 Base64 和内容与消息中 SHA-256 不符的图片。"""
    if not isinstance(encoded, str):
        return None
    try:
        data = base64.b64decode(encoded.strip(), validate=True)
    except ValueError:
        return None
    if not data or hashlib.sha256(data).hexdigest() != image_hash:
        return None
    return data


def _save_quote(
    data_dir: Path,
    *,
    group_id: str,
    user_id: str,
    user_nickname: str,
    message_id: str,
    image_hash: str,
    image_bytes: bytes,
    max_quotes: int,
) -> Tuple[int, bool]:
    image_path = _relative_image_path(group_id, image_hash)

    with closing(sqlite3.connect(data_dir / QUOTE_DB_NAME)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        path = _validate_image_path(data_dir, group_id, image_path)
        # 保存图片文件
        path.parent.mkdir(parents=True, exist_ok=True)
        if not path.exists():
            path.write_bytes(image_bytes)

        existing = db.execute(
            "SELECT id FROM group_quotes WHERE group_id = ? AND image_hash = ?", (group_id, image_hash)
        ).fetchone()
        if existing is not None:
            return existing[0], False

        # 插入数据库
        cursor = db.execute(
            """
            INSERT INTO group_quotes (group_id, user_id, user_nickname, image_hash, image_path, message_id, created_at)
            VALUES (?, ?, ?, ?, ?, ?, ?)
            """,
            (group_id, user_id, user_nickname, image_hash, image_path, message_id, time.time()),
        )
        quote_id = cursor.lastrowid
        assert quote_id is not None

        # 超出上限时清理最旧记录（同时删除图片文件）
        count = db.execute("SELECT COUNT(*) FROM group_quotes WHERE group_id = ?", (group_id,)).fetchone()[0]
        if count > max_quotes:
            stale_rows = db.execute(
                """
                DELETE FROM group_quotes WHERE id IN (
                    SELECT id FROM group_quotes WHERE group_id = ? ORDER BY created_at, id LIMIT ?
                ) RETURNING image_path
                """,
                (group_id, count - max_quotes),
            )
            for (stale_path,) in stale_rows:
                _validate_image_path(data_dir, group_id, stale_path).unlink(missing_ok=True)

    return quote_id, True


def _read_quote(data_dir: Path, group_id: str, quote_id: Optional[int]) -> Optional[Tuple[int, Optional[str]]]:
    with closing(sqlite3.connect(data_dir / QUOTE_DB_NAME)) as db:
        if quote_id is None:
            query = "SELECT id, image_path FROM group_quotes WHERE group_id = ? ORDER BY RANDOM() LIMIT 1"
            params = (group_id,)
        else:
            query = "SELECT id, image_path FROM group_quotes WHERE group_id = ? AND id = ?"
            params = (group_id, quote_id)
        row = db.execute(query, params).fetchone()
    if row is None:
        return None

    selected_id, image_path = row
    path = _validate_image_path(data_dir, group_id, image_path)
    try:
        image_bytes = path.read_bytes()
    except FileNotFoundError:
        return selected_id, None
    return selected_id, base64.b64encode(image_bytes).decode("ascii")


def _delete_quote(
    data_dir: Path, quote_id: int, *, group_id: Optional[str] = None, submitter_id: Optional[str] = None
) -> Tuple[Literal["deleted", "not_submitter", "not_found"], Optional[str]]:
    with closing(sqlite3.connect(data_dir / QUOTE_DB_NAME)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        row = db.execute("SELECT group_id, user_id, image_path FROM group_quotes WHERE id = ?", (quote_id,)).fetchone()
        if row is None:
            return "not_found", None
        stored_group_id, stored_submitter_id, image_path = row
        if group_id is not None and stored_group_id != group_id:
            return "not_found", None
        if submitter_id is not None and stored_submitter_id != submitter_id:
            return "not_submitter", None
        db.execute("DELETE FROM group_quotes WHERE id = ? AND group_id = ?", (quote_id, stored_group_id))
        _validate_image_path(data_dir, stored_group_id, image_path).unlink(missing_ok=True)
    return "deleted", stored_group_id


def _parse_quote_id(raw_id: Optional[str]) -> Optional[int]:
    if raw_id is None:
        return None
    number = raw_id.strip().removeprefix("#")
    if not re.fullmatch(r"[0-9]{1,19}", number):
        return None
    quote_id = int(number)
    return quote_id if 0 < quote_id <= MAX_QUOTE_ID else None


def _find_component(raw_message: List[Any], comp_type: str) -> Optional[Dict[str, Any]]:
    """在 raw_message 列表中查找指定类型的组件。"""
    for comp in raw_message:
        if isinstance(comp, dict) and comp.get("type") == comp_type:
            return comp
    return None


def _extract_user_nickname(message: Dict[str, Any]) -> str:
    """从消息字典中提取发送者昵称。"""
    message_info = message.get("message_info", {})
    if isinstance(message_info, dict):
        user_info = message_info.get("user_info", {})
        if isinstance(user_info, dict):
            return str(user_info.get("user_nickname", ""))
    return ""


# ---------------------------------------------------------------------------
# 工厂函数
# ---------------------------------------------------------------------------


def create_plugin() -> GroupQuotesPlugin:
    """创建群友语录插件实例。"""
    return GroupQuotesPlugin()
