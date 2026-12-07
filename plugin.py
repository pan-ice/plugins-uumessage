"""群友语录 — 群聊图片投稿与随机语录插件"""

from __future__ import annotations

from contextlib import closing
from io import BytesIO
from pathlib import Path
from typing import Any, Dict, List, Literal, Optional, Tuple, Union

import asyncio
import base64
import hashlib
import re
import sqlite3
import time

from maibot_sdk import API, Command, Field, MaiBotPlugin, PluginConfigBase
from PIL import Image


# ---------------------------------------------------------------------------
# 路径常量
# ---------------------------------------------------------------------------

PLUGIN_DIR = Path(__file__).resolve().parent
DATA_DIR = PLUGIN_DIR / "data"
DB_PATH = DATA_DIR / "quotes.db"
IMAGES_DIR = DATA_DIR / "images"
MAX_QUOTE_ID = 2**63 - 1
GROUP_ROLE_TIMEOUT_SECONDS = 8
WEBUI_PAGE_SIZE = 20
WEBUI_PREVIEW_MAX_BYTES = 360 * 1024
WEBUI_PREVIEW_MAX_PIXELS = 32_000_000


# ---------------------------------------------------------------------------
# 配置模型
# ---------------------------------------------------------------------------


class PluginSectionConfig(PluginConfigBase):
    """插件基础配置。"""

    __ui_label__ = "插件"
    __ui_icon__ = "package"
    __ui_order__ = 0

    enabled: bool = Field(default=True, description="是否启用群友语录插件")
    config_version: str = Field(default="1.0.0", description="配置版本")


class LimitsConfig(PluginConfigBase):
    """限制配置。"""

    __ui_label__ = "限制"
    __ui_icon__ = "shield"
    __ui_order__ = 1

    max_quotes_per_group: int = Field(default=500, description="每个群最大语录数量，超出后自动清理最旧记录")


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

    # ---- 生命周期 ----

    async def on_load(self) -> None:
        """插件加载时初始化数据目录和数据库。"""
        await asyncio.to_thread(_initialize_storage)
        self.ctx.logger.info("群友语录插件已加载")

    async def on_unload(self) -> None:
        """记录插件卸载。"""
        self.ctx.logger.info("群友语录插件已卸载")

    async def on_config_update(self, scope: str, config_data: Dict[str, Any], version: str) -> None:
        """配置热重载时执行。"""

    @API("quotes_webui_groups", public=False)
    async def webui_groups(self) -> Dict[str, Any]:
        group_ids = await asyncio.to_thread(_list_quote_group_ids)
        if not group_ids:
            return {"groups": []}
        streams = await self.ctx.chat.get_group_streams(platform="qq")
        if not isinstance(streams, list):
            raise RuntimeError("未能从 MaiBot 读取群聊列表")
        names = {str(stream["group_id"]): stream["group_name"] for stream in streams if stream["group_name"]}
        return {"groups": [{"id": group_id, "name": names.get(group_id, "")} for group_id in group_ids]}

    @API("quotes_webui_list", public=False)
    async def webui_list(self, group_id: str = "", quote_id: str = "", page: int = 1) -> Dict[str, Any]:
        number = _parse_quote_id(quote_id)
        if quote_id.strip() and number is None:
            return {"error": "请输入有效的语录编号，例如 #12。"}
        return await asyncio.to_thread(_list_quotes, group_id, number, page)

    @API("quotes_webui_preview", public=False)
    async def webui_preview(self, quote_id: str, group_id: str) -> Dict[str, str]:
        number = _parse_quote_id(quote_id)
        if number is None or not group_id:
            return {"error": "缺少有效的语录编号或群号。"}
        return await asyncio.to_thread(_preview_quote, number, group_id)

    @API("quotes_webui_delete", public=False)
    async def webui_delete(self, quote_id: str, group_id: str) -> Dict[str, str]:
        number = _parse_quote_id(quote_id)
        if number is None or not group_id:
            return {"error": "缺少有效的语录编号或群号。"}
        try:
            outcome, _ = await asyncio.to_thread(_delete_quote, number, group_id=group_id)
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

        # 4. 通过 SDK 获取被回复的消息（含图片二进制）
        # ctx.message.get_by_id 成功时直接返回消息字典（SDK 已解包 success/message），
        # 失败时返回 None 或包含 error 的字典。
        result = await self.ctx.message.get_by_id(target_message_id, stream_id=stream_id, include_binary_data=True)
        if not result or not isinstance(result, dict) or "error" in result:
            error_msg = result.get("error", "未知错误") if isinstance(result, dict) else "返回为空"
            self.ctx.logger.warning(f"获取被回复消息失败: {error_msg}")
            await self.ctx.send.text("被回复的消息不存在或已过期", stream_id)
            return False, "获取消息失败", True

        # result 本身就是消息字典，无需再取 .message
        replied_message = result

        # 5. 从被回复消息中找图片组件
        replied_raw = replied_message.get("raw_message", [])
        image_component = _find_component(replied_raw, "image")

        if not image_component:
            await self.ctx.send.text("被回复的消息中没有图片", stream_id)
            return False, "无图片", True

        # 6. 提取图片数据
        image_hash = str(image_component.get("hash", "")).strip()
        image_base64 = str(image_component.get("binary_data_base64", "")).strip()

        if not image_base64:
            await self.ctx.send.text("无法获取图片数据（消息可能已过期）", stream_id)
            return False, "无图片数据", True

        # 7. 获取投稿者昵称
        user_nickname = _extract_user_nickname(message)

        quote_id, created = await asyncio.to_thread(
            _save_quote,
            group_id=group_id,
            user_id=user_id,
            user_nickname=user_nickname,
            message_id=target_message_id,
            image_hash=image_hash,
            image_base64=image_base64,
            max_quotes=self.config.limits.max_quotes_per_group,
        )
        if not created:
            await self.ctx.send.text(f"这张图片已经投稿过了，语录编号：#{quote_id}", stream_id)
            return False, "重复投稿", True

        await self.ctx.send.text(f"投稿成功！语录编号：#{quote_id}", stream_id)
        return True, "投稿成功", True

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

        quote = await asyncio.to_thread(_read_quote, group_id, quote_id)
        if quote is None:
            reply = "本群还没有语录，快来 /投稿 吧！" if quote_id is None else f"本群没有语录 #{quote_id}。"
            await self.ctx.send.text(reply, stream_id)
            return False, "找不到语录", True

        selected_id, image_base64 = quote
        if image_base64 is None:
            await self.ctx.send.text(f"语录 #{selected_id} 的图片文件丢失，请重新投稿。", stream_id)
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
                outcome, quote_group_id = await asyncio.to_thread(_delete_quote, quote_id)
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
            _delete_quote, quote_id, group_id=group_id, submitter_id=user_id
        )
        if outcome != "not_submitter":
            return outcome, stored_group_id
        if not await self._is_maibot_admin(user_id):
            is_group_manager = await self._is_group_manager(group_id, user_id, metadata)
            if is_group_manager is None:
                return "unverified", None
            if not is_group_manager:
                return "denied", None
        return await asyncio.to_thread(_delete_quote, quote_id, group_id=group_id)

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


def _initialize_storage() -> None:
    IMAGES_DIR.mkdir(parents=True, exist_ok=True)
    with closing(sqlite3.connect(DB_PATH)) as db, db:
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


def _validate_image_path(group_id: str, image_path: Path) -> Path:
    root = IMAGES_DIR.resolve()
    group_dir = root / group_id
    if group_dir.parent != root or image_path.parent.resolve() != group_dir or image_path.is_symlink():
        raise ValueError("语录图片路径不属于当前群")
    return image_path


def _list_quote_group_ids() -> List[str]:
    with closing(sqlite3.connect(DB_PATH)) as db:
        return [row[0] for row in db.execute("SELECT DISTINCT group_id FROM group_quotes ORDER BY group_id")]


def _list_quotes(group_id: str, quote_id: Optional[int], page: int) -> Dict[str, Any]:
    """在同一读取事务中取得计数和当前页，不加载图片文件。"""
    conditions: List[str] = []
    params: List[Union[int, str]] = []
    if group_id:
        conditions.append("group_id = ?")
        params.append(group_id)
    if quote_id is not None:
        conditions.append("id = ?")
        params.append(quote_id)
    where = " WHERE " + " AND ".join(conditions) if conditions else ""
    with closing(sqlite3.connect(DB_PATH)) as db, db:
        db.row_factory = sqlite3.Row
        db.execute("BEGIN")
        total = db.execute(f"SELECT COUNT(*) FROM group_quotes{where}", params).fetchone()[0]
        pages = max(1, (total + WEBUI_PAGE_SIZE - 1) // WEBUI_PAGE_SIZE)
        page = min(max(1, page), pages)
        rows = db.execute(
            "SELECT CAST(id AS TEXT) AS id, group_id, user_id, substr(user_nickname, 1, 100) AS user_nickname, created_at "
            f"FROM group_quotes{where} ORDER BY id DESC LIMIT ? OFFSET ?",
            (*params, WEBUI_PAGE_SIZE, (page - 1) * WEBUI_PAGE_SIZE),
        ).fetchall()
    return {"rows": [dict(row) for row in rows], "total": total, "page": page, "pages": pages}


def _preview_quote(quote_id: int, group_id: str) -> Dict[str, str]:
    """读取指定群的预览；原图缺失或不可解码时不改动语录记录。"""
    with closing(sqlite3.connect(DB_PATH)) as db:
        row = db.execute(
            "SELECT image_path FROM group_quotes WHERE group_id = ? AND id = ?", (group_id, quote_id)
        ).fetchone()
    if row is None:
        return {"error": "这条语录已不存在，请刷新列表。"}

    try:
        path = _validate_image_path(group_id, Path(row[0]))
        with Image.open(path, formats=("JPEG", "PNG", "WEBP", "GIF", "BMP")) as original:
            if original.width * original.height > WEBUI_PREVIEW_MAX_PIXELS:
                return {"error": "图片尺寸过大，无法预览。"}
            original.thumbnail((1600, 1600), Image.Resampling.LANCZOS)
            if "A" in original.getbands() or "transparency" in original.info:
                with original.convert("RGBA") as transparent:
                    image = Image.new("RGB", transparent.size, "white")
                    image.paste(transparent, mask=transparent.getchannel("A"))
            else:
                image = original.convert("RGB")
            with image:
                for edge, quality in ((1600, 85), (1200, 78), (800, 70)):
                    image.thumbnail((edge, edge), Image.Resampling.LANCZOS)
                    with BytesIO() as output:
                        image.save(output, format="JPEG", quality=quality)
                        if output.tell() <= WEBUI_PREVIEW_MAX_BYTES:
                            encoded = base64.b64encode(output.getbuffer()).decode("ascii")
                            return {"src": f"data:image/jpeg;base64,{encoded}"}
    except FileNotFoundError:
        return {"error": "语录图片文件已丢失。"}
    except (OSError, ValueError, Image.DecompressionBombError):
        return {"error": "语录图片无效或不可读取。"}
    return {"error": "图片超过 WebUI 预览大小限制。"}


def _save_quote(
    *,
    group_id: str,
    user_id: str,
    user_nickname: str,
    message_id: str,
    image_hash: str,
    image_base64: str,
    max_quotes: int,
) -> Tuple[int, bool]:
    # 计算哈希（如果缺失）
    image_bytes = base64.b64decode(image_base64)
    if not image_hash:
        image_hash = hashlib.sha256(image_bytes).hexdigest()
    image_path = IMAGES_DIR / group_id / f"{image_hash}.png"

    with closing(sqlite3.connect(DB_PATH)) as db, db:
        db.execute("BEGIN IMMEDIATE")
        _validate_image_path(group_id, image_path)
        # 保存图片文件
        image_path.parent.mkdir(parents=True, exist_ok=True)
        if not image_path.exists():
            image_path.write_bytes(image_bytes)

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
            (group_id, user_id, user_nickname, image_hash, str(image_path), message_id, time.time()),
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
                _validate_image_path(group_id, Path(stale_path)).unlink(missing_ok=True)

    return quote_id, True


def _read_quote(group_id: str, quote_id: Optional[int]) -> Optional[Tuple[int, Optional[str]]]:
    with closing(sqlite3.connect(DB_PATH)) as db, db:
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
        path = _validate_image_path(group_id, Path(image_path))
        try:
            image_bytes = path.read_bytes()
        except FileNotFoundError:
            # 文件丢失，清理孤立记录
            db.execute("BEGIN IMMEDIATE")
            if not path.is_file():
                db.execute("DELETE FROM group_quotes WHERE group_id = ? AND id = ?", (group_id, selected_id))
                return selected_id, None
            if db.execute("SELECT 1 FROM group_quotes WHERE id = ?", (selected_id,)).fetchone() is None:
                return None
            image_bytes = path.read_bytes()
        return selected_id, base64.b64encode(image_bytes).decode("ascii")


def _delete_quote(
    quote_id: int, *, group_id: Optional[str] = None, submitter_id: Optional[str] = None
) -> Tuple[Literal["deleted", "not_submitter", "not_found"], Optional[str]]:
    with closing(sqlite3.connect(DB_PATH)) as db, db:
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
        _validate_image_path(stored_group_id, Path(image_path)).unlink(missing_ok=True)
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
