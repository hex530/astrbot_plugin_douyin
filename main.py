"""抖音私信 Bot - AstrBot 插件主入口

功能：
- Playwright 无头浏览器扫码登录抖音网页版，登录态持久化
- 后台轮询监听私信新消息
- 收到新消息触发 LLM 生成回复并自动发出
- 视频识别：私信里的抖音视频链接自动解析封面并调用视觉模型识别
- 作品查看：提取对方主页，抓取作品列表
- 与互通桥（astrbot_plugin_bridge）联动：抖音消息写入统一消息流 flow.db，
  共享跨平台上下文

指令：
- /抖音登录   生成扫码登录二维码
- /抖音状态   查看登录态与监听状态
- /抖音退出   清除登录态并停止监听
- /抖音作品   查看当前会话对方的最新作品列表
- /抖音视频 <链接>   识别指定抖音视频内容
"""

from __future__ import annotations

import asyncio
import json
import os
import re
import sqlite3
import time
from pathlib import Path
from typing import Optional

from astrbot.api import logger
from astrbot.api.event import AstrMessageEvent, filter
from astrbot.api.message_components import Image, Plain
from astrbot.api.star import Star, register
from astrbot.api.web import error_response, json_response, request

from .core.browser import BrowserManager
from .core.douyin import DouyinClient
from .core.vision import VisionAnalyzer
from .core.nurture import DouyinNurturer

P = "astrbot_plugin_douyin"
PLATFORM = "douyin"

# 互通桥数据目录名（同目录下的兄弟插件）
BRIDGE_DIR_NAME = "astrbot_plugin_bridge"
FLOW_DB = "flow.db"


@register(P, "黯渊", "抖音私信监听 + LLM 自动回复 + 互通桥联动 + WUI 内嵌远程浏览器（真浏览器画面/点击拖动/文本输入/自动定位输入框/自动抓 Cookie/自动续期/掉线通知）+ 互动养号（点赞/评论/关注/收藏）+ 浏览器依赖自动安装", "0.5.12")
class DouyinPlugin(Star):
    def __init__(self, context, config=None):
        super().__init__(context)
        self._cfg = config or {}
        self._data_dir = self._resolve_data_dir()
        self._browser = BrowserManager(self._data_dir, headless=True)
        self._client = DouyinClient(self._browser)
        self._vision = VisionAnalyzer(self._cfg_get)
        self._task: Optional[asyncio.Task] = None
        self._running = False
        self._state_file = os.path.join(self._data_dir, "douyin_state.json")
        self._processed_keys: set[str] = set()
        self._load_state()
        self._register_web_apis(context)
        # 维护任务：Cookie 自动刷新 / 掉线检测 / 评论监控
        self._maintenance_task: Optional[asyncio.Task] = None
        self._comment_task: Optional[asyncio.Task] = None
        self._offline_notified = False
        self._last_cookie_refresh = 0.0
        self._comment_seen: dict[str, set[str]] = {}
        # 互动养号引擎（复用同一浏览器登录态）
        self._nurture = DouyinNurturer(self._browser, self._cfg_get)

    # ── 基础 ────────────────────────────────────────────────────
    def _resolve_data_dir(self) -> str:
        try:
            return self.context.get_data_dir()
        except Exception:
            return os.path.join(os.getcwd(), "data", "plugin_data", P)

    def _cfg_get(self, key, default=None):
        cfg = self._cfg
        if isinstance(cfg, dict):
            return cfg.get(key, default)
        return getattr(cfg, key, default)

    def _load_state(self) -> None:
        try:
            if os.path.exists(self._state_file):
                data = json.loads(Path(self._state_file).read_text(encoding="utf-8"))
                self._processed_keys = set(data.get("processed_keys", []) or [])
        except Exception:
            self._processed_keys = set()

    def _save_state(self) -> None:
        try:
            Path(self._data_dir).mkdir(parents=True, exist_ok=True)
            Path(self._state_file).write_text(
                json.dumps(
                    {"processed_keys": list(self._processed_keys)[-500:]},
                    ensure_ascii=False,
                    indent=2,
                ),
                encoding="utf-8",
            )
        except Exception as exc:
            logger.warning(f"[douyin] 状态保存失败: {exc}")

    def _flow_db_path(self) -> Optional[str]:
        """定位互通桥 flow.db 路径。"""
        candidates = [
            os.path.join(self._data_dir, "..", BRIDGE_DIR_NAME, FLOW_DB),
            os.path.join(os.path.dirname(self._data_dir), BRIDGE_DIR_NAME, FLOW_DB),
        ]
        for c in candidates:
            p = os.path.abspath(c)
            if os.path.exists(p):
                return p
        return None

    def _flow_append(self, unified_uid: str, user_id: str, content: str, role: str) -> None:
        """写入互通桥统一消息流（失败静默，不影响主流程）。"""
        db = self._flow_db_path()
        if not db:
            return
        try:
            conn = sqlite3.connect(db)
            conn.execute(
                "INSERT INTO unified_flow "
                "(unified_uid, platform, user_id, role, content, ts, created_at) "
                "VALUES (?, ?, ?, ?, ?, ?, ?)",
                (
                    unified_uid,
                    PLATFORM,
                    user_id,
                    role,
                    content.strip(),
                    int(time.time()),
                    time.strftime("%Y-%m-%d %H:%M:%S"),
                ),
            )
            conn.commit()
            conn.close()
        except Exception as exc:
            logger.warning(f"[douyin] 写入互通桥消息流失败: {exc}")

    def _flow_context(self, unified_uid: str, limit: int = 16) -> str:
        """读互通桥最近消息拼上下文（失败返回空）。"""
        db = self._flow_db_path()
        if not db:
            return ""
        try:
            conn = sqlite3.connect(db)
            conn.row_factory = sqlite3.Row
            rows = conn.execute(
                "SELECT platform, role, content, created_at FROM unified_flow "
                "WHERE unified_uid = ? ORDER BY ts DESC LIMIT ?",
                (unified_uid, limit),
            ).fetchall()
            conn.close()
            rows.reverse()
            lines = []
            for r in rows:
                who = "我" if r["role"] == "user" else "你"
                lines.append(f"[{r['platform']} {r['created_at']}] {who}: {r['content']}")
            return "\n".join(lines)
        except Exception as exc:
            logger.warning(f"[douyin] 读取互通桥上下文失败: {exc}")
            return ""

    # ── LLM ─────────────────────────────────────────────────────
    def _resolve_chat_provider_id(self) -> str:
        try:
            getter = getattr(self.context, "get_using_provider", None)
            if callable(getter):
                provider = getter()
                if provider is not None:
                    meta = provider.meta() if callable(getattr(provider, "meta", None)) else None
                    pid = getattr(meta, "id", None) if meta is not None else None
                    if pid:
                        return str(pid)
        except Exception:
            pass
        try:
            getter = getattr(self.context, "get_all_providers", None)
            if callable(getter):
                providers = getter() or []
                if providers:
                    meta = providers[0].meta() if callable(getattr(providers[0], "meta", None)) else None
                    pid = getattr(meta, "id", None) if meta is not None else None
                    if pid:
                        return str(pid)
        except Exception:
            pass
        return ""

    async def _llm_reply(self, user_msg: str, context_text: str, max_len: int = 500) -> str:
        """用 LLM 生成回复，返回空串表示失败。"""
        pid = self._resolve_chat_provider_id()
        if not pid:
            logger.error("[douyin] 未找到可用的默认聊天模型")
            return ""

        system = (
            "你是抖音私信里的一个友善、自然的聊天伙伴。"
            "用口语化的中文回复，简短真诚，不要用模板腔。"
            "如果附带了跨平台上下文，说明对方在其他平台也聊过，保持一致的记忆和语气。"
        )
        prompt = f"对方发来：{user_msg}\n\n最近对话上下文：\n{context_text or '（无）'}\n\n请回复："
        try:
            resp = await self.context.llm_generate(
                prompt=prompt,
                system_prompt=system,
                max_tokens=max_len,
                chat_provider_id=pid,
            )
            text = resp.completion_text.strip() if resp and resp.completion_text else ""
            return text[:max_len]
        except Exception as exc:
            logger.error(f"[douyin] LLM 调用失败: {exc}")
            return ""

    # ── 视频识别 ────────────────────────────────────────────────
    @staticmethod
    def _extract_video_link(text: str) -> Optional[str]:
        """从文本中提取抖音视频链接。"""
        if not text:
            return None
        patterns = [
            r"https?://v\.douyin\.com/[\w\-]+",
            r"https?://www\.douyin\.com/video/[\d]+",
            r"https?://www\.douyin\.com/note/[\d]+",
            r"https?://www\.iesdouyin\.com/share/video/[\d]+",
        ]
        for pat in patterns:
            m = re.search(pat, text)
            if m:
                return m.group(0)
        return None

    async def _vision_analyze(self, image_path: str, title: str = "") -> str:
        """识别视频封面：优先走独立视觉模型（硅基流动/OpenAI 兼容），否则走 AstrBot LLM。"""
        if not os.path.exists(image_path):
            return ""
        # 独立视觉模型链路（siliconflow / openai）
        if self._vision.enabled():
            return self._vision.analyze(image_path, title, 300)
        # 回退：AstrBot 当前聊天模型
        # 先确保格式受支持（GIF/WebP 等转 PNG，避免 Gemini 报 mime 不支持）
        if self._cfg_get("image_auto_convert", True):
            try:
                image_path = VisionAnalyzer.ensure_supported(image_path)
            except Exception as exc:
                logger.warning(f"[douyin] 图片格式预处理失败: {exc}")
        pid = self._resolve_chat_provider_id()
        if not pid:
            logger.warning("[douyin] 未找到视觉模型，跳过视频画面识别")
            return ""
        system = (
            "你是视频内容分析助手。根据视频封面画面，用一两句话概括视频内容："
            "画面里有什么、什么主题、什么氛围。不要猜测没有依据的信息，"
            "封面信息不足时如实说看不到更多细节。"
        )
        prompt = f"视频标题：{title or '（未知）'}\n请分析这个视频封面的画面内容："
        try:
            resp = await self.context.llm_generate(
                prompt=prompt,
                system_prompt=system,
                image_urls=[image_path],
                max_tokens=300,
                chat_provider_id=pid,
            )
            text = resp.completion_text.strip() if resp and resp.completion_text else ""
            return text[:300]
        except Exception as exc:
            logger.error(f"[douyin] 视觉识别失败: {exc}")
            return ""

    async def _analyze_video_url(self, video_url: str, sender_hint: str = "") -> Optional[str]:
        """完整识别一条视频：解析 meta → 下载封面 → 视觉分析，返回汇报文本。"""
        try:
            meta = await self._client.extract_video_meta(video_url)
            if not meta:
                return "视频解析失败，可能链接已失效或页面未加载。"
            title = (meta.get("title") or "").strip()
            desc = (meta.get("description") or "").strip()
            cover = (meta.get("cover") or "").strip()

            parts = [f"🎬 {title or '抖音视频'}"]
            if desc:
                parts.append(f"📝 {desc[:120]}")
            if cover:
                cover_path = os.path.join(self._data_dir, "cache", f"video_cover_{int(time.time())}.jpg")
                if await self._client.download_image(cover, cover_path):
                    vision = await self._vision_analyze(cover_path, title)
                    if vision:
                        parts.append(f"👁 画面识别：{vision}")
            return "\n".join(parts)
        except Exception as exc:
            logger.exception(f"[douyin] 视频识别链路异常: {exc}")
            return "视频识别出错，稍后再试。"

    # ── 生命周期 ────────────────────────────────────────────────
    async def initialize(self):
        """插件激活：按配置自动启动监听。"""
        if self._cfg_get("auto_start", True):
            asyncio.create_task(self._start_listener())
        # 维护任务（Cookie 自动刷新 / 掉线检测通知 / 评论监控）
        if self._maintenance_task is None:
            self._maintenance_task = asyncio.create_task(self._maintenance_loop())
        if self._comment_task is None:
            self._comment_task = asyncio.create_task(self._comment_monitor_loop())

    async def _start_listener(self) -> None:
        if self._running:
            return
        self._running = True
        logger.info("[douyin] 监听任务启动")
        interval = max(15, int(self._cfg_get("poll_interval", 20) or 20))
        try:
            ready = await self._client.ensure_ready()
            if not ready:
                logger.warning("[douyin] 登录态不可用，等待扫码指令（/抖音登录）")
        except Exception as exc:
            logger.error(f"[douyin] 初始化失败: {exc}")

        while self._running:
            try:
                if not self._browser.is_authenticated:
                    await asyncio.sleep(interval)
                    continue
                msgs = await self._client.poll_new_messages()
                for msg in msgs:
                    await self._handle_message(msg)
            except Exception as exc:
                logger.warning(f"[douyin] 轮询异常（自动重试）: {exc}")
            await asyncio.sleep(interval)

    async def _handle_message(self, msg) -> None:
        key = msg.key
        if key in self._processed_keys:
            return
        self._processed_keys.add(key)
        self._save_state()

        unified_uid = f"douyin:{msg.conversation_id}"
        logger.info(f"[douyin] 新私信来自 {msg.sender_name}: {msg.content[:50] or '[图片]'}")

        # 0) 消息本地存档（收到的消息，未过白名单也记录）
        if self._cfg_get("msg_archive", True):
            self._archive_message(msg.conversation_id, msg.sender_name, msg.content or "[图片]", "user")

        # 1) 视频链接自动识别（单独走视觉链路，不打断正常回复）
        video_link = self._extract_video_link(msg.content)
        if video_link and self._cfg_get("video_auto_analyze", True):
            try:
                report = await self._analyze_video_url(video_link, msg.sender_name)
                if report:
                    ok = await self._client.send_message(report)
                    if ok:
                        logger.info(f"[douyin] 已自动识别视频并回复 {msg.sender_name}")
                        if self._cfg_get("msg_archive", True):
                            self._archive_message(msg.conversation_id, msg.sender_name, report, "assistant")
            except Exception as exc:
                logger.warning(f"[douyin] 视频自动识别异常: {exc}")

        # 2) 图片自动识别（私信里的图片下载后走视觉模型）
        img_note = ""
        if msg.images and self._cfg_get("image_auto_analyze", False):
            try:
                desc = await self._analyze_message_images(msg)
                if desc:
                    img_note = f"\n📷 图片识别：{desc}"
            except Exception as exc:
                logger.warning(f"[douyin] 图片识别异常: {exc}")

        # 3) 写入互通桥统一消息流
        if self._cfg_get("bridge_enabled", True):
            self._flow_append(unified_uid, msg.conversation_id, msg.content or "[图片]", "user")

        # 4) 白名单过滤：未命中白名单的消息只记录不回复
        if not self._whitelist_allowed(msg):
            logger.info(f"[douyin] 会话 {msg.sender_name} 不在白名单/未命中关键词，跳过回复")
            return

        # 5) 回复开关 + 防打扰时段
        if not self._cfg_get("reply_enabled", True):
            return
        if self._is_quiet_hours():
            logger.info("[douyin] 当前处于防打扰时段，跳过自动回复")
            return

        # 6) 生成回复
        ctx = ""
        if self._cfg_get("bridge_enabled", True):
            ctx = self._flow_context(unified_uid)
        user_text = (msg.content or "[图片]") + img_note
        reply = await self._llm_reply(user_text, ctx, int(self._cfg_get("max_reply_len", 500) or 500))
        if not reply:
            return

        # 7) 发送回复
        ok = await self._client.send_message(reply)
        if ok:
            if self._cfg_get("bridge_enabled", True):
                self._flow_append(unified_uid, msg.conversation_id, reply, "assistant")
            if self._cfg_get("msg_archive", True):
                self._archive_message(msg.conversation_id, msg.sender_name, reply, "assistant")
            logger.info(f"[douyin] 已回复 {msg.sender_name}")
        else:
            logger.error("[douyin] 回复发送失败")

    # ── 消息增强：白名单 / 防打扰 / 图片识别 / 存档 ──────────────
    def _whitelist_allowed(self, msg) -> bool:
        """会话白名单 + 关键词白名单双重过滤，全关时放行。"""
        # 会话白名单
        if self._cfg_get("whitelist_enabled", False):
            wl = [s.strip() for s in str(self._cfg_get("whitelist_sessions", "") or "").split(",") if s.strip()]
            if wl:
                name = (msg.sender_name or "").strip()
                cid = (msg.conversation_id or "").strip()
                if name not in wl and cid not in wl:
                    return False
        # 关键词白名单
        if self._cfg_get("keyword_whitelist_enabled", False):
            kws = [k.strip() for k in str(self._cfg_get("keyword_whitelist", "") or "").split(",") if k.strip()]
            if kws and not any(k in (msg.content or "") for k in kws):
                return False
        return True

    def _is_quiet_hours(self) -> bool:
        """是否处于防打扰时段（支持跨天，如 23:00-08:00）。"""
        if not self._cfg_get("quiet_hours_enabled", False):
            return False
        try:
            def _parse(t: str) -> int:
                h, _, m = (t or "00:00").partition(":")
                return int(h or 0) * 60 + int(m or 0)

            now = time.localtime()
            cur = now.tm_hour * 60 + now.tm_min
            start = _parse(str(self._cfg_get("quiet_hours_start", "23:00") or "23:00"))
            end = _parse(str(self._cfg_get("quiet_hours_end", "08:00") or "08:00"))
            if start == end:
                return False
            if start < end:
                return start <= cur < end
            return cur >= start or cur < end
        except Exception:
            return False

    async def _analyze_message_images(self, msg) -> str:
        """下载私信图片并调用视觉模型识别，返回描述文本。"""
        descs = []
        for url in msg.images[:3]:
            try:
                img_path = os.path.join(self._data_dir, "cache", f"msg_img_{int(time.time())}_{len(descs)}.jpg")
                ok = await self._client.download_image(url, img_path)
                if not ok or not os.path.exists(img_path):
                    continue
                vision = await self._vision_analyze(img_path, "私信图片")
                if vision:
                    descs.append(vision)
            except Exception as exc:
                logger.warning(f"[douyin] 私信图片识别失败: {exc}")
        return "；".join(descs)[:500]

    def _archive_message(self, conv_id: str, sender: str, content: str, role: str) -> None:
        """消息本地存档（SQLite，防并发写）。"""
        try:
            db_path = os.path.join(self._data_dir, "messages.db")
            conn = sqlite3.connect(db_path, timeout=5)
            conn.execute(
                "CREATE TABLE IF NOT EXISTS messages ("
                "id INTEGER PRIMARY KEY AUTOINCREMENT,"
                "conv_id TEXT, sender TEXT, role TEXT, content TEXT, ts REAL)"
            )
            conn.execute(
                "INSERT INTO messages (conv_id, sender, role, content, ts) VALUES (?,?,?,?,?)",
                (conv_id, sender[:50], role, content[:2000], time.time()),
            )
            conn.commit()
            conn.close()
        except Exception as exc:
            logger.warning(f"[douyin] 消息存档失败: {exc}")

    def _query_archive(self, conv_id: str = "", limit: int = 50) -> list[dict]:
        """查询本地消息存档（供 WUI/指令回溯）。"""
        try:
            db_path = os.path.join(self._data_dir, "messages.db")
            if not os.path.exists(db_path):
                return []
            conn = sqlite3.connect(db_path, timeout=5)
            if conv_id:
                rows = conn.execute(
                    "SELECT conv_id, sender, role, content, ts FROM messages WHERE conv_id=? ORDER BY id DESC LIMIT ?",
                    (conv_id, limit),
                ).fetchall()
            else:
                rows = conn.execute(
                    "SELECT conv_id, sender, role, content, ts FROM messages ORDER BY id DESC LIMIT ?",
                    (limit,),
                ).fetchall()
            conn.close()
            return [
                {"conv_id": r[0], "sender": r[1], "role": r[2], "content": r[3], "ts": r[4]}
                for r in rows
            ]
        except Exception:
            return []

    # ── 维护任务：Cookie 自动刷新 / 掉线检测 / 通知 ────────────────
    async def _maintenance_loop(self) -> None:
        """后台维护循环：定期检查登录态、自动刷新 Cookie、掉线通知/重连。"""
        logger.info("[douyin] 维护任务启动（Cookie 自动刷新 / 掉线检测）")
        while True:
            try:
                await self._maintenance_tick()
            except Exception as exc:
                logger.warning(f"[douyin] 维护任务异常: {exc}")
            await asyncio.sleep(60)

    async def _maintenance_tick(self) -> None:
        """单次维护检查：登录态检测 + 掉线处理 + Cookie 定期刷新。"""
        cfg_refresh = self._cfg_get("cookie_auto_refresh", True)
        cfg_notify = self._cfg_get("offline_notify", True)
        cfg_relogin = self._cfg_get("offline_relogin", True)

        # 进程级保活：浏览器页面卡死/崩溃自动重启
        if self._cfg_get("keepalive_enabled", True) and self._browser.is_started:
            kp_interval = max(30, int(self._cfg_get("keepalive_check_interval", 120) or 120))
            now = time.time()
            if now - getattr(self, "_last_kp_check", 0.0) >= kp_interval:
                self._last_kp_check = now
                try:
                    await asyncio.wait_for(self._browser.page.evaluate("1 + 1"), timeout=8)
                except Exception:
                    logger.warning("[douyin] 浏览器页面无响应，尝试重启浏览器…")
                    try:
                        await self._browser.close()
                    except Exception:
                        pass
                    try:
                        if not self._browser.is_started:
                            await self._browser.start()
                        logger.info("[douyin] 保活：浏览器已自动拉起")
                    except Exception as exc:
                        logger.warning(f"[douyin] 保活拉起浏览器失败: {exc}")
        online = False
        if self._browser.is_started:
            try:
                online = await self._browser._check_login_status()
            except Exception:
                online = False

        if not online:
            # 掉线：尝试自动重连
            if cfg_relogin and self._browser.is_authenticated:
                try:
                    logger.warning("[douyin] 检测到掉线，尝试用已保存 Cookie 自动重连")
                    ok = await self._browser.reconnect()
                    if ok:
                        online = True
                        logger.info("[douyin] 自动重连成功")
                except Exception as exc:
                    logger.warning(f"[douyin] 自动重连失败: {exc}")
            if not online:
                if cfg_notify and not self._offline_notified:
                    self._offline_notified = True
                    await self._send_notify("⚠️ 抖音登录已掉线，自动重连失败。请到 WebUI 重新扫码或注入 Cookie。")
                return

        # 在线：清除掉线标记
        if self._offline_notified:
            self._offline_notified = False
            if cfg_notify:
                await self._send_notify("✅ 抖音登录已恢复在线。")

        # Cookie 自动刷新（定期重存最新 storage_state，延长登录寿命）
        if cfg_refresh and self._browser.is_started:
            interval = max(300, int(self._cfg_get("cookie_refresh_interval", 3600) or 3600))
            now = time.time()
            if now - self._last_cookie_refresh >= interval:
                try:
                    await self._browser._save_storage_state()
                    self._last_cookie_refresh = now
                    logger.info("[douyin] Cookie 已自动刷新保存")
                except Exception as exc:
                    logger.warning(f"[douyin] Cookie 自动刷新失败: {exc}")

    async def _send_notify(self, text: str) -> None:
        """向通知目标会话发送消息（context.send_message 通道，最通用）。"""
        target = str(self._cfg_get("notify_target", "") or "").strip()
        if not target:
            logger.debug("[douyin] 未配置 notify_target，跳过通知")
            return
        try:
            from astrbot.core.message.message_event_result import MessageEventResult

            await self.context.send_message(
                target,
                MessageEventResult().message(str(text)),
            )
            logger.info(f"[douyin] 通知已发送: {text[:40]}")
        except Exception as exc:
            logger.warning(f"[douyin] 通知发送失败: {exc}")

    # ── 评论监控 ──────────────────────────────────────────────────
    async def _comment_monitor_loop(self) -> None:
        """定时抓取监控视频的新评论，有新增时通知。"""
        logger.info("[douyin] 评论监控任务启动")
        while True:
            try:
                if self._cfg_get("comment_monitor_enabled", False):
                    await self._comment_monitor_tick()
            except Exception as exc:
                logger.warning(f"[douyin] 评论监控异常: {exc}")
            await asyncio.sleep(
                max(120, int(self._cfg_get("comment_monitor_interval", 600) or 600))
            )

    async def _comment_monitor_tick(self) -> None:
        """抓取一次所有监控视频的新评论。"""
        videos = [v.strip() for v in str(self._cfg_get("comment_monitor_videos", "") or "").split(",") if v.strip()]
        if not videos:
            return
        if not self._browser.is_authenticated and not await self._real_auth():
            return
        for url in videos:
            try:
                link = self._extract_video_link(url)
                if not link:
                    continue
                comments = await self._client.fetch_video_comments(link, 15)
                if not comments:
                    continue
                seen = self._comment_seen.setdefault(link, set())
                new_ones = []
                for c in comments:
                    cid = str(c.get("id") or c.get("content") or "")[:80]
                    if cid and cid not in seen:
                        seen.add(cid)
                        new_ones.append(c.get("content") or "")
                # 首次建立基线不通知
                if len(seen) == len(new_ones) and len(seen) == len(comments):
                    continue
                if new_ones:
                    self._comment_seen[link] = seen
                    if self._cfg_get("comment_monitor_enabled", False):
                        text = "💬 视频有新评论：\n" + "\n".join(f"- {c[:60]}" for c in new_ones[:5])
                        await self._send_notify(text)
            except Exception as exc:
                logger.warning(f"[douyin] 评论监控抓取失败 {url}: {exc}")
            await asyncio.sleep(5)

    # ── 指令 ────────────────────────────────────────────────────
    @filter.command("抖音登录")
    async def douyin_login(self, event: AstrMessageEvent):
        """生成扫码登录二维码并发送图片到当前会话。"""
        yield event.plain_result("开始准备抖音扫码登录，稍等…")
        try:
            if not self._running:
                asyncio.create_task(self._start_listener())
                await asyncio.sleep(1)
            # 确保浏览器已启动并打开登录页
            if not self._browser.is_started:
                await self._browser.start()
            await self._browser.ensure_authenticated()
            qr_path = await self._browser.wait_qr_screenshot()
            if os.path.exists(qr_path):
                yield event.chain_result([Image(file=qr_path), Plain("用抖音 App 扫码登录，登录后我会自动开始监听私信。")])
            else:
                yield event.plain_result("二维码截图失败，请重试。")
        except Exception as exc:
            logger.exception(f"[douyin] 登录流程异常: {exc}")
            yield event.plain_result(f"❌ 登录流程出错：{exc}")

    @filter.command("抖音状态")
    async def douyin_status(self, event: AstrMessageEvent):
        st = await self._client.status()
        lines = [
            "📱 抖音私信 Bot 状态",
            f"登录态：{'✅ 已登录' if st['authenticated'] else '❌ 未登录'}",
            f"监听中：{'✅ 是' if self._running else '❌ 否'}",
            f"跟踪会话数：{st['conversations_tracked']}",
            f"互通桥联动：{'✅ 开' if self._cfg_get('bridge_enabled', True) else '❌ 关'}",
            f"视频识别模型：{self._vision.describe()}",
        ]
        yield event.plain_result("\n".join(lines))

    @filter.command("抖音退出")
    async def douyin_logout(self, event: AstrMessageEvent):
        """清除登录态并停止监听。"""
        self._running = False
        if self._task:
            try:
                self._task.cancel()
            except Exception:
                pass
            self._task = None
        try:
            state_file = os.path.join(self._data_dir, "douyin_storage.json")
            if os.path.exists(state_file):
                os.remove(state_file)
        except Exception:
            pass
        self._client.reset_snapshot()
        try:
            await self._browser.close()
        except Exception:
            pass
        yield event.plain_result("已退出抖音登录并停止监听。")

    @filter.command("抖音作品")
    async def douyin_works(self, event: AstrMessageEvent, num: str = "10"):
        """查看当前会话对方的最新作品列表。"""
        if not self._browser.is_authenticated:
            yield event.plain_result("还没登录抖音，先 /抖音登录 扫码。")
            return
        try:
            limit = max(1, min(int(num or 10), 20))
        except Exception:
            limit = 10

        yield event.plain_result("正在打开对方主页抓取作品，稍等…")
        try:
            peer = await self._client.get_current_peer()
            if not peer:
                yield event.plain_result("没找到当前会话的对方主页，先打开一个私信会话再试。")
                return
            works = await self._client.fetch_user_works(peer["sec_uid"], limit)
            if not works:
                yield event.plain_result(f"对方（{peer['name'] or '未知'}）主页没有抓到作品，可能主页为空或页面加载失败。")
                return

            lines = [f"📱 {peer['name'] or '对方'} 的最新作品（{len(works)} 个）:"]
            for i, w in enumerate(works, 1):
                title = (w.get("title") or "（无标题）").strip()[:50]
                likes = f" ❤️{w['likes']}" if w.get("likes") else ""
                lines.append(f"{i}. {title}{likes}")
            yield event.plain_result("\n".join(lines))
        except Exception as exc:
            logger.exception(f"[douyin] 作品抓取异常: {exc}")
            yield event.plain_result(f"❌ 作品抓取出错：{exc}")

    @filter.command("抖音视频")
    async def douyin_video(self, event: AstrMessageEvent, url: str = ""):
        """识别指定抖音视频（解析信息 + 视觉识别画面）。"""
        url = (url or "").strip()
        if not url:
            yield event.plain_result("用法：/抖音视频 <视频链接>")
            return
        link = self._extract_video_link(url)
        if not link:
            yield event.plain_result("这个链接看起来不是抖音视频链接。")
            return
        if not self._browser.is_authenticated:
            yield event.plain_result("还没登录抖音，先 /抖音登录 扫码。")
            return
        yield event.plain_result("正在解析视频并识别画面，稍等…")
        report = await self._analyze_video_url(link)
        yield event.plain_result(report or "视频识别失败。")

    @filter.command("抖音搜索")
    async def douyin_search(self, event: AstrMessageEvent, keyword: str = "", num: str = "8"):
        """搜索抖音视频，返回标题/作者/链接。"""
        keyword = (keyword or "").strip()
        if not keyword:
            yield event.plain_result("用法：/抖音搜索 <关键词> [数量]")
            return
        if not self._browser.is_authenticated:
            yield event.plain_result("还没登录抖音，先 /抖音登录 扫码。")
            return
        try:
            limit = max(1, min(int(num or 8), 15))
        except Exception:
            limit = 8
        yield event.plain_result(f"正在搜索「{keyword}」，稍等…")
        try:
            results = await self._client.search_videos(keyword, limit)
            if not results:
                yield event.plain_result("没搜到结果，换个关键词试试。")
                return
            lines = [f"🔍 「{keyword}」的搜索结果（{len(results)} 条）:"]
            for i, r in enumerate(results, 1):
                author = f"（{r['author']}）" if r.get("author") else ""
                lines.append(f"{i}. {r['title'][:40]}{author}")
                lines.append(f"   {r['link']}")
            yield event.plain_result("\n".join(lines))
        except Exception as exc:
            logger.exception(f"[douyin] 搜索异常: {exc}")
            yield event.plain_result(f"❌ 搜索出错：{exc}")

    @filter.command("抖音评论")
    async def douyin_comments(self, event: AstrMessageEvent, url: str = "", num: str = "8"):
        """抓取视频热门评论。"""
        url = (url or "").strip()
        if not url:
            yield event.plain_result("用法：/抖音评论 <视频链接> [数量]")
            return
        link = self._extract_video_link(url)
        if not link:
            yield event.plain_result("这个链接看起来不是抖音视频链接。")
            return
        if not self._browser.is_authenticated:
            yield event.plain_result("还没登录抖音，先 /抖音登录 扫码。")
            return
        try:
            limit = max(1, min(int(num or 8), 15))
        except Exception:
            limit = 8
        yield event.plain_result("正在抓取评论，稍等…")
        try:
            comments = await self._client.fetch_video_comments(link, limit)
            if not comments:
                yield event.plain_result("没抓到评论，可能视频无评论或页面未加载。")
                return
            lines = [f"💬 热门评论（{len(comments)} 条）:"]
            for i, c in enumerate(comments, 1):
                lines.append(f"{i}. {c['content']}")
            yield event.plain_result("\n".join(lines))
        except Exception as exc:
            logger.exception(f"[douyin] 评论抓取异常: {exc}")
            yield event.plain_result(f"❌ 评论抓取出错：{exc}")

    @filter.command("抖音下载")
    async def douyin_download(self, event: AstrMessageEvent, url: str = ""):
        """提取视频无水印直链。"""
        url = (url or "").strip()
        if not url:
            yield event.plain_result("用法：/抖音下载 <视频链接>")
            return
        link = self._extract_video_link(url)
        if not link:
            yield event.plain_result("这个链接看起来不是抖音视频链接。")
            return
        if not self._browser.is_authenticated:
            yield event.plain_result("还没登录抖音，先 /抖音登录 扫码。")
            return
        yield event.plain_result("正在解析视频直链，稍等…")
        try:
            info = await self._client.extract_video_download(link)
            if not info:
                yield event.plain_result("没解析到直链，可能视频已失效或需要先播放。")
                return
            lines = [f"🎬 {info.get('title') or '抖音视频'}"]
            if info.get("play_url"):
                lines.append(f"📥 无水印直链：\n{info['play_url']}")
            if info.get("cover"):
                lines.append(f"🖼 封面：{info['cover']}")
            yield event.plain_result("\n".join(lines))
        except Exception as exc:
            logger.exception(f"[douyin] 下载直链解析异常: {exc}")
            yield event.plain_result(f"❌ 解析出错：{exc}")

    @filter.command("抖音资料")
    async def douyin_profile(self, event: AstrMessageEvent):
        """查看当前会话对方的主页资料。"""
        if not self._browser.is_authenticated:
            yield event.plain_result("还没登录抖音，先 /抖音登录 扫码。")
            return
        yield event.plain_result("正在打开对方主页抓取资料，稍等…")
        try:
            peer = await self._client.get_current_peer()
            if not peer:
                yield event.plain_result("没找到当前会话的对方主页，先打开一个私信会话再试。")
                return
            profile = await self._client.fetch_user_profile(peer["sec_uid"])
            if not profile:
                yield event.plain_result("主页资料抓取失败，可能页面未加载。")
                return
            lines = [f"👤 {profile.get('nickname') or peer.get('name') or '对方'}"]
            if profile.get("signature"):
                lines.append(f"📝 {profile['signature'][:60]}")
            if profile.get("fans"):
                lines.append(f"👥 粉丝：{profile['fans']}")
            if profile.get("works"):
                lines.append(f"🎬 作品：{profile['works']}")
            if profile.get("likes"):
                lines.append(f"❤️ 获赞：{profile['likes']}")
            yield event.plain_result("\n".join(lines))
        except Exception as exc:
            logger.exception(f"[douyin] 主页资料抓取异常: {exc}")
            yield event.plain_result(f"❌ 抓取出错：{exc}")

    @filter.command("抖音热榜")
    async def douyin_hot(self, event: AstrMessageEvent, num: str = "10"):
        """查看抖音热点榜。"""
        if not self._browser.is_authenticated:
            yield event.plain_result("还没登录抖音，先 /抖音登录 扫码。")
            return
        try:
            limit = max(1, min(int(num or 10), 20))
        except Exception:
            limit = 10
        yield event.plain_result("正在抓取热榜，稍等…")
        try:
            hot = await self._client.fetch_hot_list(limit)
            if not hot:
                yield event.plain_result("热榜抓取失败，可能页面结构变化。")
                return
            lines = [f"🔥 抖音热榜 TOP{len(hot)}:"]
            for i, h in enumerate(hot, 1):
                lines.append(f"{i}. {h['title']}")
            yield event.plain_result("\n".join(lines))
        except Exception as exc:
            logger.exception(f"[douyin] 热榜抓取异常: {exc}")
            yield event.plain_result(f"❌ 热榜抓取出错：{exc}")

    @filter.command("抖音养号")
    async def douyin_nurture_start(self, event: AstrMessageEvent, minutes: str = ""):
        """启动互动养号：模拟真人浏览、点赞、评论、关注、收藏。用法：/抖音养号 [分钟]"""
        if not self._cfg_get("nurture_enabled", True):
            yield event.plain_result("❌ 互动养号已在配置中关闭，先在插件设置里开启 nurture_enabled")
            return
        if not await self._browser.verify_online():
            yield event.plain_result("❌ 登录态不可用，先执行 /抖音登录 扫码")
            return
        if self._nurture.is_running:
            yield event.plain_result("⚠️ 养号已在运行中，先 /抖音养号停止")
            return
        dur = None
        if minutes.strip():
            try:
                dur = max(1, min(240, int(minutes)))
            except Exception:
                dur = None
        ok = await self._nurture.start(dur)
        if not ok:
            yield event.plain_result("❌ 养号启动失败（登录态校验未通过）")
            return
        mins = dur or self._nurture._cfg.duration
        yield event.plain_result(
            f"✅ 养号已启动，计划运行 {mins} 分钟\n"
            f"模式：模拟真人浏览 + 随机点赞/评论/关注/收藏\n"
            f"可用指令：/抖音养号状态 查看进度，/抖音养号停止 提前结束"
        )

    @filter.command("抖音养号停止")
    async def douyin_nurture_stop(self, event: AstrMessageEvent):
        """停止互动养号并输出本次报告。"""
        if not self._nurture.is_running:
            yield event.plain_result("当前没有在运行的养号会话")
            return
        await self._nurture.stop()
        yield event.plain_result(f"🛑 已停止\n\n{self._nurture.report()}")

    @filter.command("抖音养号状态")
    async def douyin_nurture_status(self, event: AstrMessageEvent):
        """查看当前养号会话进度与统计。"""
        if not self._nurture.is_running:
            yield event.plain_result("当前没有在运行的养号会话\n可用：/抖音养号 [分钟] 启动")
            return
        st = self._nurture.status()
        elapsed = int(time.time() - st.get("start_time", time.time()))
        remain = max(0, int(st.get("end_time", time.time()) - time.time()))
        lines = [
            "📊 养号进行中",
            f"⏱ 已运行 {elapsed // 60} 分 {elapsed % 60} 秒，剩余约 {remain // 60} 分",
            f"▶️ 观看视频: {st.get('videos_watched', 0)} 个",
            f"❤️ 点赞: {st.get('likes_given', 0)} 次",
            f"💬 评论: {st.get('comments_posted', 0)} 次",
            f"👤 关注: {st.get('follows_given', 0)} 人",
            f"⭐ 收藏: {st.get('collects_given', 0)} 次",
        ]
        if st.get("captcha_detected"):
            lines.append(f"🧩 验证码拦截: {st['captcha_detected']} 次（已自动冷却）")
        yield event.plain_result("\n".join(lines))

    async def terminate(self):
        """插件卸载时清理。"""
        self._running = False
        # 停止互动养号
        if self._nurture and self._nurture.is_running:
            try:
                await self._nurture.stop()
            except Exception:
                pass
        for t in (self._maintenance_task, self._comment_task):
            if t:
                try:
                    t.cancel()
                except Exception:
                    pass
        try:
            await self._browser.close()
        except Exception:
            pass

    # ================================================================
    #  WUI 控制面板（抖音暗夜风）
    # ================================================================

    WUI_CFG_KEYS = [
        "poll_interval", "reply_enabled", "max_reply_len", "bridge_enabled",
        "auto_start", "video_auto_analyze", "vision_provider",
        "vision_api_key", "vision_base_url", "vision_model",
        # v0.5.0 安全与控制矩阵
        "cookie_auto_refresh", "cookie_refresh_interval",
        "offline_notify", "offline_relogin", "notify_target",
        "image_auto_analyze", "image_auto_convert",
        "whitelist_enabled", "whitelist_sessions",
        "keyword_whitelist_enabled", "keyword_whitelist",
        "quiet_hours_enabled", "quiet_hours_start", "quiet_hours_end",
        "msg_archive",
        "comment_monitor_enabled", "comment_monitor_interval", "comment_monitor_videos",
        # v0.5.3 互动养号
        "nurture_enabled", "nurture_duration",
        "nurture_like_prob", "nurture_comment_prob", "nurture_follow_prob",
        "nurture_collect_prob", "nurture_share_prob",
        "nurture_categories",
        "nurture_max_likes", "nurture_max_comments",
        "nurture_max_follows", "nurture_max_collects",
        # v0.6.0 AI 自动能力 + 保活
        "ai_enabled", "ai_actions", "ai_talk_back",
        "keepalive_enabled", "keepalive_check_interval",
    ]

    def _register_web_apis(self, context):
        apis = [
            (f"/{P}/status", self.api_status, ["GET"], "抖音状态"),
            (f"/{P}/config", self.api_config, ["GET", "POST"], "抖音配置"),
            (f"/{P}/qr", self.api_qr, ["GET"], "抖音扫码登录"),
            (f"/{P}/deps", self.api_deps, ["GET", "POST"], "浏览器依赖检测/安装"),
            (f"/{P}/logout", self.api_logout, ["POST"], "抖音退出登录"),
            (f"/{P}/cookie_login", self.api_cookie_login, ["POST"], "抖音Cookie登录"),
            (f"/{P}/search", self.api_search, ["GET"], "抖音搜索"),
            (f"/{P}/hot", self.api_hot, ["GET"], "抖音热榜"),
            (f"/{P}/video", self.api_video, ["GET"], "视频解析识别"),
            (f"/{P}/comments", self.api_comments, ["GET"], "视频评论"),
            (f"/{P}/download", self.api_download, ["GET"], "视频直链"),
            (f"/{P}/user", self.api_user, ["GET"], "用户资料"),
            (f"/{P}/conversations", self.api_conversations, ["GET"], "私信会话列表"),
            (f"/{P}/messages", self.api_messages, ["GET"], "会话消息记录"),
            # ---- 我的主页（v0.5.12：主页/点赞/收藏/改名/主动行为） ----
            (f"/{P}/me", self.api_me, ["GET"], "我的主页资料"),
            (f"/{P}/me/works", self.api_me_works, ["GET"], "我的作品/点赞/收藏"),
            (f"/{P}/update_profile", self.api_update_profile, ["POST"], "修改昵称/签名"),
            (f"/{P}/activity", self.api_activity, ["GET"], "主动行为记录"),
            # ---- WUI 页面 ----
            (f"/{P}/console", self._serve_console, ["GET"], "抖音控制面板"),
            (f"/{P}/console/style.css", self._serve_console_css, ["GET"], "抖音面板样式"),
            (f"/{P}/console/app.js", self._serve_console_js, ["GET"], "抖音面板脚本"),
            # ---- 远程登录面板（内置浏览器实时画面 + 扫码/Cookie） ----
            (f"/{P}/panel", self._serve_panel, ["GET"], "抖音远程登录面板"),
            (f"/{P}/screenshot", self.api_screenshot, ["GET"], "浏览器实时截图"),
            (f"/{P}/open_login", self.api_open_login, ["GET", "POST"], "打开抖音登录页"),
            (f"/{P}/browser_action", self.api_browser_action, ["POST"], "远程浏览器交互"),
            (f"/{P}/browser_info", self.api_browser_info, ["GET"], "远程浏览器状态"),
            (f"/{P}/grab_cookie", self.api_grab_cookie, ["POST"], "抓取并保存Cookie"),
        ]
        for path, handler, methods, desc in apis:
            try:
                context.register_web_api(path, handler, methods, desc)
            except Exception as e:
                logger.warning(f"注册 WUI API {path} 失败: {e}")

    # ---- 页面服务 ----
    def _console_path(self, name: str = "index.html") -> str:
        return os.path.join(
            os.path.dirname(os.path.abspath(__file__)), "pages", "console", name
        )

    async def _serve_console(self):
        from starlette.responses import Response

        index = self._console_path("index.html")
        if os.path.exists(index):
            with open(index, encoding="utf-8") as f:
                return Response(
                    content=f.read(),
                    media_type="text/html",
                    headers={"Cache-Control": "no-store, max-age=0"},
                )
        return Response(content="console not found", status_code=404)

    async def _serve_console_css(self):
        from starlette.responses import Response

        path = self._console_path("style.css")
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                return Response(
                    content=f.read(),
                    media_type="text/css",
                    headers={"Cache-Control": "no-store, max-age=0"},
                )
        return Response(content="style not found", status_code=404)

    async def _serve_console_js(self):
        from starlette.responses import Response

        path = self._console_path("app.js")
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                return Response(
                    content=f.read(),
                    media_type="application/javascript",
                    headers={"Cache-Control": "no-store, max-age=0"},
                )
        return Response(content="app not found", status_code=404)

    # ---- 状态 ----
    async def _real_auth(self) -> bool:
        """登录态判定（严格版）：浏览器在线时实时校验，否则读文件里是否有非空 sessionid。

        游客 cookie（passport_csrf_token 等）不再视为登录凭证。
        """
        if self._browser.is_started:
            try:
                return await self._browser._check_login_status()
            except Exception:
                pass
        # 浏览器未启动：读 storage_state 文件，只认非空 sessionid
        try:
            state = json.loads(
                Path(os.path.join(self._data_dir, "douyin_storage.json")).read_text(encoding="utf-8")
            )
            for c in state.get("cookies", []) or []:
                if c.get("name") == "sessionid" and c.get("value"):
                    return True
        except Exception:
            pass
        return False

    async def api_status(self):
        st = await self._client.status()
        return json_response({
            "authenticated": await self._real_auth(),
            "listening": self._running,
            "conversations_tracked": st.get("conversations_tracked", 0),
            "browser_started": self._browser.is_started,
            "bridge_enabled": bool(self._cfg_get("bridge_enabled", True)),
            "auto_start": bool(self._cfg_get("auto_start", True)),
            "reply_enabled": bool(self._cfg_get("reply_enabled", True)),
            "video_auto_analyze": bool(self._cfg_get("video_auto_analyze", True)),
            "poll_interval": int(self._cfg_get("poll_interval", 20) or 20),
            "vision": self._vision.describe(),
            "vision_provider": self._vision._provider(),
            "version": "0.5.12",
        })

    # ---- 配置 ----
    async def api_config(self):
        if request.method == "POST":
            payload = await request.json(default={})
            try:
                for k in self.WUI_CFG_KEYS:
                    if k in payload:
                        self._cfg[k] = payload[k]
                save = getattr(self._cfg, "save_config", None)
                if callable(save):
                    save()
                return json_response({"ok": True, "message": "配置已保存，后台已生效"})
            except Exception as exc:
                logger.exception(f"[douyin] WUI 保存配置失败: {exc}")
                return error_response(f"保存失败：{exc}", status_code=500)
        return json_response({
            "poll_interval": int(self._cfg_get("poll_interval", 20) or 20),
            "reply_enabled": bool(self._cfg_get("reply_enabled", True)),
            "max_reply_len": int(self._cfg_get("max_reply_len", 500) or 500),
            "bridge_enabled": bool(self._cfg_get("bridge_enabled", True)),
            "auto_start": bool(self._cfg_get("auto_start", True)),
            "video_auto_analyze": bool(self._cfg_get("video_auto_analyze", True)),
            "vision_provider": str(self._cfg_get("vision_provider", "auto") or "auto"),
            "vision_api_key": str(self._cfg_get("vision_api_key", "") or ""),
            "vision_base_url": str(self._cfg_get("vision_base_url", "") or ""),
            "vision_model": str(self._cfg_get("vision_model", "") or ""),
            # v0.5.0 安全与控制矩阵
            "cookie_auto_refresh": bool(self._cfg_get("cookie_auto_refresh", True)),
            "cookie_refresh_interval": int(self._cfg_get("cookie_refresh_interval", 3600) or 3600),
            "offline_notify": bool(self._cfg_get("offline_notify", True)),
            "offline_relogin": bool(self._cfg_get("offline_relogin", True)),
            "notify_target": str(self._cfg_get("notify_target", "") or ""),
            "image_auto_analyze": bool(self._cfg_get("image_auto_analyze", False)),
            "image_auto_convert": bool(self._cfg_get("image_auto_convert", True)),
            "whitelist_enabled": bool(self._cfg_get("whitelist_enabled", False)),
            "whitelist_sessions": str(self._cfg_get("whitelist_sessions", "") or ""),
            "keyword_whitelist_enabled": bool(self._cfg_get("keyword_whitelist_enabled", False)),
            "keyword_whitelist": str(self._cfg_get("keyword_whitelist", "") or ""),
            "quiet_hours_enabled": bool(self._cfg_get("quiet_hours_enabled", False)),
            "quiet_hours_start": str(self._cfg_get("quiet_hours_start", "23:00") or "23:00"),
            "quiet_hours_end": str(self._cfg_get("quiet_hours_end", "08:00") or "08:00"),
            "msg_archive": bool(self._cfg_get("msg_archive", True)),
            "comment_monitor_enabled": bool(self._cfg_get("comment_monitor_enabled", False)),
            "comment_monitor_interval": int(self._cfg_get("comment_monitor_interval", 600) or 600),
            "comment_monitor_videos": str(self._cfg_get("comment_monitor_videos", "") or ""),
            # v0.5.3 互动养号
            "nurture_enabled": bool(self._cfg_get("nurture_enabled", True)),
            "nurture_duration": int(self._cfg_get("nurture_duration", 30) or 30),
            "nurture_like_prob": float(self._cfg_get("nurture_like_prob", 0.3) or 0.3),
            "nurture_comment_prob": float(self._cfg_get("nurture_comment_prob", 0.1) or 0.1),
            "nurture_follow_prob": float(self._cfg_get("nurture_follow_prob", 0.05) or 0.05),
            "nurture_collect_prob": float(self._cfg_get("nurture_collect_prob", 0.15) or 0.15),
            "nurture_share_prob": float(self._cfg_get("nurture_share_prob", 0.03) or 0.03),
            "nurture_categories": str(self._cfg_get("nurture_categories", "") or ""),
            "nurture_max_likes": int(self._cfg_get("nurture_max_likes", 50) or 50),
            "nurture_max_comments": int(self._cfg_get("nurture_max_comments", 15) or 15),
            "nurture_max_follows": int(self._cfg_get("nurture_max_follows", 8) or 8),
            "nurture_max_collects": int(self._cfg_get("nurture_max_collects", 20) or 20),
            # v0.6.0 AI 自动能力 + 保活
            "ai_enabled": bool(self._cfg_get("ai_enabled", True)),
            "ai_actions": str(self._cfg_get("ai_actions", "view,dm,download") or "view,dm,download"),
            "ai_talk_back": bool(self._cfg_get("ai_talk_back", True)),
            "keepalive_enabled": bool(self._cfg_get("keepalive_enabled", True)),
            "keepalive_check_interval": int(self._cfg_get("keepalive_check_interval", 120) or 120),
        })

    # ---- 扫码登录 ----
    async def api_qr(self):
        """生成登录二维码（不阻塞等待扫码，前端轮询 /status）。"""
        try:
            if await self._real_auth():
                return json_response({
                    "ok": True,
                    "image": "",
                    "tip": "当前已登录，无需扫码",
                    "already": True,
                })
            if not self._browser.is_started:
                await self._browser.start()
            if not self._running:
                asyncio.create_task(self._start_listener())
                await asyncio.sleep(1)
            page = self._browser.page
            await page.goto("https://www.douyin.com", wait_until="domcontentloaded", timeout=25000)
            await asyncio.sleep(2.5)
            for sel in ["text=登录", ".login-button", "[class*='login']",
                        "button:has-text('登录')", "span:has-text('登录')", "a:has-text('登录')"]:
                try:
                    btn = await page.wait_for_selector(sel, timeout=3000)
                    if btn:
                        await btn.click()
                        break
                except Exception:
                    continue
            await asyncio.sleep(1.5)
            qr_path = await self._browser.wait_qr_screenshot(timeout=25)
            if os.path.exists(qr_path):
                import base64 as _b64

                data = _b64.b64encode(Path(qr_path).read_bytes()).decode("ascii")
                asyncio.create_task(self._monitor_login())
                return json_response({
                    "ok": True,
                    "image": data,
                    "tip": "用抖音 App 扫码，成功后自动保存登录态并开始监听",
                })
            return error_response("二维码截图失败，请重试", status_code=500)
        except Exception as exc:
            logger.exception(f"[douyin] WUI 二维码生成异常: {exc}")
            # 细分错误：浏览器启动失败（可能是依赖缺失）
            msg = str(exc)
            err_type = "unknown"
            if "浏览器启动失败" in msg or "playwright" in msg.lower() or "chromium" in msg.lower():
                err_type = "browser_missing"
            elif "二维码" in msg or "qrcode" in msg.lower():
                err_type = "qr_not_found"
            return error_response(
                f"二维码生成失败：{msg}",
                status_code=500,
                extra={"err_type": err_type, "need_browser": err_type == "browser_missing"},
            )

    # ---- 依赖检测 / 自动安装 ----
    async def api_deps(self):
        """GET: 检测浏览器依赖；POST: 触发自动安装（异步）。"""
        import astrbot.api.web as _w

        if _w.request.method == "POST":
            # 后台执行安装，不阻塞请求
            asyncio.create_task(self._install_deps_task())
            return json_response({"ok": True, "message": "依赖安装已启动，可轮询 /deps 查看进度"})
        deps = BrowserManager.check_deps()
        installing = getattr(self, "_deps_installing", False)
        return json_response({
            "ok": deps["ok"],
            "playwright": deps["playwright"],
            "chromium": deps["chromium"],
            "browser_path": deps["browser_path"],
            "detail": deps["detail"],
            "installing": installing,
        })

    async def _install_deps_task(self) -> None:
        """后台安装依赖，完成后自动尝试启动浏览器。"""
        if getattr(self, "_deps_installing", False):
            return
        self._deps_installing = True
        try:
            logger.info("[douyin] 开始自动安装浏览器依赖…")
            result = await BrowserManager.install_deps()
            logger.info(f"[douyin] 依赖安装结果: ok={result['ok']} detail={result['detail']}")
            if result["ok"] and not self._browser.is_started:
                try:
                    await self._browser.start()
                    logger.info("[douyin] 依赖安装完成，浏览器已自动启动")
                except Exception as exc:
                    logger.warning(f"[douyin] 浏览器启动失败: {exc}")
        finally:
            self._deps_installing = False

    async def _monitor_login(self):
        """后台轮询扫码结果，成功后保存登录态并拉起监听。

        强校验：必须通过 verify_online 页面级验证才算真登录，防止游客态误判。
        """
        for _ in range(90):
            await asyncio.sleep(2)
            try:
                if await self._browser._check_login_status():
                    # 页面级强校验，确认不是游客 cookie 误判
                    if await self._browser.verify_online():
                        await self._browser._save_storage_state()
                        logger.info("[douyin] WUI 扫码登录成功，登录态已保存")
                        if not self._running:
                            asyncio.create_task(self._start_listener())
                        return
                    else:
                        logger.warning("[douyin] cookie 存在但页面未确认登录，继续等待扫码")
            except Exception:
                pass

    async def api_logout(self):
        self._running = False
        try:
            state_file = os.path.join(self._data_dir, "douyin_storage.json")
            if os.path.exists(state_file):
                os.remove(state_file)
        except Exception:
            pass
        # 清空浏览器上下文里的所有 cookie，防止残留登录态
        if self._browser.is_started:
            try:
                await self._browser.context.clear_cookies()
            except Exception:
                pass
        self._client.reset_snapshot()
        try:
            await self._browser.close()
        except Exception:
            pass
        return json_response({"ok": True, "message": "已退出登录并停止监听"})

    async def api_cookie_login(self):
        """手动导入 Cookie 登录（绕开抖音 IP 风控验证码）。"""
        try:
            payload = await request.json(default={})
            cookie_str = str(payload.get("cookie", "") or "").strip()
            if not cookie_str:
                return error_response("缺少 cookie 参数", status_code=400)
            ok, msg = await self._browser.apply_cookies(cookie_str)
            if ok:
                if not self._running:
                    asyncio.create_task(self._start_listener())
                return json_response({"ok": True, "message": msg})
            return error_response(msg, status_code=400)
        except Exception as exc:
            logger.exception(f"[douyin] WUI Cookie 登录异常: {exc}")
            return error_response(f"Cookie 登录失败：{exc}", status_code=500)

    # ---- 数据 API ----
    async def _require_login(self):
        if not self._browser.is_authenticated and not self._real_auth():
            return error_response("未登录抖音，请先扫码登录", status_code=401)
        return None

    async def api_search(self):
        err = await self._require_login()
        if err:
            return err
        kw = request.query.get("kw", "").strip()
        if not kw:
            return error_response("缺少 kw 参数", status_code=400)
        try:
            n = max(1, min(int(request.query.get("n", "8") or 8), 15))
        except Exception:
            n = 8
        try:
            results = await self._client.search_videos(kw, n)
            return json_response({"results": results})
        except Exception as exc:
            logger.exception(f"[douyin] WUI 搜索异常: {exc}")
            return error_response(f"搜索出错：{exc}", status_code=500)

    async def api_hot(self):
        err = await self._require_login()
        if err:
            return err
        try:
            n = max(1, min(int(request.query.get("n", "10") or 10), 20))
        except Exception:
            n = 10
        try:
            hot = await self._client.fetch_hot_list(n)
            return json_response({"hot": hot})
        except Exception as exc:
            logger.exception(f"[douyin] WUI 热榜异常: {exc}")
            return error_response(f"热榜出错：{exc}", status_code=500)

    def _resolve_video_url(self) -> Optional[str]:
        url = request.query.get("url", "").strip()
        if not url:
            return None
        return self._extract_video_link(url) or None

    async def api_video(self):
        err = await self._require_login()
        if err:
            return err
        link = self._resolve_video_url()
        if not link:
            return error_response("缺少有效的抖音视频链接", status_code=400)
        try:
            meta = await self._client.extract_video_meta(link)
            if not meta:
                return error_response("视频解析失败，链接可能已失效", status_code=404)
            result = {
                "title": meta.get("title", ""),
                "description": meta.get("description", ""),
                "cover": meta.get("cover", ""),
                "video_url": meta.get("video_url") or link,
            }
            cover = (meta.get("cover") or "").strip()
            if cover:
                cover_path = os.path.join(self._data_dir, "cache", f"wui_cover_{int(time.time())}.jpg")
                if await self._client.download_image(cover, cover_path):
                    vision = await asyncio.to_thread(self._vision_analyze_sync, cover_path, result["title"])
                    if vision:
                        result["vision"] = vision
            return json_response(result)
        except Exception as exc:
            logger.exception(f"[douyin] WUI 视频解析异常: {exc}")
            return error_response(f"解析出错：{exc}", status_code=500)

    def _vision_analyze_sync(self, image_path: str, title: str = "") -> str:
        """同步视觉识别（仅独立模型链路，auto 走主流程时返回空）。"""
        try:
            if self._vision.enabled():
                return self._vision.analyze(image_path, title, 300)
        except Exception as exc:
            logger.warning(f"[douyin] WUI 视觉识别失败: {exc}")
        return ""

    async def api_comments(self):
        err = await self._require_login()
        if err:
            return err
        link = self._resolve_video_url()
        if not link:
            return error_response("缺少有效的抖音视频链接", status_code=400)
        try:
            n = max(1, min(int(request.query.get("n", "8") or 8), 15))
        except Exception:
            n = 8
        try:
            comments = await self._client.fetch_video_comments(link, n)
            return json_response({"comments": comments})
        except Exception as exc:
            logger.exception(f"[douyin] WUI 评论抓取异常: {exc}")
            return error_response(f"评论抓取出错：{exc}", status_code=500)

    async def api_download(self):
        err = await self._require_login()
        if err:
            return err
        link = self._resolve_video_url()
        if not link:
            return error_response("缺少有效的抖音视频链接", status_code=400)
        try:
            info = await self._client.extract_video_download(link)
            if not info:
                return error_response("没解析到直链，视频可能失效", status_code=404)
            return json_response(info)
        except Exception as exc:
            logger.exception(f"[douyin] WUI 直链解析异常: {exc}")
            return error_response(f"解析出错：{exc}", status_code=500)

    async def api_user(self):
        err = await self._require_login()
        if err:
            return err
        url = request.query.get("url", "").strip()
        m = re.search(r"/user/([A-Za-z0-9_\-]+)", url)
        sec_uid = m.group(1) if m else (url if url and "/" not in url else "")
        if not sec_uid:
            return error_response("无法识别的用户链接或 UID", status_code=400)
        try:
            profile = await self._client.fetch_user_profile(sec_uid)
            works = await self._client.fetch_user_works(sec_uid, 9)
            return json_response({"profile": profile or {}, "works": works})
        except Exception as exc:
            logger.exception(f"[douyin] WUI 用户资料异常: {exc}")
            return error_response(f"抓取出错：{exc}", status_code=500)

    async def api_conversations(self):
        """私信会话列表（含最后一条消息预览）。"""
        err = await self._require_login()
        if err:
            return err
        try:
            n = max(1, min(int(request.query.get("n", "10") or 10), 20))
        except Exception:
            n = 10
        try:
            convs = await self._client.fetch_conversations(n)
            return json_response({"conversations": convs, "total": len(convs)})
        except Exception as exc:
            logger.exception(f"[douyin] WUI 会话列表异常: {exc}")
            return error_response(f"会话列表拉取失败：{exc}", status_code=500)

    async def api_messages(self):
        """指定会话的聊天记录。"""
        err = await self._require_login()
        if err:
            return err
        name = request.query.get("name", "").strip()
        if not name:
            return error_response("缺少 name 参数", status_code=400)
        try:
            n = max(1, min(int(request.query.get("n", "30") or 30), 100))
        except Exception:
            n = 30
        try:
            msgs = await self._client.fetch_messages(name, n)
            return json_response({"name": name, "messages": msgs})
        except Exception as exc:
            logger.exception(f"[douyin] WUI 消息记录异常: {exc}")
            return error_response(f"消息拉取失败：{exc}", status_code=500)

    async def api_me(self):
        """我的主页资料（头像/昵称/签名/粉丝/获赞/作品数）。"""
        err = await self._require_login()
        if err:
            return err
        try:
            profile = await self._client.fetch_my_profile()
            if not profile:
                return error_response("拉取我的主页失败（可能未登录或页面结构变了）", status_code=500)
            return json_response({"profile": profile})
        except Exception as exc:
            logger.exception(f"[douyin] WUI 我的主页异常: {exc}")
            return error_response(f"抓取出错：{exc}", status_code=500)

    async def api_me_works(self):
        """我的作品/点赞/收藏列表。?tab=post|like|favorite"""
        err = await self._require_login()
        if err:
            return err
        tab = request.query.get("tab", "post").strip() or "post"
        if tab not in ("post", "like", "favorite"):
            return error_response("tab 仅支持 post/like/favorite", status_code=400)
        try:
            n = max(1, min(int(request.query.get("n", "12") or 12), 30))
        except Exception:
            n = 12
        try:
            sec_uid = await self._client.fetch_my_sec_uid()
            if not sec_uid:
                return error_response("无法定位自己的主页", status_code=500)
            works = await self._client.fetch_user_works_tab(sec_uid, tab, n)
            return json_response({"tab": tab, "works": works, "total": len(works)})
        except Exception as exc:
            logger.exception(f"[douyin] WUI 我的{tab}异常: {exc}")
            return error_response(f"抓取出错：{exc}", status_code=500)

    async def api_update_profile(self):
        """修改昵称。POST {nickname: 新昵称}"""
        err = await self._require_login()
        if err:
            return err
        try:
            body = await request.json()
        except Exception:
            body = {}
        nickname = (body.get("nickname") or "").strip()
        if not nickname:
            return error_response("缺少 nickname 参数", status_code=400)
        try:
            ok, msg = await self._client.update_my_nickname(nickname)
            return json_response({"ok": ok, "message": msg})
        except Exception as exc:
            logger.exception(f"[douyin] WUI 改名异常: {exc}")
            return error_response(f"改名失败：{exc}", status_code=500)

    async def api_activity(self):
        """主动行为记录（互动养号历史 + 当前会话状态）。"""
        try:
            st = self._nurture.status() if self._nurture else {}
            return json_response({"activity": st})
        except Exception as exc:
            logger.exception(f"[douyin] WUI 行为记录异常: {exc}")
            return error_response(f"读取失败：{exc}", status_code=500)

    # ================================================================
    #  远程登录面板（内置浏览器实时画面 + 扫码/Cookie 双通道）
    # ================================================================

    async def _serve_panel(self):
        """远程登录面板页面：手机/电脑浏览器打开，实时看服务器浏览器画面。"""
        from starlette.responses import Response

        path = os.path.join(
            os.path.dirname(os.path.abspath(__file__)), "pages", "panel.html"
        )
        if os.path.exists(path):
            with open(path, encoding="utf-8") as f:
                return Response(
                    content=f.read(),
                    media_type="text/html",
                    headers={"Cache-Control": "no-store, max-age=0"},
                )
        return Response(content="panel not found", status_code=404)

    async def api_screenshot(self):
        """浏览器实时截图。

        默认返回 JPEG base64 JSON（WUI bridge 通道用）；
        ?raw=1 时直接返回 image/jpeg 二进制流（img src 直连用）。
        """
        try:
            if not self._browser.is_started:
                if request.query.get("raw"):
                    from starlette.responses import Response

                    return Response(content=b"", media_type="image/jpeg")
                return json_response({"ok": False, "image": "", "tip": "浏览器未启动"})
            page = self._browser.active_page
            buf = await page.screenshot(type="jpeg", quality=72)
            if request.query.get("raw"):
                from starlette.responses import Response

                return Response(
                    content=buf,
                    media_type="image/jpeg",
                    headers={"Cache-Control": "no-store, max-age=0"},
                )
            import base64 as _b64

            data = _b64.b64encode(buf).decode("ascii")
            return json_response({"ok": True, "image": data, "ts": int(time.time())})
        except Exception as exc:
            logger.warning(f"[douyin] 远程面板截图失败: {exc}")
            return error_response(f"截图失败：{exc}", status_code=500)

    async def api_open_login(self):
        """打开抖音登录页（供远程面板手动过验证/扫码）。"""
        try:
            if not self._browser.is_started:
                await self._browser.start()
            if not self._running:
                asyncio.create_task(self._start_listener())
                await asyncio.sleep(1)
            page = self._browser.page
            await page.goto("https://www.douyin.com", wait_until="domcontentloaded", timeout=25000)
            await asyncio.sleep(2.5)
            for sel in ["text=登录", ".login-button", "[class*='login']",
                        "button:has-text('登录')", "span:has-text('登录')", "a:has-text('登录')"]:
                try:
                    btn = await page.wait_for_selector(sel, timeout=3000)
                    if btn:
                        await btn.click()
                        break
                except Exception:
                    continue
            await asyncio.sleep(1.5)
            # 尝试切到扫码登录标签
            for sel in ["text=扫码登录", "text=扫一扫登录", "div:has-text('扫码登录')"]:
                try:
                    tab = await page.wait_for_selector(sel, timeout=2500)
                    if tab:
                        await tab.click()
                        break
                except Exception:
                    continue
            await asyncio.sleep(1)
            return json_response({"ok": True, "message": "已打开抖音登录页"})
        except Exception as exc:
            logger.exception(f"[douyin] 远程面板打开登录页异常: {exc}")
            return error_response(f"打开登录页失败：{exc}", status_code=500)

    async def api_browser_action(self):
        """远程浏览器交互：点击/拖动/滚动/输入/按键/刷新。

        body: {
          "type": "click" | "drag" | "move" | "scroll" | "type" | "key" | "reload",
          "x": float, "y": float,          // click/move/type
          "x1": float, "y1": float,        // drag 起点
          "x2": float, "y2": float,        // drag 终点
          "dx": float, "dy": float,        // scroll
          "text": str,                     // type
          "key": str,                      // key: Enter/Tab/Escape...
          "steps": int                     // drag 步数（默认 12）
        }
        """
        try:
            if not self._browser.is_started:
                return json_response({"ok": False, "message": "浏览器未启动，请先打开登录页"})
            payload = await request.json(default={})
            act = str(payload.get("type") or "").lower()
            page = self._browser.page
            extra = {}
            if act == "click":
                diag = await self._browser.mouse_click(float(payload.get("x", 0)), float(payload.get("y", 0)))
                extra = {"diag": diag}
            elif act == "drag":
                await self._browser.mouse_drag(
                    float(payload.get("x1", 0)), float(payload.get("y1", 0)),
                    float(payload.get("x2", 0)), float(payload.get("y2", 0)),
                    int(payload.get("steps", 12) or 12),
                )
            elif act == "move":
                await self._browser.mouse_move(float(payload.get("x", 0)), float(payload.get("y", 0)))
            elif act == "scroll":
                await self._browser.scroll_page(
                    float(payload.get("dx", 0) or 0), float(payload.get("dy", 300) or 300)
                )
            elif act == "type":
                text = str(payload.get("text") or "")
                idx = payload.get("index")
                if idx is not None and str(idx) != "":
                    # 优先走「输入框索引直输」——跨域 iframe 验证码也能输
                    typed = await self._browser.type_into(int(idx), text)
                    extra = {"typed": typed}
                else:
                    # 兜底：按画面坐标输入
                    await self._browser.type_text(
                        float(payload.get("x", 0)), float(payload.get("y", 0)), text
                    )
            elif act == "find_inputs":
                inputs = await self._browser.find_inputs()
                extra = {"inputs": inputs, "count": len(inputs)}
            elif act == "focus_input":
                idx = int(payload.get("index", 0) or 0)
                res = await self._browser.focus_input(idx)
                extra = {"focus": res}
            elif act == "key":
                await self._browser.press_key(str(payload.get("key") or "Enter"))
            elif act == "reload":
                await self._browser.reload_page()
            elif act == "nav":
                url = str(payload.get("url") or "").strip()
                if not url:
                    return error_response("缺少 url 参数", status_code=400)
                if not url.startswith(("http://", "https://")):
                    url = "https://" + url
                await self._browser.navigate(url)
            elif act == "back":
                await self._browser.go_back()
            elif act == "forward":
                await self._browser.go_forward()
            elif act == "home":
                await self._browser.navigate("https://www.douyin.com")
            else:
                return error_response(f"未知动作类型：{act}", status_code=400)
            return json_response({"ok": True, "message": f"动作 {act} 已执行", **extra})
        except Exception as exc:
            logger.warning(f"[douyin] 浏览器交互失败: {exc}")
            return error_response(f"交互失败：{exc}", status_code=500)

    async def api_browser_info(self):
        """远程浏览器状态：当前 URL、标题、登录态、cookie 概览。"""
        try:
            if not self._browser.is_started:
                return json_response({
                    "ok": True,
                    "started": False,
                    "url": "",
                    "title": "",
                    "authenticated": await self._real_auth(),
                    "cookie_count": 0,
                })
            url = await self._browser.current_url()
            title = await self._browser.page_title()
            auth = await self._browser._check_login_status()
            try:
                cookies = await self._browser.context.cookies()
                ccount = len(cookies)
            except Exception:
                ccount = 0
            return json_response({
                "ok": True,
                "started": True,
                "url": url,
                "title": title,
                "authenticated": auth,
                "cookie_count": ccount,
            })
        except Exception as exc:
            logger.warning(f"[douyin] 浏览器状态获取失败: {exc}")
            return error_response(f"获取浏览器状态失败：{exc}", status_code=500)

    async def api_grab_cookie(self):
        """抓取当前浏览器全部 cookie 并保存登录态（登录后自动调用的兜底通道）。"""
        try:
            if not self._browser.is_started:
                return error_response("浏览器未启动，请先打开抖音登录页", status_code=400)
            dump = await self._browser.dump_cookies()
            if not dump.get("ok"):
                return error_response(dump.get("error") or "Cookie 抓取失败", status_code=500)
            if not dump.get("sessionid"):
                return json_response({
                    "ok": False,
                    "message": "当前浏览器没有有效 sessionid，可能还没登录成功",
                    "count": dump.get("count", 0),
                })
            await self._browser._save_storage_state()
            if not self._running:
                asyncio.create_task(self._start_listener())
            return json_response({
                "ok": True,
                "message": f"已抓取 {dump.get('count', 0)} 条 Cookie 并保存登录态",
                "count": dump.get("count", 0),
            })
        except Exception as exc:
            logger.exception(f"[douyin] Cookie 抓取异常: {exc}")
            return error_response(f"Cookie 抓取失败：{exc}", status_code=500)



    # ================================================================
    #  LLM 工具（AI 自动调用抖音：查询/私信/下载）
    # ================================================================
    def _dy_ai_state(self) -> dict:
        if not hasattr(self, "_ai_ops_dy"):
            self._ai_ops_dy = {"count": 0, "last": "", "last_ts": 0.0}
        return self._ai_ops_dy

    async def _dy_ai_gate(self, action: str) -> Optional[str]:
        if not self._cfg_get("ai_enabled", True):
            return "AI 自动操作未开启（ai_enabled=false），需要在设置里打开我才能代操作抖音。"
        allowed = str(self._cfg_get("ai_actions", "view,dm,download") or "")
        allow_list = [a.strip().lower() for a in allowed.replace("，", ",").split(",") if a.strip()]
        if action not in allow_list:
            return f"动作 {action} 不在 AI 允许列表（当前允许：{', '.join(allow_list) or '无'}）。"
        return None

    def _dy_ai_track(self, action: str, ok: bool) -> None:
        st = self._dy_ai_state()
        st["count"] = int(st.get("count") or 0) + 1
        st["last"] = f"{action}:{'成功' if ok else '失败'}"
        st["last_ts"] = time.time()

    async def _dy_ai_login_check(self) -> Optional[str]:
        if not self._browser.is_started:
            return "抖音浏览器还没启动，请先在抖音面板登录（/抖音登录 或面板扫码）。"
        if not self._browser.is_authenticated and not await self._real_auth():
            return "抖音还没登录，需要先扫码登录我才能操作。"
        return None

    async def _dy_ai_serialize(self) -> None:
        if not hasattr(self, "_ai_lock_dy"):
            self._ai_lock_dy = asyncio.Lock()
        async with self._ai_lock_dy:
            st = self._dy_ai_state()
            now = time.time()
            last = st.get("last_ts") or 0
            if last and now - last < 1.2:
                await asyncio.sleep(min(1.2, max(0.3, 1.2 - (now - last))))

    @filter.llm_tool(name="dy_account_status")
    async def dy_account_status(self, event: AstrMessageEvent):
        """查询抖音账号与插件运行状态（登录/浏览器/监听/养号/AI 统计）。

        当用户问抖音机器人还活着吗/登录状态/自动回复是否开启时调用，只读无副作用。

        Returns:
            运行状态文本。
        """
        browser_on = bool(getattr(self._browser, "is_started", False))
        auth = False
        try:
            auth = bool(getattr(self._browser, "is_authenticated", False)) or await self._real_auth()
        except Exception:
            pass
        st = self._dy_ai_state()
        lines = [
            f"浏览器：{'运行中' if browser_on else '未启动'}",
            f"登录状态：{'已登录' if auth else '未登录'}",
            f"AI 累计操作：{st.get('count') or 0} 次",
        ]
        if st.get("last"):
            lines.append(f"最近一次：{st['last']}")
        lines.append(f"私信自动回复：{'开' if self._cfg_get('reply_enabled', True) else '关'}")
        lines.append(f"AI 自动操作开关：{'开' if self._cfg_get('ai_enabled', True) else '关'} | 保活：{'开' if self._cfg_get('keepalive_enabled', True) else '关'}")
        return "\n".join(lines)

    @filter.llm_tool(name="dy_search_videos")
    async def dy_search_videos(self, event: AstrMessageEvent, keyword: str = "", num: str = "6"):
        """在抖音搜索视频并返回结果（标题/作者/点赞/链接）。

        当用户想在抖音搜视频/找内容/看某个话题的视频时调用。

        Args:
            keyword (string): 搜索关键词
            num (string): 返回条数，默认 6，最多 15

        Returns:
            视频列表文本。
        """
        kw = (keyword or "").strip()
        if not kw:
            return "缺少搜索关键词。"
        gate = await self._dy_ai_gate("view")
        if gate:
            return gate
        err = await self._dy_ai_login_check()
        if err:
            return err
        await self._dy_ai_serialize()
        try:
            n = max(1, min(int(num or 6), 15))
        except Exception:
            n = 6
        try:
            results = await self._client.search_videos(kw, n)
            self._dy_ai_track("search", True)
            if not results:
                return f"没有搜到和「{kw}」相关的抖音视频。"
            lines = [f"「{kw}」搜索结果 {len(results)} 条："]
            for i, v in enumerate(results[:n], 1):
                title = (v.get("title") or v.get("desc") or "(无标题)").strip()[:60]
                author = v.get("author") or v.get("user") or "?"
                likes = v.get("likes") or v.get("like_count") or ""
                url = v.get("url") or v.get("link") or ""
                lines.append(f"{i}. {title} | 作者:{author} | 赞:{likes} | {url}")
            return "\n".join(lines)[:1500]
        except Exception as exc:
            self._dy_ai_track("search", False)
            return f"搜索失败：{exc}"

    @filter.llm_tool(name="dy_video_info")
    async def dy_video_info(self, event: AstrMessageEvent, url: str = ""):
        """查看抖音视频信息（标题/描述/封面/作者）。

        当用户给抖音链接让看看是什么视频/讲了什么时调用。

        Args:
            url (string): 抖音视频链接（支持分享口令/短链/完整链接）

        Returns:
            视频标题、描述、封面链接。
        """
        link = self._extract_video_link((url or "").strip()) or (url or "").strip()
        if not link:
            return "缺少视频链接 url。"
        gate = await self._dy_ai_gate("view")
        if gate:
            return gate
        err = await self._dy_ai_login_check()
        if err:
            return err
        await self._dy_ai_serialize()
        try:
            meta = await self._client.extract_video_meta(link)
            self._dy_ai_track("view", True)
            if not meta:
                return "视频信息解析失败：链接可能无效或页面未加载。"
            lines = [f"标题：{(meta.get('title') or '(无标题)').strip()[:80]}"]
            if meta.get("description"):
                lines.append("描述：" + meta["description"][:200])
            if meta.get("cover"):
                lines.append(f"封面：{meta['cover']}")
            return "\n".join(lines)
        except Exception as exc:
            self._dy_ai_track("view", False)
            return f"解析失败：{exc}"

    @filter.llm_tool(name="dy_video_comments")
    async def dy_video_comments(self, event: AstrMessageEvent, url: str = "", num: str = "8"):
        """查看抖音视频的热门评论。

        当用户想看某个视频的评论/大家在说什么时调用。

        Args:
            url (string): 抖音视频链接
            num (string): 返回评论条数，默认 8，最多 15

        Returns:
            评论列表文本。
        """
        link = self._extract_video_link((url or "").strip()) or (url or "").strip()
        if not link:
            return "缺少视频链接 url。"
        gate = await self._dy_ai_gate("view")
        if gate:
            return gate
        err = await self._dy_ai_login_check()
        if err:
            return err
        await self._dy_ai_serialize()
        try:
            n = max(1, min(int(num or 8), 15))
        except Exception:
            n = 8
        try:
            comments = await self._client.fetch_video_comments(link, n)
            self._dy_ai_track("view", True)
            if not comments:
                return "这个视频没有抓到评论。"
            lines = [f"抓到 {len(comments)} 条评论："]
            for i, c in enumerate(comments[:n], 1):
                content = c.get("content") if isinstance(c, dict) else str(c)
                lines.append(f"{i}. {content}")
            return "\n".join(lines)[:1500]
        except Exception as exc:
            self._dy_ai_track("view", False)
            return f"获取评论失败：{exc}"
    @filter.llm_tool(name="dy_hot_list")
    async def dy_hot_list(self, event: AstrMessageEvent, num: str = "10"):
        """查看抖音热点榜（当前热搜视频/话题）。

        当用户问抖音现在什么火/热榜/热搜时调用。

        Args:
            num (string): 返回条数，默认 10，最多 20

        Returns:
            热榜列表文本。
        """
        gate = await self._dy_ai_gate("view")
        if gate:
            return gate
        err = await self._dy_ai_login_check()
        if err:
            return err
        await self._dy_ai_serialize()
        try:
            n = max(1, min(int(num or 10), 20))
        except Exception:
            n = 10
        try:
            items = await self._client.fetch_hot_list(n)
            self._dy_ai_track("view", True)
            if not items:
                return "热榜抓取失败或为空。"
            lines = [f"抖音热点榜（前 {len(items)}）："]
            for i, it in enumerate(items[:n], 1):
                title = (it.get("title") or it.get("name") or str(it))[:60]
                hot = it.get("hot") or it.get("value") or ""
                lines.append(f"{i}. {title} {hot}")
            return "\n".join(lines)[:1500]
        except Exception as exc:
            self._dy_ai_track("view", False)
            return f"热榜获取失败：{exc}"

    @filter.llm_tool(name="dy_video_download_url")
    async def dy_video_download_url(self, event: AstrMessageEvent, url: str = ""):
        """获取抖音视频的无水印下载直链。

        当用户想下载某个抖音视频/要无水印链接时调用。

        Args:
            url (string): 抖音视频链接

        Returns:
            视频标题 + 无水印直链 + 封面。
        """
        link = self._extract_video_link((url or "").strip()) or (url or "").strip()
        if not link:
            return "缺少视频链接 url。"
        gate = await self._dy_ai_gate("download")
        if gate:
            return gate
        err = await self._dy_ai_login_check()
        if err:
            return err
        await self._dy_ai_serialize()
        try:
            info = await self._client.extract_video_download(link)
            self._dy_ai_track("download", True)
            if not info:
                return "没有解析到直链，可能视频已失效或需要先播放。"
            lines = [f"🎬 {(info.get('title') or '抖音视频')[:60]}"]
            if info.get("play_url"):
                lines.append(f"无水印直链：{info['play_url']}")
            if info.get("cover"):
                lines.append(f"封面：{info['cover']}")
            return "\n".join(lines)
        except Exception as exc:
            self._dy_ai_track("download", False)
            return f"解析直链失败：{exc}"

    @filter.llm_tool(name="dy_current_peer")
    async def dy_current_peer(self, event: AstrMessageEvent):
        """查看当前抖音私信会话的对象（是谁/主页链接）。

        当用户问现在私信聊着谁/对方是谁时调用。

        Returns:
            当前私信对象昵称与主页链接；无会话则提示。
        """
        gate = await self._dy_ai_gate("dm")
        if gate:
            return gate
        err = await self._dy_ai_login_check()
        if err:
            return err
        await self._dy_ai_serialize()
        try:
            peer = await self._client.get_current_peer()
            self._dy_ai_track("dm", True)
            if not peer:
                return "当前没有打开的抖音私信会话，请先在面板/网页打开一个会话。"
            name = peer.get("name") or "未知"
            sec_uid = peer.get("sec_uid") or ""
            return f"当前私信对象：{name}" + (f"\n主页：https://www.douyin.com/user/{sec_uid}" if sec_uid else "")
        except Exception as exc:
            self._dy_ai_track("dm", False)
            return f"获取当前会话失败：{exc}"

    @filter.llm_tool(name="dy_conversations")
    async def dy_conversations(self, event: AstrMessageEvent, num: str = "10"):
        """查看抖音私信会话列表（谁发来过消息/最后一条预览）。

        当用户问抖音私信有哪些人/谁给我发消息时调用，只读。

        Args:
            num (string): 返回会话数，默认 10，最多 20

        Returns:
            会话列表文本。
        """
        gate = await self._dy_ai_gate("dm")
        if gate:
            return gate
        err = await self._dy_ai_login_check()
        if err:
            return err
        await self._dy_ai_serialize()
        try:
            n = max(1, min(int(num or 10), 20))
        except Exception:
            n = 10
        try:
            convs = await self._client.fetch_conversations(n)
            self._dy_ai_track("dm", True)
            if not convs:
                return "没有私信会话（可能页面未加载）。"
            lines = [f"抖音私信会话（{len(convs)} 个）："]
            for i, c in enumerate(convs[:n], 1):
                name = c.get("name") or c.get("nickname") or "?"
                preview = (c.get("preview") or c.get("last_message") or c.get("last_msg") or "")[:40]
                lines.append(f"{i}. {name}：{preview}")
            return "\n".join(lines)[:1500]
        except Exception as exc:
            self._dy_ai_track("dm", False)
            return f"获取会话列表失败：{exc}"

    @filter.llm_tool(name="dy_messages")
    async def dy_messages(self, event: AstrMessageEvent, conv: str = "", num: str = "20"):
        """查看某个抖音私信会话的聊天记录（只读）。

        当用户问和某人聊过什么/私信内容时调用。conv 传会话名（昵称）。

        Args:
            conv (string): 会话名称（对方昵称），不传则读当前打开的会话
            num (string): 返回消息条数，默认 20，最多 50

        Returns:
            聊天记录文本（谁说的：内容）。
        """
        gate = await self._dy_ai_gate("dm")
        if gate:
            return gate
        err = await self._dy_ai_login_check()
        if err:
            return err
        await self._dy_ai_serialize()
        try:
            n = max(1, min(int(num or 20), 50))
        except Exception:
            n = 20
        try:
            msgs = await self._client.fetch_messages((conv or "").strip(), n)
            self._dy_ai_track("dm", True)
            if not msgs:
                return f"会话「{conv or '当前'}」没有抓到消息。"
            lines = [f"会话「{conv or '当前'}」最近 {len(msgs)} 条："]
            for m in msgs[-n:]:
                who = m.get("sender") or m.get("role") or m.get("from") or "?"
                content = (m.get("content") or m.get("text") or str(m))[:100]
                lines.append(f"{who}：{content}")
            return "\n".join(lines)[:1800]
        except Exception as exc:
            self._dy_ai_track("dm", False)
            return f"获取消息失败：{exc}"
    @filter.llm_tool(name="dy_send_message")
    async def dy_send_message(self, event: AstrMessageEvent, text: str = ""):
        """给当前抖音私信会话的对方发送一条消息（AI 代发私信）。

        当用户明确要求"给抖音某人发消息/回复他/私信他"时调用。只能发给当前打开着的私信会话对象，内容以用户指定为准，不要自行编造内容。

        Args:
            text (string): 要发送的消息内容

        Returns:
            发送结果文本。
        """
        content = (text or "").strip()
        if not content:
            return "缺少要发送的消息内容 text。"
        gate = await self._dy_ai_gate("dm")
        if gate:
            return gate
        err = await self._dy_ai_login_check()
        if err:
            return err
        await self._dy_ai_serialize()
        try:
            ok = await self._client.send_message(content)
            self._dy_ai_track("send", ok)
            return "私信发送成功。" if ok else "发送失败：可能当前没有打开的私信会话或页面变化，请先打开对方的私信窗口。"
        except Exception as exc:
            self._dy_ai_track("send", False)
            return f"发送失败：{exc}"
