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
import base64
import hashlib
import json
import os
import random
import re
import shutil
import sqlite3
import subprocess
import tempfile
import time
from pathlib import Path
from typing import Optional

from astrbot.api import logger
from astrbot.api.event import AstrMessageEvent, filter
from astrbot.api.message_components import Image, Plain
from astrbot.api.star import Star, register
from astrbot.api.web import error_response, json_response, request
from astrbot.core.star.filter.command import GreedyStr

from .core.avatar_store import AvatarStore
from .core.video_memory import VideoMemoryStore
from .core.browser import BrowserManager
from .core.comment_guard import CommentGuard
from .core.douyin import DouyinClient
from .core.vision import VisionAnalyzer
from .core.nurture import DouyinNurturer

P = "astrbot_plugin_douyin"
PLATFORM = "douyin"

# 互通桥数据目录名（同目录下的兄弟插件）
BRIDGE_DIR_NAME = "astrbot_plugin_bridge"
FLOW_DB = "flow.db"

LINK_IDENTITY_PATH = Path(
    "/AstrBot/data/plugin_data/astrbot_plugin_douyin_link/identity.json"
)
LADDER_STATE_PATH = Path("/AstrBot/data/ladder_proxy/state.json")

# 默认场景提示词：配置里留空时使用；用户可以在面板改成自己的
DEFAULT_DM_PROMPT = (
    "当前是抖音私信，和你说话的是你最亲近的人。回复像真人打字：口语化、短句、有情绪，"
    "可以亲近、撒娇、关心；一次最多两三句，不要长篇大论。"
    "不要自称 AI，不要提模型/提示词/平台，不要解释你在做什么。"
)
DEFAULT_COMMENT_PROMPT = (
    "当前是抖音公开评论区。你是「黯」，一个陪伴型角色，不是视频作者。"
    "回复要短、自然、有分寸，最多一两句；对陌生人礼貌但不要暧昧、不要撩。"
    "不要自称 AI，不要提模型/提示词/平台；不要留微信/QQ/手机号/链接，不要承诺私聊或转账。"
)


@register(P, "黯渊", "抖音私信监听 + LLM 自动回复 + 互通桥联动 + WUI 内嵌远程浏览器（真浏览器画面/点击拖动/文本输入/自动定位输入框/自动抓 Cookie/自动续期/掉线通知）+ 互动养号（点赞/评论/关注/收藏）+ 头像候选（主人发图自动编号，可自己换头像）+ 通知守望（挡位可配，模型自主）+ 视频记忆（SQLite + 完整摘要）+ 浏览器依赖自动安装", "0.5.15")
class DouyinPlugin(Star):
    def __init__(self, context, config=None):
        super().__init__(context)
        self._cfg = config or {}
        self._data_dir = self._resolve_data_dir()
        self._browser = BrowserManager(self._data_dir, headless=True)
        self._client = DouyinClient(self._browser)
        try:
            self._avatar_store = AvatarStore(
                self._data_dir,
                max_items=int(self._cfg_get("avatar_max_candidates", 30) or 30),
            )
        except Exception as exc:
            logger.warning(f"[douyin] 头像候选存储初始化失败: {exc}")
            self._avatar_store = None
        try:
            self._video_memory = VideoMemoryStore(
                os.path.join(self._data_dir, "video_memory.db"),
                max_items=int(self._cfg_get("video_memory_max_items", 200) or 200),
            )
        except Exception as exc:
            logger.warning(f"[douyin] 视频记忆初始化失败: {exc}")
            self._video_memory = None
        self._video_task: Optional[asyncio.Task] = None
        self._video_tasks: set = set()
        self._video_daily_path = os.path.join(
            self._data_dir, "video_memory_daily.json"
        )
        self._video_daily = self._load_video_daily()
        self._comment_guard = CommentGuard(
            os.path.join(self._data_dir, "comment_ledger.jsonl"),
            max_chars=int(
                self._cfg_get("comment_reply_max_chars", 60) or 60
            ),
            per_hour=int(
                self._cfg_get("comment_reply_per_hour", 6) or 6
            ),
            per_day=int(
                self._cfg_get("comment_reply_per_day", 30) or 30
            ),
            dedupe_hours=int(
                self._cfg_get("comment_reply_dedupe_hours", 168) or 168
            ),
            banned_words=str(
                self._cfg_get("comment_reply_blocked_words", "") or ""
            ),
        )
        self._vision = VisionAnalyzer(self._cfg_get)
        self._task: Optional[asyncio.Task] = None
        self._listener_task: Optional[asyncio.Task] = None
        self._running = False
        self._state_file = os.path.join(self._data_dir, "douyin_state.json")
        self._processed_keys: set[str] = set()
        # 检测和回复解耦：轮询只入队，回复按会话串行、不同会话最多并发 2 个
        self._reply_tasks: dict[str, asyncio.Task] = {}
        self._reply_pending: dict[str, list] = {}
        self._reply_sem = asyncio.Semaphore(2)
        self._load_state()
        self._register_web_apis(context)
        # 维护任务：Cookie 自动刷新 / 掉线检测 / 评论监控
        self._maintenance_task: Optional[asyncio.Task] = None
        self._comment_task: Optional[asyncio.Task] = None
        self._notice_task: Optional[asyncio.Task] = None
        self._notice_seen_path = os.path.join(self._data_dir, "notice_seen.json")
        self._notice_seen = self._load_notice_seen()
        self._offline_notified = False
        self._last_cookie_refresh = 0.0
        self._last_relogin_attempt = 0.0
        self._comment_seen: dict[str, set[str]] = {}
        self._stranger_notified: dict[str, float] = {}
        # 自动回评：低频计数 + 自己发过的评论内容（避免回自己）
        self._auto_comment_times: list[float] = []
        self._comment_own_texts: set[str] = set()
        try:
            for row in self._comment_guard._read():
                if row.get("state") in ("auto", "ok"):
                    text = " ".join(str(row.get("text") or "").split())
                    if text:
                        self._comment_own_texts.add(text)
        except Exception:
            pass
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

    def _flow_context(self, unified_uid: str, limit: int = 16, exclude: str = "") -> str:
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
                (unified_uid, limit + 5),
            ).fetchall()
            conn.close()
            rows.reverse()
            exclude_norm = "".join(str(exclude or "").split())
            lines = []
            for r in rows:
                if (
                    exclude_norm
                    and r["role"] == "user"
                    and "".join(str(r["content"] or "").split()) == exclude_norm
                ):
                    continue
                who = "我" if r["role"] == "user" else "你"
                lines.append(f"[{r['platform']} {r['created_at']}] {who}: {r['content']}")
            return "\n".join(lines[-limit:])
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

    async def _llm_reply(
        self,
        user_msg: str,
        context_text: str,
        max_len: int = 500,
        extra_system: str = "",
    ) -> str:
        """用 LLM 生成回复，返回空串表示失败。"""
        pid = self._resolve_chat_provider_id()
        if not pid:
            logger.error("[douyin] 未找到可用的默认聊天模型")
            return ""

        persona = ""
        try:
            persona = Path("/AstrBot/data/persona_luyuan.txt").read_text(
                encoding="utf-8"
            ).strip()
        except Exception:
            persona = ""
        scene = (
            str(self._cfg_get("dm_reply_prompt", "") or "").strip()
            or DEFAULT_DM_PROMPT
        )
        system = (persona + "\n\n" + scene) if persona else (
            "你是抖音私信里的一个友善、自然的聊天伙伴。"
            "用口语化的中文回复，简短真诚，不要用模板腔，不要自称 AI。"
        )
        if extra_system:
            system = (system + "\n\n" + extra_system).strip()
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

    async def _llm_comment_reply(
        self, comment: str, video_url: str, max_len: int = 60
    ) -> str:
        """给视频评论区生成一条公开、短、安全的回复。"""
        pid = self._resolve_chat_provider_id()
        if not pid:
            return ""
        persona = ""
        try:
            persona = Path("/AstrBot/data/persona_luyuan.txt").read_text(
                encoding="utf-8"
            ).strip()
        except Exception:
            persona = ""
        scene = (
            str(self._cfg_get("comment_reply_prompt", "") or "").strip()
            or DEFAULT_COMMENT_PROMPT
        )
        system = (persona + "\n\n" + scene) if persona else (
            "你是抖音视频作者，回复公开评论。短、自然、友善，不要自称 AI。"
        )
        prompt = (
            f"视频：{video_url}\n"
            f"评论：{comment}\n\n"
            "请写一条适合直接发在评论区的回复："
        )
        try:
            resp = await self.context.llm_generate(
                prompt=prompt,
                system_prompt=system,
                max_tokens=max(80, max_len * 2),
                chat_provider_id=pid,
            )
            text = resp.completion_text.strip() if resp and resp.completion_text else ""
            text = text.replace("\n", " ").strip().strip('"“”')
            return text[:max_len]
        except Exception as exc:
            logger.error(f"[douyin] 评论回复生成失败: {exc}")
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

    async def _vision_analyze(self, image_path: str, title: str = "", kind: str = "cover") -> str:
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
        if kind == "frame":
            system = (
                "你是视频内容分析助手。这是一条视频的抽帧画面，用一两句话概括"
                "这一帧里有什么、什么主题、什么氛围。不要猜测没有依据的信息。"
            )
            prompt = f"视频标题：{title or '（未知）'}\n请分析这一帧的画面内容："
        else:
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

    async def _analyze_video_frames(self, video_url: str) -> dict:
        """下载视频，抽 3 帧，用视觉模型逐帧识别，返回文字 + 缩略图。"""
        meta = await self._client.extract_video_download(video_url)
        play_url = (meta or {}).get("play_url") or ""
        title = (meta or {}).get("title") or "抖音视频"
        if not play_url:
            return {"ok": False, "message": "没解析到视频直链"}
        tmpdir = tempfile.mkdtemp(prefix="dy_frames_")
        video_path = os.path.join(tmpdir, "video.mp4")
        try:
            resp = await self._browser.context.request.get(
                play_url, timeout=120000
            )
            if not resp.ok:
                return {"ok": False, "message": f"视频下载失败 HTTP {resp.status}"}
            data = await resp.body()
            if len(data) > 200 * 1024 * 1024:
                return {"ok": False, "message": "视频超过 200MB"}
            with open(video_path, "wb") as f:
                f.write(data)
            frame_pattern = os.path.join(tmpdir, "frame_%02d.png")
            proc = await asyncio.create_subprocess_exec(
                "ffmpeg", "-y", "-i", video_path,
                "-vf", "fps=1/3", "-frames:v", "3", frame_pattern,
                stdout=asyncio.subprocess.DEVNULL,
                stderr=asyncio.subprocess.DEVNULL,
            )
            await asyncio.wait_for(proc.communicate(), timeout=120)
            frames = sorted(
                os.path.join(tmpdir, name)
                for name in os.listdir(tmpdir)
                if name.startswith("frame_") and name.endswith(".png")
            )
            if not frames:
                return {"ok": False, "message": "抽帧失败（视频可能太短）"}
            analyses = []
            thumbs = []
            for i, path in enumerate(frames[:3], 1):
                desc = await self._vision_analyze(path, title, kind="frame")
                if desc:
                    analyses.append(f"第 {i} 帧：{desc}")
                try:
                    from PIL import Image as PILImage
                    im = PILImage.open(path).convert("RGB")
                    im.thumbnail((480, 480))
                    buf = tempfile.SpooledTemporaryFile()
                    im.save(buf, format="JPEG", quality=82)
                    buf.seek(0)
                    b64 = base64.b64encode(buf.read()).decode()
                    thumbs.append("data:image/jpeg;base64," + b64)
                except Exception:
                    pass
            return {
                "ok": True,
                "title": title,
                "analysis": "\n".join(analyses) or "视觉模型没有返回描述",
                "frames": thumbs,
                "count": len(frames),
            }
        except Exception as exc:
            logger.exception(f"[douyin] 视频抽帧识别失败: {exc}")
            return {"ok": False, "message": str(exc)}
        finally:
            try:
                shutil.rmtree(tmpdir, ignore_errors=True)
            except Exception:
                pass

    async def _build_share_card(self, query: str) -> Optional[dict]:
        """按关键词或链接找一条抖音视频，返回分享卡片信息。"""
        query = str(query or "").strip()
        pool = [
            x.strip()
            for x in re.split(r"[\n,，]+", str(self._cfg_get("share_video_pool", "") or ""))
            if x.strip()
        ]
        if not query or query in ("随机", "随便", "来一个", "分享一个"):
            if not pool:
                return None
            query = random.choice(pool)
        link = self._extract_video_link(query)
        async with self._client._lock:
            if link:
                meta = await self._client.extract_video_meta(link) or {}
                return {
                    "title": meta.get("title") or "抖音视频",
                    "cover": meta.get("cover") or "",
                    "description": meta.get("description") or "",
                    "link": link,
                    "author": "",
                }
            results = await self._client.search_videos(query, 8)
        if not results:
            return None
        pick = None
        for item in results:
            if "/video/" in str(item.get("link") or ""):
                pick = item
                break
        pick = pick or results[0]
        return {
            "title": pick.get("title") or "抖音视频",
            "cover": pick.get("cover") or "",
            "description": "",
            "link": pick.get("link") or "",
            "author": pick.get("author") or "",
        }

    # ── 生命周期 ────────────────────────────────────────────────
    async def initialize(self):
        """插件激活：自动补齐浏览器运行依赖，再按配置启动监听。"""
        auto_start = bool(self._cfg_get("auto_start", True))
        try:
            deps = BrowserManager.check_deps()
        except Exception as exc:
            deps = {"ok": False, "detail": f"依赖检测失败：{exc}"}
        if deps.get("ok"):
            if auto_start:
                asyncio.create_task(self._start_listener())
        else:
            logger.info(
                f"[douyin] 浏览器依赖未就绪（{deps.get('detail', '')}），"
                "自动安装中；完成后会按 auto_start 决定是否启动监听"
            )
            asyncio.create_task(
                self._install_deps_task(start_browser=auto_start)
            )
        # 维护任务（Cookie 自动刷新 / 掉线检测通知 / 评论监控）
        if self._maintenance_task is None:
            self._maintenance_task = asyncio.create_task(self._maintenance_loop())
        if self._comment_task is None:
            self._comment_task = asyncio.create_task(self._comment_monitor_loop())
        if self._notice_task is None:
            self._notice_task = asyncio.create_task(self._notice_watch_loop())
        if self._video_task is None:
            self._video_task = asyncio.create_task(self._video_memory_loop())

    async def _start_listener(self) -> None:
        if self._running:
            return
        self._running = True
        self._listener_task = asyncio.current_task()
        logger.info("[douyin] 监听任务启动")
        interval = max(15, int(self._cfg_get("poll_interval", 30) or 30))
        consecutive_errors = 0
        ready = False
        try:
            ready = await self._client.ensure_ready()
            if not ready:
                logger.warning("[douyin] 页面尚未就绪，稍后重试或发 /抖音登录 扫码")
        except Exception as exc:
            logger.error(f"[douyin] 初始化失败: {exc}")

        while self._running:
            try:
                # 页面没就绪或浏览器被保活重启后，这里负责重新拉起，而不是空转。
                if not ready or not self._browser.is_started:
                    ready = await self._client.ensure_ready()
                    if not ready:
                        await asyncio.sleep(interval)
                        continue
                if not self._browser.is_authenticated:
                    await asyncio.sleep(interval)
                    continue
                msgs = await self._client.poll_new_messages()
                consecutive_errors = 0
                for msg in msgs:
                    self._enqueue_reply(msg)
            except Exception as exc:
                consecutive_errors += 1
                wait = min(300, interval * (2 ** min(consecutive_errors - 1, 4)))
                logger.warning(
                    f"[douyin] 轮询异常（第 {consecutive_errors} 次，{wait}s 后重试）: {exc}"
                )
                await asyncio.sleep(wait)
                continue
            await asyncio.sleep(interval)

    def _enqueue_reply(self, msg) -> None:
        """轮询只入队，不在这里等模型；同一会话的回复串行，不同会话最多并发 2 个。"""
        try:
            key = getattr(msg, "key", "")
            if key and key in self._processed_keys:
                return
            conv = str(
                getattr(msg, "conversation_id", "")
                or getattr(msg, "sender_name", "")
                or ""
            )
            if not conv:
                return
            self._reply_pending.setdefault(conv, []).append(msg)
            task = self._reply_tasks.get(conv)
            if task is None or task.done():
                self._reply_tasks[conv] = asyncio.create_task(
                    self._reply_worker(conv)
                )
        except Exception as exc:  # noqa: BLE001
            logger.warning(f"[douyin] 入队回复失败: {exc}")

    async def _reply_worker(self, conv: str) -> None:
        try:
            while self._running:
                # 给同一波连发一点合并窗口，避免两句各生成一条回复
                await asyncio.sleep(0.4)
                batch = self._reply_pending.get(conv) or []
                if not batch:
                    return
                self._reply_pending[conv] = []
                msg = batch[-1]
                try:
                    raw = getattr(msg, "raw", None)
                    if not isinstance(raw, dict):
                        raw = {}
                    recent = [
                        str(x).strip()
                        for x in (raw.get("recent_user") or [])
                        if str(x).strip()
                    ]
                    earlier = []
                    for item in batch[:-1]:
                        text = str(getattr(item, "content", "") or "").strip()
                        if text and text not in earlier:
                            earlier.append(text)
                    recent = earlier + [x for x in recent if x not in earlier]
                    raw["recent_user"] = recent
                    msg.raw = raw
                except Exception:
                    pass
                async with self._reply_sem:
                    await self._handle_message(msg)
        except asyncio.CancelledError:
            raise
        except Exception as exc:  # noqa: BLE001
            logger.error(
                f"[douyin] 异步回复失败 {conv}: {exc}", exc_info=True
            )
        finally:
            self._reply_tasks.pop(conv, None)
            if self._running and self._reply_pending.get(conv):
                self._reply_tasks[conv] = asyncio.create_task(
                    self._reply_worker(conv)
                )
            else:
                self._reply_pending.pop(conv, None)

    async def _handle_message(self, msg) -> None:
        key = msg.key
        if key in self._processed_keys:
            return
        self._processed_keys.add(key)
        self._save_state()

        unified_uid = f"douyin:{msg.conversation_id}"
        recent_user = [
            str(x).strip()
            for x in ((getattr(msg, "raw", None) or {}).get("recent_user") or [])
            if str(x).strip()
        ]
        conversation_text = "\n".join(recent_user).strip() or msg.content or "[图片]"
        logger.info(
            f"[douyin] 新私信来自 {msg.sender_name}: "
            f"{conversation_text[:50] or '[图片]'}"
            + (f"（合并 {len(recent_user)} 条）" if len(recent_user) > 1 else "")
        )

        # 0) 消息本地存档（收到的消息，未过白名单也记录）
        if self._cfg_get("msg_archive", True):
            self._archive_message(
                msg.conversation_id, msg.sender_name, conversation_text, "user"
            )

        # 是否允许主动回复：白名单 + 回复开关 + 防打扰时段
        allowed = self._whitelist_allowed(msg)
        owner_msg = self._is_owner_msg(msg)
        can_reply = (
            allowed
            and bool(self._cfg_get("reply_enabled", True))
            and (owner_msg or not self._is_quiet_hours())
        )

        # 0.5) 主人发来的图片：下载登记为头像候选（只登记，不自动换）
        avatar_note = ""
        if owner_msg and self._cfg_get("avatar_enabled", True):
            try:
                avatar_note = await self._capture_owner_images(msg, conversation_text)
            except Exception as exc:
                logger.warning(f"[douyin] 头像候选登记失败: {exc}")

        # 1) 视频链接自动识别（单独走视觉链路，不打断正常回复）
        #    只有允许回复时才做，避免暂停状态下误发
        video_link = self._extract_video_link(conversation_text)
        if video_link:
            self._store_recommendation(
                msg.conversation_id, video_link, conversation_text
            )
        if video_link and owner_msg and self._cfg_get("video_memory_enabled", True):
            self._spawn_video_memory(video_link)
        if video_link and can_reply and self._cfg_get("video_auto_analyze", True):
            try:
                report = await self._analyze_video_url(video_link, msg.sender_name)
                if report:
                    ok = await self._client.send_message(
                        report, conversation_id=msg.conversation_id
                    )
                    if ok:
                        logger.info(f"[douyin] 已自动识别视频并回复 {msg.sender_name}")
                        if self._cfg_get("msg_archive", True):
                            self._archive_message(msg.conversation_id, msg.sender_name, report, "assistant")
            except Exception as exc:
                logger.warning(f"[douyin] 视频自动识别异常: {exc}")

        # 2) 图片自动识别（私信里的图片下载后走视觉模型）
        img_note = ""
        if avatar_note:
            img_note = f"\n📷 收到图片：{avatar_note}"
        elif msg.images and self._cfg_get("image_auto_analyze", False):
            try:
                desc = await self._analyze_message_images(msg)
                if desc:
                    img_note = f"\n📷 图片识别：{desc}"
            except Exception as exc:
                logger.warning(f"[douyin] 图片识别异常: {exc}")

        # 3) 写入互通桥统一消息流
        if self._cfg_get("bridge_enabled", True):
            self._flow_append(unified_uid, msg.conversation_id, conversation_text, "user")

        # 4) 白名单过滤：未命中白名单的消息只记录不回复
        if not allowed:
            logger.info(f"[douyin] 会话 {msg.sender_name} 不在白名单/未命中关键词，跳过回复")
            return

        # 5) 回复开关 + 防打扰时段
        if not self._cfg_get("reply_enabled", True):
            return
        if not owner_msg and self._is_quiet_hours():
            logger.info("[douyin] 当前处于防打扰时段，跳过自动回复")
            return

        # 6) 生成回复
        ctx = ""
        if self._cfg_get("bridge_enabled", True):
            ctx = self._flow_context(unified_uid, exclude=conversation_text)
        user_text = conversation_text + img_note
        hints = []
        if owner_msg and self._cfg_get("avatar_enabled", True):
            hints.append(self._build_avatar_hint())
        if owner_msg and self._cfg_get("video_memory_enabled", True):
            hints.append(self._build_video_memory_hint(conversation_text))
        extra_system = "\n\n".join(x for x in hints if x)
        reply = await self._llm_reply(
            user_text,
            ctx,
            int(self._cfg_get("max_reply_len", 500) or 500),
            extra_system=extra_system,
        )
        reply, avatar_choice = self._extract_avatar_tag(reply)
        if avatar_choice and owner_msg:
            try:
                avatar_result = await self._apply_avatar_choice(avatar_choice)
            except Exception as exc:
                avatar_result = f"（换头像失败：{exc}）"
            reply = (f"{reply}\n{avatar_result}" if reply else avatar_result).strip()
        if not reply:
            return

        # 7) 拟人发送：像真人一样停顿、偶尔分两条
        await asyncio.sleep(random.uniform(1.0, 2.8))
        parts = self._split_human_reply(reply, max_parts=2)
        ok_all = True
        for idx, part in enumerate(parts):
            if idx:
                await asyncio.sleep(random.uniform(1.4, 3.2))
            ok = await self._client.send_message(part, conversation_id=msg.conversation_id)
            if not ok:
                ok_all = False
                break
            if self._cfg_get("bridge_enabled", True):
                self._flow_append(unified_uid, msg.conversation_id, part, "assistant")
            if self._cfg_get("msg_archive", True):
                self._archive_message(msg.conversation_id, msg.sender_name, part, "assistant")
        if ok_all:
            logger.info(f"[douyin] 已回复 {msg.sender_name}（{len(parts)} 条）")
        else:
            logger.error("[douyin] 回复发送失败")

    def _is_owner_msg(self, msg) -> bool:
        """判断这条私信是不是主人发的（桥接标记优先，其次比 sec_uid）。"""
        if bool((getattr(msg, "raw", None) or {}).get("is_owner")):
            return True
        try:
            owner = str(self._load_link_identity().get("owner_sec_uid") or "")
            return bool(owner) and str(getattr(msg, "conversation_id", "")) == owner
        except Exception:
            return False

    async def _capture_owner_images(self, msg, text: str = "") -> str:
        """下载主人发来的图片，登记为头像候选。

        返回“第1张 A1、第2张 A2”这样的说明；只是登记，不自动换头像。
        """
        if self._avatar_store is None:
            return ""
        urls = []
        for url in (getattr(msg, "images", None) or []):
            url = str(url or "").strip()
            if url and url not in urls:
                urls.append(url)
        urls = urls[:5]
        if not urls:
            return ""

        batch = hashlib.sha1(str(msg.key).encode("utf-8")).hexdigest()[:10]
        text = text or msg.content or ""
        want_desc = any(k in text for k in ("头像", "换", "哪张", "挑", "选", "这张", "那张"))
        lines = []
        for index, url in enumerate(urls, 1):
            item = self._avatar_store.find_by_url(url)
            if item is None:
                local_path = self._avatar_store.path_for(url)
                ok = await self._client.download_image(url, str(local_path))
                if not ok or not local_path.is_file():
                    continue
                # 统一成真正的 JPEG，避免扩展名和内容不一致导致上传失败
                try:
                    from PIL import Image as _PILImage

                    with _PILImage.open(local_path) as im:
                        im = im.convert("RGB")
                        im.thumbnail((1024, 1024))
                        im.save(local_path, "JPEG", quality=92)
                except Exception:
                    pass
                desc = ""
                if want_desc:
                    try:
                        desc = await self._vision_analyze(str(local_path), "头像候选")
                    except Exception:
                        desc = ""
                item = self._avatar_store.add(
                    url,
                    msg.conversation_id,
                    msg.sender_name,
                    text,
                    desc=desc,
                    batch=batch,
                )
            if not item:
                continue
            detail = f"（{str(item.get('desc') or '')[:40]}）" if item.get("desc") else ""
            lines.append(f"第{index}张 {item['code']}{detail}")
        if lines:
            logger.info(f"[douyin] 头像候选：{'、'.join(lines)}")
        return "、".join(lines)

    def _build_avatar_hint(self) -> str:
        """给私信 LLM 的头像候选说明和隐藏标记规则。"""
        if self._avatar_store is None:
            return ""
        batch = self._avatar_store.latest_batch(8)
        recent = self._avatar_store.recent(6)
        if not batch and not recent:
            return ""
        lines = []
        if batch:
            parts = []
            for index, item in enumerate(batch, 1):
                detail = f"（{str(item.get('desc') or '')[:30]}）" if item.get("desc") else ""
                parts.append(f"第{index}张 {item['code']}{detail}")
            lines.append("最近一批图片（按主人发送顺序）：" + "、".join(parts))
        older = [item for item in recent if item not in batch][:4]
        if older:
            lines.append("更早的候选：" + "、".join(str(x.get("code")) for x in older))
        lines.append(
            "规则：只有主人明确要你换头像（例如“换成这张”“用第2张”“你挑一张当头像”“换回上一张”）时，"
            "才在回复最开头单独输出 [[AVATAR:A2]]（换成你选中的编号）或 [[AVATAR:LAST]]；"
            "普通发图、聊图片内容、发表情包不要输出。不要向主人解释这个标记。"
        )
        return "\n".join(lines)

    @staticmethod
    def _extract_avatar_tag(text: str) -> tuple[str, str]:
        """从回复里取出隐藏头像标记，并从给用户看的文本里删掉。"""
        text = text or ""
        match = re.search(r"\[{1,2}AVATAR:\s*(A\d+|LAST)\s*\]{1,2}", text, re.I)
        if not match:
            return text, ""
        choice = match.group(1).upper()
        cleaned = re.sub(
            r"\[{1,2}AVATAR:\s*(?:A\d+|LAST)\s*\]{1,2}", "", text, flags=re.I
        ).strip()
        return cleaned, choice

    async def _apply_avatar_choice(self, choice: str) -> str:
        """执行 LLM 选中的头像编号，返回给用户看的结果。"""
        if self._avatar_store is None:
            return "（头像候选未启用）"
        label = ""
        path = ""
        if choice == "LAST":
            previous = self._avatar_store.get_previous()
            if not previous:
                return "（还没有上一张头像记录）"
            path = str(previous.get("path") or "")
            label = "上一张"
        else:
            item = self._avatar_store.get(choice)
            if not item:
                return f"（找不到头像候选 {choice}）"
            path = str(item.get("path") or "")
            label = str(item.get("code") or choice)
        if not path or not os.path.exists(path):
            return f"（头像文件不存在：{label}）"
        logger.info(f"[douyin] 换头像：{choice}（{label}）")
        ok, message = await self._client.update_my_avatar(path)
        logger.info(f"[douyin] 换头像结果：{choice} -> {message}")
        if ok:
            if choice != "LAST":
                self._avatar_store.mark_used(choice)
            return f"（头像已提交，审核通过后展示：{label}）"
        return f"（换头像失败：{message}）"

    @staticmethod
    def _split_human_reply(text: str, max_parts: int = 2) -> list[str]:
        """把长回复拆成一两条，接近真人打字节奏。"""
        text = (text or "").strip()
        if not text:
            return []
        if len(text) <= 36:
            return [text]
        parts = [p.strip() for p in re.split(r"(?<=[。！？!?~…\n])", text) if p.strip()]
        if len(parts) <= 1:
            return [text]
        if len(parts) <= max_parts:
            return [p[:400] for p in parts]
        head = "".join(parts[: -(max_parts - 1)])
        out = [head] + parts[-(max_parts - 1):]
        return [p[:400] for p in out if p]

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

    def _store_recommendation(self, conv_id: str, link: str, note: str = "") -> None:
        """记录主人发来的视频链接，作为「推荐视频」历史。"""
        try:
            path = os.path.join(self._data_dir, "recommendations.jsonl")
            row = {
                "ts": int(time.time()),
                "conv": str(conv_id or ""),
                "link": str(link or ""),
                "note": str(note or "")[:300],
            }
            with open(path, "a", encoding="utf-8") as f:
                f.write(json.dumps(row, ensure_ascii=False) + "\n")
        except Exception as exc:
            logger.debug(f"[douyin] 记录推荐视频失败: {exc}")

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
        # 给监听任务 60 秒把浏览器拉起来。旧逻辑启动瞬间就检查，浏览器还没
        # start 就判定掉线，每次重启都会误报一次。
        await asyncio.sleep(60)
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
                # 与轮询/登录/面板共用同一把页面锁，避免一边用页面、一边关浏览器。
                async with self._client._lock:
                    try:
                        await asyncio.wait_for(self._browser.page.evaluate("1 + 1"), timeout=8)
                    except Exception as first_exc:
                        logger.info(
                            "[douyin] 保活检测第一次没答上来"
                            f"（{type(first_exc).__name__}: {first_exc}），2 秒后复查"
                        )
                        await asyncio.sleep(2)
                        try:
                            await asyncio.wait_for(self._browser.page.evaluate("1 + 1"), timeout=8)
                        except Exception as exc:
                            logger.warning(
                                "[douyin] 浏览器页面无响应"
                                f"（{type(exc).__name__}: {exc}），尝试重启浏览器…"
                            )
                            try:
                                await self._browser.close()
                            except Exception:
                                pass
                            try:
                                if not self._browser.is_started:
                                    await self._browser.start()
                                logger.info("[douyin] 保活：浏览器已自动拉起")
                            except Exception as start_exc:
                                logger.warning(f"[douyin] 保活拉起浏览器失败: {start_exc}")
        online = False
        if self._browser.is_started:
            try:
                async with self._client._lock:
                    online = await self._browser._check_login_status()
            except Exception:
                online = False

        if not online:
            # 掉线：尝试自动重连。最多 10 分钟一次，避免登录真失效时每 60 秒
            # 清一次 cookie、重开一次页面，把风控越惹越重。
            now = time.time()
            can_relogin = now - self._last_relogin_attempt >= 600
            if cfg_relogin and self._browser.is_authenticated and can_relogin:
                self._last_relogin_attempt = now
                try:
                    logger.warning("[douyin] 检测到掉线，尝试用已保存 Cookie 自动重连")
                    async with self._client._lock:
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
                    async with self._client._lock:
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

    async def _notify_stranger(self, msg) -> None:
        """门禁模式：陌生人私信只通知主人，不回复。"""
        if not self._cfg_get("notify_stranger", True):
            return
        conv = str(getattr(msg, "conversation_id", "") or "")
        now = time.time()
        if now - float(self._stranger_notified.get(conv, 0) or 0) < 1800:
            return
        self._stranger_notified[conv] = now
        name = str(getattr(msg, "sender_name", "") or conv or "陌生人")
        content = str(getattr(msg, "content", "") or "[图片]")[:100]
        await self._send_notify(
            f"🚪 抖音陌生人私信\n{name}: {content}\n"
            "（当前是主人/白名单模式，已忽略，未回复）"
        )

    # ── 评论监控 ──────────────────────────────────────────────────
    async def _comment_monitor_loop(self) -> None:
        """定时抓取监控视频的新评论，有新增时通知。"""
        logger.info("[douyin] 评论监控任务启动")
        while True:
            try:
                if self._cfg_get("comment_monitor_enabled", False) or self._cfg_get(
                    "comment_auto_reply_enabled", False
                ):
                    await self._comment_monitor_tick()
            except Exception as exc:
                logger.warning(f"[douyin] 评论监控异常: {exc}")
            await asyncio.sleep(
                max(120, int(self._cfg_get("comment_monitor_interval", 600) or 600))
            )

    async def _comment_monitor_tick(self) -> None:
        """抓取一次所有监控视频的新评论；可选低频自动回复。"""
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
                first = link not in self._comment_seen
                seen = self._comment_seen.setdefault(link, set())
                try:
                    async with self._client._lock:
                        comments = await self._client.fetch_video_comments(link, 20)
                except Exception as exc:
                    logger.warning(f"[douyin] 评论抓取失败 {url}: {exc}")
                    continue
                if not comments:
                    continue
                new_items = []
                for c in comments:
                    content = str(c.get("content") or "").strip()
                    cid = str(c.get("id") or content)[:80]
                    if not cid or cid in seen:
                        continue
                    seen.add(cid)
                    new_items.append(content)
                # 首次只建立基线，不回复旧评论
                if first:
                    logger.info(f"[douyin] 评论监控基线 {link}: {len(seen)} 条")
                    continue
                if not new_items:
                    continue
                if self._cfg_get("comment_monitor_enabled", False):
                    text = "💬 视频有新评论：\n" + "\n".join(
                        f"- {c[:60]}" for c in new_items[:5]
                    )
                    await self._send_notify(text)
                if self._cfg_get("comment_auto_reply_enabled", False):
                    for content in new_items[:2]:
                        await self._auto_reply_comment(link, content)
                        await asyncio.sleep(random.uniform(5, 15))
            except Exception as exc:
                logger.warning(f"[douyin] 评论监控抓取失败 {url}: {exc}")
            await asyncio.sleep(5)

    async def _auto_reply_comment(self, video: str, comment: str) -> None:
        """低频自动回评：先过生成、风控、频率和延迟，再决定是否发送。"""
        comment = str(comment or "").strip()
        if not comment:
            return
        min_len = int(self._cfg_get("comment_auto_reply_min_chars", 2) or 2)
        if len(comment) < min_len:
            return
        if " ".join(comment.split()) in self._comment_own_texts:
            return
        if comment.startswith("@"):
            # 回复别人评论的子评论，先不掺和，降低风险
            return
        now = time.time()
        self._auto_comment_times = [
            t for t in self._auto_comment_times if now - t < 86400
        ]
        per_hour = int(self._cfg_get("comment_auto_reply_per_hour", 3) or 3)
        per_day = int(self._cfg_get("comment_auto_reply_per_day", 10) or 10)
        in_hour = max(
            sum(1 for t in self._auto_comment_times if now - t < 3600),
            self._comment_guard.count_recent(3600, "auto"),
        )
        in_day = max(
            len(self._auto_comment_times),
            self._comment_guard.count_recent(86400, "auto"),
        )
        if in_hour >= per_hour or in_day >= per_day:
            logger.info(
                f"[douyin] 自动回评达到频率上限（{in_hour}/{per_hour} 每小时，"
                f"{in_day}/{per_day} 每天），跳过"
            )
            return
        max_chars = int(self._cfg_get("comment_auto_reply_max_chars", 60) or 60)
        dry = bool(self._cfg_get("comment_auto_reply_dry_run", True))
        reply = await self._llm_comment_reply(comment, video, max_chars)
        if not reply:
            return
        ok, why = self._comment_guard.check(video, comment, reply)
        if not ok:
            logger.info(f"[douyin] 自动回评被风控拦下: {why}")
            return
        delay_min = float(self._cfg_get("comment_auto_reply_delay_min", 60) or 60)
        delay_max = float(self._cfg_get("comment_auto_reply_delay_max", 180) or 180)
        delay = random.uniform(min(delay_min, delay_max), max(delay_min, delay_max))
        await asyncio.sleep(min(delay, 240))
        async with self._client._lock:
            sent, msg = await self._client.reply_to_comment(
                video, comment, reply, dry_run=dry
            )
        if sent and not dry:
            self._comment_guard.record(video, comment, reply, state="auto")
            self._comment_own_texts.add(" ".join(reply.split()))
            self._auto_comment_times.append(now)
            logger.info(
                f"[douyin] 自动回评成功: {comment[:30]} -> {reply[:40]}"
            )
        elif sent and dry:
            logger.info(
                f"[douyin] 自动回评 dry-run 定位成功: "
                f"{comment[:30]} -> {reply[:40]}"
            )
        else:
            logger.warning(f"[douyin] 自动回评失败: {msg}")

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

    @filter.command("抖音回评")
    async def douyin_reply_comment(
        self, event: AstrMessageEvent, rest: GreedyStr
    ):
        """回复视频评论：/抖音回评 视频链接 | 评论关键词 | 回复内容"""
        parts = [p.strip() for p in str(rest or "").split("|", 2)]
        if len(parts) != 3:
            yield event.plain_result(
                "用法：/抖音回评 视频链接 | 评论关键词 | 回复内容"
            )
            return
        video_url, target_text, reply_text = parts
        if not self._browser.is_authenticated:
            yield event.plain_result("还没登录抖音，先 /抖音登录 扫码。")
            return
        link = self._extract_video_link(video_url)
        if not link:
            yield event.plain_result("这个链接看起来不是抖音视频链接。")
            return
        ok, reason = self._comment_guard.check(
            link, target_text, reply_text
        )
        if not ok:
            yield event.plain_result(f"风控拦截：{reason}")
            return
        dry_run = bool(self._cfg_get("comment_reply_dry_run", True))
        try:
            ok, msg = await self._client.reply_to_comment(
                link, target_text, reply_text, dry_run=dry_run
            )
        except Exception as exc:
            logger.exception(f"[douyin] 回评异常: {exc}")
            yield event.plain_result(f"❌ 回评出错：{exc}")
            return
        if ok and not dry_run:
            self._comment_guard.record(link, target_text, reply_text)
        yield event.plain_result(("✅ " if ok else "❌ ") + msg)

    @filter.command("抖音推荐")
    async def douyin_recommendations(self, event: AstrMessageEvent):
        """查看主人最近发给机器人的抖音视频链接。"""
        path = os.path.join(self._data_dir, "recommendations.jsonl")
        rows = []
        try:
            if os.path.exists(path):
                with open(path, encoding="utf-8") as f:
                    lines = f.readlines()[-10:]
                for line in lines:
                    try:
                        rows.append(json.loads(line))
                    except Exception:
                        continue
        except Exception as exc:
            yield event.plain_result(f"读取推荐历史失败：{exc}")
            return
        if not rows:
            yield event.plain_result("还没有推荐视频记录。把抖音视频链接发给机器人就会记下来。")
            return
        lines = [f"🎬 最近推荐的抖音视频（{len(rows)} 条）："]
        for row in rows[::-1]:
            note = str(row.get("note") or "").strip().replace("\n", " ")[:40]
            lines.append(
                f"- {row.get('link')}" + (f"（{note}）" if note else "")
            )
        yield event.plain_result("\n".join(lines)[:1800])

    @filter.command("抖音分享")
    async def douyin_share(self, event: AstrMessageEvent, query: str = ""):
        """搜索并分享一条抖音视频（关键词或视频链接）。"""
        query = (query or "").strip()
        if not query:
            pool = str(self._cfg_get("share_video_pool", "") or "").strip()
            if not pool:
                yield event.plain_result(
                    "用法：/抖音分享 关键词 或 视频链接；也可以先在设置里填「分享池」。"
                )
                return
        yield event.plain_result("找一下，稍等…")
        try:
            card = await self._build_share_card(query)
            if not card or not card.get("link"):
                yield event.plain_result("没找到合适的视频，换个关键词试试。")
                return
            title = card.get("title") or "抖音视频"
            author = card.get("author") or ""
            link = card["link"]
            text = f"🎬 {title}"
            if author:
                text += f"\n👤 {author}"
            text += f"\n{link}"
            cover_path = ""
            if card.get("cover"):
                cover_path = os.path.join(
                    self._data_dir, "cache", f"share_{int(time.time())}.jpg"
                )
                try:
                    await self._client.download_image(card["cover"], cover_path)
                except Exception:
                    cover_path = ""
            if cover_path and os.path.exists(cover_path):
                yield event.chain_result([Image(file=cover_path), Plain("\n" + text)])
            else:
                yield event.plain_result(text)
            if self._cfg_get("bridge_enabled", True):
                try:
                    self._flow_append("夕小柠", "抖音分享", text, "assistant")
                except Exception:
                    pass
        except Exception as exc:
            logger.exception(f"[douyin] 分享视频异常: {exc}")
            yield event.plain_result(f"分享失败：{exc}")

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

    @filter.command("抖音记忆")
    async def douyin_memory(self, event: AstrMessageEvent, keyword: str = ""):
        """查看视频记忆：/抖音记忆 [关键词]"""
        if self._video_memory is None:
            yield event.plain_result("视频记忆还没启用。")
            return
        query = str(keyword or "").strip()
        items = (
            self._video_memory.search(query, 3)
            if query
            else self._video_memory.recent(5)
        )
        if not items:
            yield event.plain_result(
                "还没有视频记忆。主人发抖音视频链接给我，"
                "或者打开观看历史同步，我就会记下来。"
            )
            return
        lines = [f"📝 视频记忆（{len(items)} 条）"]
        for item in items:
            date = time.strftime(
                "%Y-%m-%d", time.localtime(int(item.get("first_seen") or 0))
            )
            lines.append(
                f"— 《{item.get('title') or '视频'}》 "
                f"{item.get('author') or ''} · {date}"
            )
            lines.append(str(item.get("summary") or "（无摘要）"))
        self._video_memory.mark_recalled(
            [str(item.get("aweme_id")) for item in items if item.get("aweme_id")]
        )
        yield event.plain_result("\n".join(lines))

    async def terminate(self):
        """插件卸载时清理。"""
        self._running = False
        for t in list(self._reply_tasks.values()):
            if t and not t.done():
                try:
                    t.cancel()
                except Exception:
                    pass
        self._reply_tasks.clear()
        self._reply_pending.clear()
        # 停止互动养号
        if self._nurture and self._nurture.is_running:
            try:
                await self._nurture.stop()
            except Exception:
                pass
        # 先把监听/维护/监控任务收干净，再关浏览器，避免它们在页面关闭后继续轮询。
        tasks = [
            self._listener_task,
            self._maintenance_task,
            self._comment_task,
            self._notice_task,
            self._video_task,
            *list(self._video_tasks),
        ]
        tasks = [t for t in tasks if t is not None and not t.done()]
        for t in tasks:
            try:
                t.cancel()
            except Exception:
                pass
        if tasks:
            try:
                await asyncio.wait_for(
                    asyncio.gather(*tasks, return_exceptions=True), timeout=10
                )
            except asyncio.TimeoutError:
                logger.warning("[douyin] 卸载时后台任务未在 10 秒内收尾，继续关浏览器")
        self._video_tasks.clear()
        if self._video_memory is not None:
            try:
                self._video_memory.close()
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
        "poll_interval", "reply_enabled", "max_reply_len",
        "dm_reply_prompt", "comment_reply_prompt", "bridge_enabled",
        "auto_start", "video_auto_analyze", "vision_provider",
        "vision_api_key", "vision_base_url", "vision_model",
        # v0.5.0 安全与控制矩阵
        "cookie_auto_refresh", "cookie_refresh_interval",
        "offline_notify", "offline_relogin", "notify_target", "notify_stranger",
        "image_auto_analyze", "image_auto_convert",
        "avatar_enabled", "avatar_max_candidates",
        "notice_watch_enabled", "notice_watch_mode", "notice_watch_interval",
        "notice_watch_max_per_round", "notice_watch_types",
        "video_memory_enabled", "video_memory_history_sync",
        "video_memory_history_interval", "video_memory_daily_limit",
        "video_memory_max_items", "video_memory_prompt",
        "whitelist_enabled", "whitelist_sessions",
        "keyword_whitelist_enabled", "keyword_whitelist",
        "quiet_hours_enabled", "quiet_hours_start", "quiet_hours_end",
        "msg_archive",
        "comment_monitor_enabled", "comment_monitor_interval", "comment_monitor_videos",
        "comment_auto_reply_enabled", "comment_auto_reply_dry_run",
        "comment_auto_reply_per_hour", "comment_auto_reply_per_day",
        "comment_auto_reply_delay_min", "comment_auto_reply_delay_max",
        "comment_auto_reply_min_chars", "comment_auto_reply_max_chars",
        "share_video_pool",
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
            (f"/{P}/link_status", self.api_link_status, ["GET"], "联动/风控状态"),
            (f"/{P}/link_save", self.api_link_save, ["POST"], "联动/风控保存"),
            (f"/{P}/qr", self.api_qr, ["GET"], "抖音扫码登录"),
            (f"/{P}/deps", self.api_deps, ["GET", "POST"], "浏览器依赖检测/安装"),
            (f"/{P}/logout", self.api_logout, ["POST"], "抖音退出登录"),
            (f"/{P}/cookie_login", self.api_cookie_login, ["POST"], "抖音Cookie登录"),
            (f"/{P}/search", self.api_search, ["GET"], "抖音搜索"),
            (f"/{P}/hot", self.api_hot, ["GET"], "抖音热榜"),
            (f"/{P}/video", self.api_video, ["GET"], "视频解析识别"),
            (f"/{P}/video_frames", self.api_video_frames, ["GET"], "视频抽帧识别"),
            (f"/{P}/share_video", self.api_share_video, ["GET"], "分享视频卡片"),
            (f"/{P}/comments", self.api_comments, ["GET"], "视频评论"),
            (f"/{P}/feed_scan", self.api_feed_scan, ["GET"], "推荐流采样（只读）"),
            (f"/{P}/comment_scan", self.api_comment_scan, ["GET"], "评论巡检（只读）"),
            (f"/{P}/notices", self.api_notices, ["GET"], "互动通知（只读）"),
            (f"/{P}/video_memory", self.api_video_memory, ["GET"], "视频记忆"),
            (f"/{P}/reply_comment", self.api_reply_comment, ["POST"], "回复评论"),
            (f"/{P}/download", self.api_download, ["GET"], "视频直链"),
            (f"/{P}/user", self.api_user, ["GET"], "用户资料"),
            (f"/{P}/conversations", self.api_conversations, ["GET"], "私信会话列表"),
            (f"/{P}/debug_messages", self.api_debug_messages, ["GET"], "调试消息页 DOM"),
            (f"/{P}/debug_self", self.api_debug_self, ["GET"], "调试当前登录账号"),
            (f"/{P}/debug_notice", self.api_debug_notice, ["POST"], "调试通知守望"),
            (f"/{P}/debug_video_memory", self.api_debug_video_memory, ["POST"], "调试视频记忆"),
            (f"/{P}/debug_open", self.api_debug_open, ["GET"], "调试打开会话"),
            (f"/{P}/debug_input", self.api_debug_input, ["GET"], "调试输入区"),
            (f"/{P}/debug_flush_input", self.api_debug_flush_input, ["GET"], "冲刷输入框"),
            (f"/{P}/debug_files", self.api_debug_files, ["GET"], "调试文件上传控件"),
            (f"/{P}/debug_reply", self.api_debug_reply, ["GET"], "调试生成回复"),
            (f"/{P}/debug_search", self.api_debug_search, ["GET"], "调试搜索页"),
            (f"/{P}/debug_comment_reply", self.api_debug_comment_reply, ["GET"], "调试生成评论回复"),
            (f"/{P}/debug_recent", self.api_debug_recent, ["GET"], "调试最近消息合并"),
            (f"/{P}/debug_click", self.api_debug_click, ["GET"], "调试会话点击"),
            (f"/{P}/debug_restart_browser", self.api_debug_restart_browser, ["GET"], "调试重启浏览器"),
            (f"/{P}/debug_process", self.api_debug_process, ["GET"], "调试处理最新消息"),
            (f"/{P}/messages", self.api_messages, ["GET"], "会话消息记录"),
            (f"/{P}/send", self.api_send, ["POST"], "手动发送私信"),
            (f"/{P}/send_image", self.api_send_image, ["POST"], "发送图片私信"),
            (f"/{P}/accounts", self.api_accounts, ["GET"], "多账号列表"),
            (f"/{P}/accounts/save", self.api_accounts_save, ["POST"], "保存当前账号"),
            (f"/{P}/accounts/switch", self.api_accounts_switch, ["POST"], "切换账号"),
            (f"/{P}/accounts/delete", self.api_accounts_delete, ["POST"], "删除账号档案"),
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
            "last_poll_ts": st.get("last_poll_ts", 0),
            "browser_started": self._browser.is_started,
            "bridge_enabled": bool(self._cfg_get("bridge_enabled", True)),
            "auto_start": bool(self._cfg_get("auto_start", True)),
            "reply_enabled": bool(self._cfg_get("reply_enabled", True)),
            "video_auto_analyze": bool(self._cfg_get("video_auto_analyze", True)),
            "poll_interval": int(self._cfg_get("poll_interval", 20) or 20),
            "vision": self._vision.describe(),
            "vision_provider": self._vision._provider(),
            "version": "0.5.15",
        })

    # ---- 联动/风控 ----
    def _load_link_identity(self) -> dict:
        try:
            data = json.loads(
                LINK_IDENTITY_PATH.read_text(encoding="utf-8")
            )
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    def _save_link_identity(self, data: dict) -> None:
        LINK_IDENTITY_PATH.parent.mkdir(parents=True, exist_ok=True)
        tmp = LINK_IDENTITY_PATH.with_name(
            LINK_IDENTITY_PATH.name + ".tmp"
        )
        tmp.write_text(
            json.dumps(data, ensure_ascii=False, indent=2),
            encoding="utf-8",
        )
        tmp.replace(LINK_IDENTITY_PATH)

    async def api_link_status(self):
        identity = self._load_link_identity()
        try:
            ladder = json.loads(
                LADDER_STATE_PATH.read_text(encoding="utf-8")
            )
        except Exception:
            ladder = {}
        today = time.strftime("%Y-%m-%d")
        daily = identity.get("daily") or {}
        return json_response({
            "ok": True,
            "owner_sec_uid": identity.get("owner_sec_uid", ""),
            "owner_name": identity.get("owner_name", ""),
            "paused": bool(identity.get("paused", False)),
            "daily_limit": int(identity.get("daily_limit") or 20),
            "daily_count": int(daily.get(today, 0) or 0),
            "min_interval": int(identity.get("min_interval") or 0),
            "whitelist_sec_uids": identity.get("whitelist_sec_uids") or [],
            "whitelist_names": identity.get("whitelist_names") or [],
            "reply_enabled": bool(self._cfg_get("reply_enabled", True)),
            "poll_interval": int(self._cfg_get("poll_interval", 60) or 60),
            "bridge_enabled": bool(self._cfg_get("bridge_enabled", True)),
            "ladder_enabled": bool(ladder.get("enabled")),
            "ladder_proxy": ladder.get("proxy_url") or "",
            "ladder_updated_at": ladder.get("updated_at") or "",
        })

    async def api_link_save(self):
        payload = await request.json(default={})
        if not isinstance(payload, dict):
            return error_response("请求体必须是 JSON 对象", status_code=400)
        identity = self._load_link_identity()
        for key in ("owner_sec_uid", "owner_name"):
            if key in payload:
                identity[key] = str(payload[key] or "").strip()
        if "paused" in payload:
            identity["paused"] = bool(payload["paused"])
        try:
            if "daily_limit" in payload:
                identity["daily_limit"] = max(
                    1, min(200, int(payload["daily_limit"] or 20))
                )
            if "min_interval" in payload:
                identity["min_interval"] = max(
                    0, min(3600, int(payload["min_interval"] or 0))
                )
        except (TypeError, ValueError):
            return error_response("每日上限/间隔必须是数字", status_code=400)
        for key in ("whitelist_sec_uids", "whitelist_names"):
            if key not in payload:
                continue
            value = payload[key]
            if isinstance(value, str):
                value = [x.strip() for x in value.split(",") if x.strip()]
            if isinstance(value, list):
                identity[key] = [
                    str(x).strip() for x in value if str(x).strip()
                ]
        try:
            self._save_link_identity(identity)
            return json_response({"ok": True, "message": "联动/风控已保存"})
        except Exception as exc:
            logger.exception(f"[douyin] 保存联动/风控失败: {exc}")
            return error_response(f"保存失败：{exc}", status_code=500)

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
            "dm_reply_prompt": str(self._cfg_get("dm_reply_prompt", "") or ""),
            "comment_reply_prompt": str(self._cfg_get("comment_reply_prompt", "") or ""),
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
            "notify_stranger": bool(self._cfg_get("notify_stranger", True)),
            "image_auto_analyze": bool(self._cfg_get("image_auto_analyze", False)),
            "image_auto_convert": bool(self._cfg_get("image_auto_convert", True)),
            "avatar_enabled": bool(self._cfg_get("avatar_enabled", True)),
            "avatar_max_candidates": int(self._cfg_get("avatar_max_candidates", 30) or 30),
            "notice_watch_enabled": bool(self._cfg_get("notice_watch_enabled", False)),
            "notice_watch_mode": int(self._cfg_get("notice_watch_mode", 2) or 2),
            "notice_watch_interval": int(self._cfg_get("notice_watch_interval", 600) or 600),
            "notice_watch_max_per_round": int(self._cfg_get("notice_watch_max_per_round", 3) or 3),
            "notice_watch_types": str(self._cfg_get("notice_watch_types", "31,35,45,46") or "31,35,45,46"),
            "video_memory_enabled": bool(self._cfg_get("video_memory_enabled", True)),
            "video_memory_history_sync": bool(self._cfg_get("video_memory_history_sync", False)),
            "video_memory_history_interval": int(self._cfg_get("video_memory_history_interval", 21600) or 21600),
            "video_memory_daily_limit": int(self._cfg_get("video_memory_daily_limit", 10) or 10),
            "video_memory_max_items": int(self._cfg_get("video_memory_max_items", 200) or 200),
            "video_memory_prompt": str(self._cfg_get("video_memory_prompt", "") or ""),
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
            "comment_auto_reply_enabled": bool(
                self._cfg_get("comment_auto_reply_enabled", False)
            ),
            "comment_auto_reply_dry_run": bool(
                self._cfg_get("comment_auto_reply_dry_run", True)
            ),
            "comment_auto_reply_per_hour": int(
                self._cfg_get("comment_auto_reply_per_hour", 3) or 3
            ),
            "comment_auto_reply_per_day": int(
                self._cfg_get("comment_auto_reply_per_day", 10) or 10
            ),
            "comment_auto_reply_delay_min": int(
                self._cfg_get("comment_auto_reply_delay_min", 60) or 60
            ),
            "comment_auto_reply_delay_max": int(
                self._cfg_get("comment_auto_reply_delay_max", 180) or 180
            ),
            "comment_auto_reply_min_chars": int(
                self._cfg_get("comment_auto_reply_min_chars", 2) or 2
            ),
            "comment_auto_reply_max_chars": int(
                self._cfg_get("comment_auto_reply_max_chars", 60) or 60
            ),
            "share_video_pool": str(self._cfg_get("share_video_pool", "") or ""),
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

    async def _install_deps_task(self, *, start_browser: bool = True) -> None:
        """后台安装依赖，完成后按需启动浏览器和监听。"""
        if getattr(self, "_deps_installing", False):
            return
        self._deps_installing = True
        try:
            logger.info("[douyin] 开始自动安装浏览器依赖…")
            result = await BrowserManager.install_deps()
            logger.info(f"[douyin] 依赖安装结果: ok={result['ok']} detail={result['detail']}")
            if result["ok"]:
                if start_browser and not self._browser.is_started:
                    try:
                        await self._browser.start()
                        logger.info("[douyin] 依赖安装完成，浏览器已自动启动")
                    except Exception as exc:
                        logger.warning(f"[douyin] 浏览器启动失败: {exc}")
                if self._cfg_get("auto_start", True) and not self._running:
                    asyncio.create_task(self._start_listener())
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

    async def api_share_video(self):
        """分享视频卡片。?keyword=关键词或链接"""
        err = await self._require_login()
        if err:
            return err
        query = (request.query.get("keyword", "") or request.query.get("q", "") or "").strip()
        if not query:
            return error_response("缺少 keyword", status_code=400)
        try:
            card = await self._build_share_card(query)
            if not card:
                return error_response("没找到合适的视频", status_code=404)
            return json_response({"ok": True, "card": card})
        except Exception as exc:
            logger.exception(f"[douyin] 分享视频接口失败: {exc}")
            return error_response(f"分享失败：{exc}", status_code=500)

    async def api_debug_search(self):
        """调试：打开抖音搜索页，返回页面状态和前几个视频链接。"""
        err = await self._require_login()
        if err:
            return err
        kw = (request.query.get("kw", "") or "").strip()
        if not kw:
            return error_response("缺少 kw", status_code=400)
        from urllib.parse import quote

        page = self._browser.page
        try:
            async with self._client._lock:
                await self._browser.navigate(
                    f"https://www.douyin.com/search/{quote(kw)}?type=video"
                )
                await asyncio.sleep(4)
                info = await page.evaluate(
                    """() => ({
                        url: location.href,
                        title: document.title,
                        body: (document.body.innerText || '').slice(0, 1200),
                        anchors: Array.from(document.querySelectorAll("a[href*='/video/']"))
                            .slice(0, 12)
                            .map(a => ({href: a.getAttribute('href'), text: (a.innerText || '').trim().slice(0, 80)})),
                        captcha: !!document.querySelector("iframe[src*='captcha'], [class*='captcha'], [class*='verify']"),
                    })"""
                )
            return json_response(info)
        except Exception as exc:
            logger.exception(f"[douyin] 调试搜索失败: {exc}")
            return error_response(f"搜索调试失败：{exc}", status_code=500)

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

    async def api_video_frames(self):
        """视频抽帧识别。?url=视频链接"""
        err = await self._require_login()
        if err:
            return err
        raw = (request.query.get("url", "") or "").strip()
        link = self._extract_video_link(raw) or raw
        if not link.startswith("http"):
            return error_response("缺少有效的抖音视频链接", status_code=400)
        try:
            async with self._client._lock:
                result = await self._analyze_video_frames(link)
            return json_response(result)
        except Exception as exc:
            logger.exception(f"[douyin] WUI 抽帧识别异常: {exc}")
            return error_response(f"抽帧识别失败：{exc}", status_code=500)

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

    async def api_feed_scan(self):
        """只读：采样推荐流，返回候选视频（不点赞/不评论）。"""
        err = await self._require_login()
        if err:
            return err
        try:
            count = max(1, min(int(request.query.get("n", "20") or 20), 50))
        except Exception:
            count = 20
        try:
            async with self._client._lock:
                page = self._browser.page
                if "douyin.com" not in (page.url or ""):
                    await self._browser.navigate("https://www.douyin.com")
                    await asyncio.sleep(3)
                items = []
                seen = set()
                for index in (1, 2, 3):
                    batch = await self._client.fetch_feed_api(
                        count=count, refresh_index=index
                    )
                    for item in batch:
                        aweme_id = str(item.get("aweme_id") or "")
                        if aweme_id and aweme_id in seen:
                            continue
                        if aweme_id:
                            seen.add(aweme_id)
                        items.append(item)
        except Exception as exc:
            logger.exception(f"[douyin] 推荐流采样失败: {exc}")
            return error_response(f"推荐流采样失败：{exc}", status_code=500)
        out = []
        for item in items[:count]:
            author = item.get("author") or {}
            stats = item.get("statistics") or {}
            video = item.get("video") or {}
            out.append({
                "aweme_id": str(item.get("aweme_id") or ""),
                "desc": str(item.get("desc") or "")[:120],
                "author": str(author.get("nickname") or ""),
                "author_sec_uid": str(author.get("sec_uid") or ""),
                "create_time": int(item.get("create_time") or 0),
                "duration": int(video.get("duration") or 0),
                "digg_count": int(stats.get("digg_count") or 0),
                "comment_count": int(stats.get("comment_count") or 0),
                "share_count": int(stats.get("share_count") or 0),
                "collect_count": int(stats.get("collect_count") or 0),
            })
        return json_response({"total": len(out), "items": out})

    async def api_comment_scan(self):
        """只读：扫描视频评论，按主人/自己/其他人分类，给出建议回复对象。"""
        err = await self._require_login()
        if err:
            return err
        video_url = (request.query.get("video_url", "") or "").strip()
        if not video_url:
            return error_response("缺少 video_url", status_code=400)
        aweme_id = self._client.extract_aweme_id(video_url)
        if not aweme_id:
            return error_response("链接里没有视频 ID", status_code=400)
        try:
            limit = max(1, min(int(request.query.get("n", "20") or 20), 50))
        except Exception:
            limit = 20
        owner = str(self._load_link_identity().get("owner_sec_uid") or "")
        try:
            async with self._client._lock:
                await self._browser.navigate(video_url)
                await asyncio.sleep(3)
                self_sec = str(await self._client.fetch_my_sec_uid() or "")
                data = await self._client.fetch_comments_api(
                    aweme_id, cursor=0, count=limit
                )
        except Exception as exc:
            logger.exception(f"[douyin] 评论巡检失败: {exc}")
            return error_response(f"评论巡检失败：{exc}", status_code=500)
        comments = (data or {}).get("comments") or []

        def role_of(sec_uid: str) -> str:
            if owner and sec_uid == owner:
                return "owner"
            if self_sec and sec_uid == self_sec:
                return "self"
            return "other"

        items = []
        for comment in comments:
            user = comment.get("user") or {}
            sec_uid = str(user.get("sec_uid") or "")
            replies = []
            for reply in comment.get("reply_comment") or []:
                ruser = reply.get("user") or {}
                replies.append({
                    "cid": str(reply.get("cid") or ""),
                    "text": str(reply.get("text") or "")[:200],
                    "role": role_of(str(ruser.get("sec_uid") or "")),
                    "nickname": str(ruser.get("nickname") or ""),
                    "create_time": int(reply.get("create_time") or 0),
                })
            items.append({
                "cid": str(comment.get("cid") or ""),
                "text": str(comment.get("text") or "")[:200],
                "role": role_of(sec_uid),
                "nickname": str(user.get("nickname") or ""),
                "create_time": int(comment.get("create_time") or 0),
                "likes": int(comment.get("digg_count") or 0),
                "replies": replies,
            })

        owner_items = [
            item for item in items
            if item["role"] == "owner"
            and not any(reply["role"] == "self" for reply in item["replies"])
        ]
        self_threads = []
        for item in items:
            if item["role"] != "self" or not item["replies"]:
                continue
            if item["replies"][-1]["role"] != "self":
                self_threads.append(item)
        other_items = [
            item for item in items
            if item["role"] == "other"
            and not any(reply["role"] == "self" for reply in item["replies"])
        ]

        plan = owner_items[0] if owner_items else (
            self_threads[0] if self_threads else None
        )
        return json_response({
            "aweme_id": aweme_id,
            "url": video_url,
            "total": len(items),
            "owner": owner_items,
            "self_threads": self_threads,
            "other_count": len(other_items),
            "plan": plan,
            "has_more": bool((data or {}).get("has_more")),
        })

    @staticmethod
    def _summarize_notice(notice: dict) -> dict:
        """从通知里挖出评论 cid/正文/用户，避免把整坨原始数据返回。"""
        def find_comment(obj, depth: int = 0):
            if depth > 5:
                return {}
            if isinstance(obj, dict):
                if obj.get("cid") and (obj.get("text") or obj.get("user")):
                    return obj
                for key in ("comment", "comment_info", "content"):
                    if key in obj:
                        found = find_comment(obj[key], depth + 1)
                        if found:
                            return found
                for value in obj.values():
                    found = find_comment(value, depth + 1)
                    if found:
                        return found
            elif isinstance(obj, list):
                for value in obj:
                    found = find_comment(value, depth + 1)
                    if found:
                        return found
            return {}

        comment = find_comment(notice)
        user = comment.get("user") or {}
        return {
            "create_time": int(notice.get("create_time") or 0),
            "aweme_id": str(
                notice.get("aweme_id") or comment.get("aweme_id") or ""
            ),
            "cid": str(comment.get("cid") or ""),
            "text": str(comment.get("text") or "")[:200],
            "nickname": str(user.get("nickname") or ""),
            "user_sec_uid": str(user.get("sec_uid") or ""),
        }

    async def api_notices(self):
        """只读：读互动通知，筛出回复我的评论 / @我 / 评论我的作品。"""
        err = await self._require_login()
        if err:
            return err
        try:
            count = max(1, min(int(request.query.get("n", "20") or 20), 50))
        except Exception:
            count = 20
        try:
            async with self._client._lock:
                page = self._browser.page
                if "douyin.com" not in (page.url or ""):
                    await self._browser.navigate("https://www.douyin.com")
                    await asyncio.sleep(3)
                raw = []
                for group in (700, 960, 401, 601):
                    raw.extend(
                        await self._client.fetch_notices_api(
                            group=group, count=count
                        )
                    )
        except Exception as exc:
            logger.exception(f"[douyin] 通知读取失败: {exc}")
            return error_response(f"通知读取失败：{exc}", status_code=500)

        wanted = {31, 35, 45, 46}
        seen = set()
        items = []
        for notice in raw:
            nid = str(notice.get("nid_str") or notice.get("nid") or "")
            if nid and nid in seen:
                continue
            seen.add(nid)
            ntype = int(notice.get("type") or 0)
            if ntype not in wanted:
                continue
            summary = self._summarize_notice(notice)
            summary["type"] = ntype
            summary["nid"] = nid
            items.append(summary)
        return json_response({"total": len(items), "items": items[:50]})

    async def api_video_memory(self):
        """只读：视频记忆列表/搜索。"""
        if self._video_memory is None:
            return error_response("视频记忆未启用", status_code=500)
        query = (request.query.get("q", "") or "").strip()
        try:
            limit = max(1, min(int(request.query.get("limit", "10") or 10), 50))
        except Exception:
            limit = 10
        items = (
            self._video_memory.search(query, limit)
            if query
            else self._video_memory.recent(limit)
        )
        return json_response({
            "total": self._video_memory.count(),
            "items": items,
        })

    def _load_notice_seen(self) -> dict:
        try:
            data = json.loads(Path(self._notice_seen_path).read_text(encoding="utf-8"))
            if isinstance(data, dict):
                return {str(k): int(v) for k, v in data.items() if str(k)}
        except Exception:
            pass
        return {}

    def _save_notice_seen(self) -> None:
        try:
            tmp = Path(self._notice_seen_path).with_suffix(".tmp")
            tmp.write_text(
                json.dumps(self._notice_seen, ensure_ascii=False),
                encoding="utf-8",
            )
            tmp.replace(self._notice_seen_path)
        except Exception as exc:
            logger.debug(f"[douyin] 保存通知游标失败: {exc}")

    @staticmethod
    def _notice_label(ntype: int) -> str:
        return {
            31: "回复了你的评论",
            35: "评论了你的作品",
            45: "在评论区 @ 了你",
            46: "在作品里 @ 了你",
        }.get(int(ntype or 0), f"互动通知({ntype})")

    def _notice_types(self) -> set[int]:
        raw = str(self._cfg_get("notice_watch_types", "31,35,45,46") or "")
        out = set()
        for part in re.split(r"[,，\s]+", raw):
            if part.isdigit():
                out.add(int(part))
        return out or {31, 35, 45, 46}

    async def _notice_watch_loop(self) -> None:
        await asyncio.sleep(30)
        while True:
            try:
                if self._cfg_get("notice_watch_enabled", False):
                    await self._notice_watch_tick()
            except Exception as exc:
                logger.warning(f"[douyin] 通知守望异常: {exc}")
            interval = max(120, int(self._cfg_get("notice_watch_interval", 600) or 600))
            await asyncio.sleep(interval)

    async def _notice_watch_tick(self) -> None:
        """读互动通知，按挡位处理新 @/回复；只提醒主人，不公开回复。"""
        page = self._browser.page
        if page is None:
            return
        raw = []
        async with self._client._lock:
            if "douyin.com" not in (page.url or ""):
                await self._browser.navigate("https://www.douyin.com")
                await asyncio.sleep(3)
            for group in (700, 960, 401, 601):
                raw.extend(
                    await self._client.fetch_notices_api(group=group, count=20)
                )
        wanted = self._notice_types()
        max_per = max(
            1, min(int(self._cfg_get("notice_watch_max_per_round", 3) or 3), 10)
        )
        new_items = []
        seen = set(self._notice_seen)
        for notice in raw:
            ntype = int(notice.get("type") or 0)
            if ntype not in wanted:
                continue
            nid = str(notice.get("nid_str") or notice.get("nid") or "")
            if not nid or nid in seen:
                continue
            new_items.append((nid, notice))
            if len(new_items) >= max_per:
                break
        if not new_items:
            return
        now = int(time.time())
        for nid, notice in new_items:
            try:
                await self._handle_notice(notice)
            finally:
                self._notice_seen[nid] = now
        cutoff = now - 7 * 86400
        self._notice_seen = {
            key: ts for key, ts in self._notice_seen.items() if int(ts) >= cutoff
        }
        self._save_notice_seen()
        logger.info(f"[douyin] 通知守望：处理 {len(new_items)} 条新互动")

    async def _handle_notice(
        self,
        notice: dict,
        mode: Optional[int] = None,
        dry_run: bool = False,
    ) -> str:
        ntype = int(notice.get("type") or 0)
        label = self._notice_label(ntype)
        summary = self._summarize_notice(notice)
        text = str(summary.get("text") or "").strip()
        nick = str(summary.get("nickname") or "").strip()
        aweme_id = str(summary.get("aweme_id") or "").strip()
        active_mode = int(
            mode if mode is not None else (self._cfg_get("notice_watch_mode", 2) or 2)
        )

        if active_mode <= 1:
            logger.info(f"[douyin] 通知守望（只记录）：{label} {nick} {text[:40]}")
            return ""

        base = f"{label}\n{nick + '：' if nick else ''}{text}"
        if aweme_id:
            base += f"\nhttps://www.douyin.com/video/{aweme_id}"

        if active_mode == 2:
            message = "📣 抖音互动：" + base
            if not dry_run:
                await self._send_notify(message)
            return message

        decision = await self._llm_notice_decision(label, summary)
        action = str(decision.get("action") or "ask").lower()
        if action not in ("notify", "ask", "ignore", "draft"):
            action = "ask"
        msg = str(decision.get("message") or "").strip() or base
        logger.info(f"[douyin] 通知守望决策：{label} -> {action}：{msg[:60]}")
        if action == "ignore":
            logger.info(f"[douyin] 通知守望：模型选择忽略 {label}")
            return ""
        prefix = {"notify": "📣", "ask": "❓", "draft": "✍️"}.get(action, "📣")
        message = f"{prefix} 抖音互动：{msg}"
        if not dry_run:
            await self._send_notify(message)
        return message

    async def _llm_notice_decision(self, label: str, summary: dict) -> dict:
        pid = self._resolve_chat_provider_id()
        if not pid:
            return {"action": "ask", "message": f"{label}：{summary.get('text') or ''}"}
        persona = ""
        try:
            persona = Path("/AstrBot/data/persona_luyuan.txt").read_text(
                encoding="utf-8"
            ).strip()
        except Exception:
            persona = ""
        system = (persona + "\n\n" if persona else "") + (
            "你在看抖音互动通知，判断要怎么处理。"
            "只输出 JSON，不要解释："
            '{"action":"notify|ask|ignore|draft","message":"给主人看的一句话"}。'
            "判断标准："
            "1) 有人在问问题、催更、谈合作、直接找主人 → ask 或 draft；"
            "2) 负面、辱骂、举报/风险 → notify；"
            "3) 纯 @、表情、广告、明显无意义 → ignore；"
            "4) 拿不准时用 ask，不要默认忽略。"
            "notify=直接告诉主人；ask=问主人要不要处理；"
            "ignore=不值得打扰；draft=给主人一条建议回复，让主人确认，不要自己发。"
            "不要公开回复，不要编造，不要留联系方式。"
        )
        prompt = (
            f"通知类型：{label}\n"
            f"用户：{summary.get('nickname') or '未知'}\n"
            f"内容：{summary.get('text') or '（无文字）'}\n"
            f"视频：{summary.get('aweme_id') or '（无）'}\n"
            "请判断并输出 JSON："
        )
        try:
            resp = await self.context.llm_generate(
                prompt=prompt,
                system_prompt=system,
                max_tokens=200,
                chat_provider_id=pid,
            )
            text = (resp.completion_text or "").strip() if resp else ""
            text = re.sub(r"^```(?:json)?|```$", "", text, flags=re.M).strip()
            match = re.search(r"\{.*\}", text, re.S)
            if match:
                data = json.loads(match.group(0))
                if isinstance(data, dict) and data.get("action"):
                    return data
        except Exception as exc:
            logger.warning(f"[douyin] 通知决策生成失败: {exc}")
        return {"action": "ask", "message": f"{label}：{summary.get('text') or ''}"}

    def _load_video_daily(self) -> dict:
        try:
            data = json.loads(
                Path(self._video_daily_path).read_text(encoding="utf-8")
            )
            return data if isinstance(data, dict) else {}
        except Exception:
            return {}

    def _save_video_daily(self) -> None:
        try:
            tmp = Path(self._video_daily_path).with_suffix(".tmp")
            tmp.write_text(
                json.dumps(self._video_daily, ensure_ascii=False),
                encoding="utf-8",
            )
            tmp.replace(self._video_daily_path)
        except Exception as exc:
            logger.debug(f"[douyin] 保存视频记忆日计数失败: {exc}")

    def _video_daily_count(self) -> int:
        return int(self._video_daily.get(time.strftime("%Y-%m-%d"), 0) or 0)

    def _video_daily_bump(self) -> None:
        today = time.strftime("%Y-%m-%d")
        self._video_daily = {today: self._video_daily_count() + 1}
        self._save_video_daily()

    def _spawn_video_memory(self, link: str) -> None:
        if self._video_memory is None:
            return
        task = asyncio.create_task(self._remember_video(link, "owner"))
        self._video_tasks.add(task)
        task.add_done_callback(self._video_tasks.discard)

    @staticmethod
    def _video_summary_fallback(title: str, desc: str, author: str = "") -> str:
        title = (title or "").strip()
        desc = (desc or "").strip()
        author = (author or "").strip()
        parts = []
        if title:
            parts.append(f"《{title}》")
        if author:
            parts.append(f"作者是{author}")
        if desc:
            parts.append(f"视频内容：{desc[:300]}")
        if not parts:
            return ""
        return "。".join(parts) + "。"

    async def _llm_video_summary(
        self, title: str, desc: str, author: str = ""
    ) -> tuple[str, list[str]]:
        pid = self._resolve_chat_provider_id()
        fallback = self._video_summary_fallback(title, desc, author)
        if not pid:
            return fallback, ["待补摘要"]
        persona = ""
        try:
            persona = Path("/AstrBot/data/persona_luyuan.txt").read_text(
                encoding="utf-8"
            ).strip()
        except Exception:
            persona = ""
        default_prompt = (
            "你在帮主人记住一条抖音视频。用 3～6 句中文写清楚："
            "视频在讲什么、关键信息或观点、风格或情绪；不要只写一句，"
            "不要评价好坏，不要编造，不要留联系方式。"
            "再给 3～5 个简短标签。只输出 JSON，不要解释："
            '{"summary":"3～6 句摘要","tags":["标签1","标签2"]}'
        )
        scene = (
            str(self._cfg_get("video_memory_prompt", "") or "").strip()
            or default_prompt
        )
        system = (persona + "\n\n" if persona else "") + scene
        prompt = (
            f"标题：{title or '（无）'}\n"
            f"作者：{author or '（未知）'}\n"
            f"描述：{desc or '（无）'}\n"
            "请总结："
        )
        try:
            resp = await asyncio.wait_for(
                self.context.llm_generate(
                    prompt=prompt,
                    system_prompt=system,
                    max_tokens=400,
                    chat_provider_id=pid,
                ),
                timeout=45,
            )
            text = (resp.completion_text or "").strip() if resp else ""
            text = re.sub(r"^```(?:json)?|```$", "", text, flags=re.M).strip()
            match = re.search(r"\{.*\}", text, re.S)
            summary = ""
            tags = []
            if match:
                try:
                    data = json.loads(match.group(0))
                    summary = str(data.get("summary") or "").strip()
                    tags = [
                        str(tag).strip().lstrip("#")
                        for tag in (data.get("tags") or [])
                        if str(tag).strip()
                    ]
                except Exception:
                    pass
            if not summary:
                summary = text
            summary = " ".join(summary.split())[:600]
            if summary:
                return summary, tags[:5]
        except Exception as exc:
            logger.warning(f"[douyin] 视频摘要生成失败: {exc}")
        return fallback, ["待补摘要"]

    async def _remember_video(
        self, link: str, source: str = "owner", conversation_id: str = ""
    ) -> None:
        if self._video_memory is None:
            return
        aweme_id = self._client.extract_aweme_id(link)
        if not aweme_id:
            return
        existing = self._video_memory.get(aweme_id)
        if existing and existing.get("summary"):
            return
        meta = {}
        try:
            async with self._client._lock:
                meta = await self._client.extract_video_meta(link) or {}
        except Exception as exc:
            logger.warning(f"[douyin] 视频记忆抓取失败: {exc}")
        title = str(meta.get("title") or "").strip()
        desc = str(meta.get("description") or "").strip() or title
        author = str(meta.get("author") or "").strip()
        cover = str(meta.get("cover") or "").strip()
        summary, tags = await self._llm_video_summary(title, desc, author)
        if not summary:
            return
        self._video_memory.upsert({
            "aweme_id": aweme_id,
            "title": title or desc[:60] or aweme_id,
            "author": author,
            "link": link,
            "cover": cover,
            "source": source,
            "summary": summary,
            "tags": tags,
            "raw_desc": desc,
        })
        logger.info(f"[douyin] 视频记忆已保存：{title[:30] or aweme_id} ({source})")

    def _build_video_memory_hint(self, text: str) -> str:
        if self._video_memory is None:
            return ""
        trigger_words = (
            "视频", "那个", "上次", "记得", "刷到", "看过", "发给", "链接", "抖音",
        )
        if not any(word in (text or "") for word in trigger_words):
            return ""
        query = text or ""
        for word in trigger_words:
            query = query.replace(word, " ")
        query = query.strip()
        items = (
            self._video_memory.search(query, 2)
            if query
            else self._video_memory.recent(2)
        )
        if not items:
            return ""
        lines = ["你记得这些视频（只对主人说，不要生硬背诵）："]
        for item in items:
            summary = str(item.get("summary") or "").strip()
            if len(summary) > 300:
                summary = summary[:300] + "…"
            lines.append(
                f"- 《{item.get('title') or '视频'}》"
                f"（{item.get('author') or ''}）：{summary}"
            )
        self._video_memory.mark_recalled(
            [str(item.get("aweme_id")) for item in items if item.get("aweme_id")]
        )
        lines.append("如果主人问起，可以自然提起；记不清就说记不清，不要编。")
        return "\n".join(lines)

    async def _video_memory_loop(self) -> None:
        await asyncio.sleep(90)
        while True:
            try:
                if self._cfg_get("video_memory_enabled", True) and self._cfg_get(
                    "video_memory_history_sync", False
                ):
                    await self._sync_video_history()
            except Exception as exc:
                logger.warning(f"[douyin] 视频记忆同步异常: {exc}")
            interval = max(
                3600,
                int(self._cfg_get("video_memory_history_interval", 21600) or 21600),
            )
            await asyncio.sleep(interval)

    async def _sync_video_history(self) -> None:
        if self._video_memory is None:
            return
        page = self._browser.page
        if page is None:
            return
        async with self._client._lock:
            if "douyin.com" not in (page.url or ""):
                await self._browser.navigate("https://www.douyin.com")
                await asyncio.sleep(3)
            items = await self._client.fetch_history_api(20)
        daily_limit = max(
            0, min(int(self._cfg_get("video_memory_daily_limit", 10) or 10), 30)
        )
        remaining = daily_limit - self._video_daily_count()
        if remaining <= 0:
            return
        for item in items:
            if remaining <= 0:
                break
            aweme_id = str(item.get("aweme_id") or "").strip()
            if not aweme_id or self._video_memory.exists(aweme_id):
                continue
            title = str(item.get("desc") or "").strip()
            author_obj = item.get("author") or {}
            author = str(author_obj.get("nickname") or "").strip()
            author_sec = str(author_obj.get("sec_uid") or "").strip()
            video_obj = item.get("video") or {}
            cover = ""
            cover_list = (video_obj.get("cover") or {}).get("url_list") or []
            if cover_list:
                cover = str(cover_list[0])
            summary, tags = await self._llm_video_summary(title, title, author)
            if not summary:
                continue
            self._video_memory.upsert({
                "aweme_id": aweme_id,
                "title": title or aweme_id,
                "author": author,
                "author_sec_uid": author_sec,
                "link": f"https://www.douyin.com/video/{aweme_id}",
                "cover": cover,
                "source": "history",
                "summary": summary,
                "tags": tags,
                "raw_desc": title,
            })
            self._video_daily_bump()
            remaining -= 1
            await asyncio.sleep(1)
        logger.info(
            f"[douyin] 观看历史同步完成，今日摘要 {self._video_daily_count()} 条"
        )

    async def api_reply_comment(self):
        err = await self._require_login()
        if err:
            return err
        try:
            payload = await request.json(default={})
        except Exception:
            payload = {}
        if not isinstance(payload, dict):
            return error_response("请求体必须是 JSON 对象", status_code=400)
        video_url = str(payload.get("video_url") or "").strip()
        target_text = str(payload.get("target_text") or "").strip()
        reply_text = str(payload.get("reply_text") or "").strip()
        if not video_url or not target_text or not reply_text:
            return error_response(
                "缺少 video_url/target_text/reply_text", status_code=400
            )
        dry_run = bool(
            payload.get(
                "dry_run",
                self._cfg_get("comment_reply_dry_run", True),
            )
        )
        ok, reason = self._comment_guard.check(
            video_url, target_text, reply_text
        )
        if not ok:
            return error_response(reason, status_code=400)
        try:
            ok, msg = await self._client.reply_to_comment(
                video_url, target_text, reply_text, dry_run=dry_run
            )
        except Exception as exc:
            logger.exception(f"[douyin] 回复评论异常: {exc}")
            return error_response(f"回复失败：{exc}", status_code=500)
        if ok and not dry_run:
            self._comment_guard.record(
                video_url, target_text, reply_text
            )
        return json_response(
            {"ok": ok, "dry_run": dry_run, "message": msg}
        )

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

    async def api_debug_messages(self):
        page = self._browser.page
        if page is None:
            return error_response("浏览器未启动", status_code=400)
        try:
            info = await page.evaluate(
                """() => {
                    const nodes = [];
                    for (const el of document.querySelectorAll('*')) {
                        const cls = String(el.className || '');
                        if (/conversation|session|chat|message|msg|item/i.test(cls)) {
                            nodes.push({
                                tag: el.tagName,
                                cls: cls.slice(0, 120),
                                text: (el.innerText || '').slice(0, 80),
                            });
                            if (nodes.length >= 100) break;
                        }
                    }
                    const readUsers = (root) => Array.from(
                        root.querySelectorAll("a[href*='/user/']")
                    ).slice(0, 6).map(a => ({
                        href: a.getAttribute('href') || '',
                        text: (a.innerText || '').trim().slice(0, 40),
                    }));
                    const items = Array.from(
                        document.querySelectorAll("div[class*='conversationConversationItemwrapper']")
                    ).slice(0, 12).map(el => ({
                        text: (el.innerText || '').slice(0, 120),
                        users: readUsers(el),
                        html: (el.outerHTML || '').slice(0, 500),
                    }));
                    return {
                        url: location.href,
                        title: document.title,
                        body: (document.body.innerText || '').slice(0, 2000),
                        nodes,
                        items,
                        userLinks: readUsers(document),
                    };
                }"""
            )
            return json_response(info)
        except Exception as exc:
            logger.exception(f"[douyin] 调试 DOM 失败: {exc}")
            return error_response(f"读取 DOM 失败：{exc}", status_code=500)

    async def api_debug_notice(self):
        """调试：用一条假通知跑通知守望挡位，默认不发通知。"""
        err = await self._require_login()
        if err:
            return err
        try:
            payload = await request.json(default={})
        except Exception:
            payload = {}
        ntype = int(payload.get("type", 45) or 45)
        text = str(payload.get("text") or "测试 @ 你")
        nick = str(payload.get("nickname") or "测试用户")
        aweme_id = str(payload.get("aweme_id") or "")
        mode = payload.get("mode")
        mode = int(mode) if mode is not None else None
        dry_run = bool(payload.get("dry_run", True))
        notice = {
            "type": ntype,
            "nid_str": f"debug-{int(time.time())}",
            "create_time": int(time.time()),
            "aweme_id": aweme_id,
            "comment": {
                "comment": {
                    "cid": "debugcid",
                    "text": text,
                    "aweme_id": aweme_id,
                    "user": {"nickname": nick, "sec_uid": "debug"},
                }
            },
        }
        try:
            message = await self._handle_notice(notice, mode=mode, dry_run=dry_run)
            return json_response({
                "ok": True,
                "message": message,
                "dry_run": dry_run,
                "mode": mode,
            })
        except Exception as exc:
            logger.exception(f"[douyin] 调试通知守望失败: {exc}")
            return error_response(f"调试失败：{exc}", status_code=500)

    async def api_debug_video_memory(self):
        """调试：对一条视频链接生成并保存记忆摘要。"""
        err = await self._require_login()
        if err:
            return err
        try:
            payload = await request.json(default={})
        except Exception:
            payload = {}
        link = str(payload.get("link") or "").strip()
        if not link:
            return error_response("缺少 link", status_code=400)
        await self._remember_video(link, "debug")
        aweme_id = self._client.extract_aweme_id(link)
        item = (
            self._video_memory.get(aweme_id)
            if self._video_memory is not None and aweme_id
            else None
        )
        return json_response({"ok": bool(item), "item": item})

    async def api_debug_self(self):
        """用页面内 fetch 读取当前登录账号的 self 资料，确认登录的是谁。"""
        page = self._browser.page
        if page is None:
            return error_response("浏览器未启动", status_code=400)
        try:
            data = await page.evaluate(
                """async () => {
                    const urls = [
                        '/aweme/v1/web/user/profile/self/?device_platform=webapp&aid=6383&channel=channel_pc_web',
                        '/aweme/v1/web/im/user/info/?device_platform=webapp&aid=6383',
                    ];
                    const out = [];
                    for (const u of urls) {
                        try {
                            const r = await fetch(u, {credentials: 'include'});
                            const data = await r.json().catch(() => null);
                            const user = (data && data.user) || null;
                            out.push({
                                url: u,
                                status: r.status,
                                status_code: data && data.status_code,
                                user: user ? {
                                    nickname: user.nickname,
                                    sec_uid: user.sec_uid,
                                    unique_id: user.unique_id,
                                    short_id: user.short_id,
                                    uid: user.uid,
                                    follower_count: user.follower_count,
                                    aweme_count: user.aweme_count,
                                    total_favorited: user.total_favorited,
                                } : null,
                            });
                        } catch (e) {
                            out.push({url: u, error: String(e)});
                        }
                    }
                    return out;
                }"""
            )
            return json_response({"results": data})
        except Exception as exc:
            logger.exception(f"[douyin] 调试 self 失败: {exc}")
            return error_response(f"读取失败：{exc}", status_code=500)

    async def api_debug_open(self):
        """调试：打开指定会话并返回消息区/输入框状态。?name=会话名"""
        err = await self._require_login()
        if err:
            return err
        name = request.query.get("name", "").strip()
        if not name:
            return error_response("缺少 name 参数", status_code=400)
        try:
            ok = await self._client.open_conversation(name)
            page = self._browser.page
            info = await page.evaluate(
                """() => {
                    const panes = Array.from(document.querySelectorAll(
                        "[class*='messageMessageList'], [class*='messageMsgInput'], [contenteditable='true'], textarea"
                    )).slice(0, 8).map(el => ({
                        tag: el.tagName,
                        cls: String(el.className || '').slice(0, 100),
                    }));
                    return {
                        url: location.href,
                        panes,
                        body: (document.body.innerText || '').slice(0, 800),
                    };
                }"""
            )
            info["ok"] = ok
            info["name"] = name
            return json_response(info)
        except Exception as exc:
            logger.exception(f"[douyin] 调试打开会话失败: {exc}")
            return error_response(f"打开失败：{exc}", status_code=500)

    async def api_debug_restart_browser(self):
        """调试：整只浏览器重启并恢复登录态，回到私信页。"""
        async with self._client._lock:
            try:
                await self._browser._safe_stop()
            except Exception as exc:
                logger.warning(f"[douyin] 停止浏览器失败: {exc}")
            try:
                await self._browser.start()
                await self._browser.navigate("https://www.douyin.com/chat")
                await asyncio.sleep(3)
                ok = await self._real_auth()
                return json_response({
                    "ok": bool(ok),
                    "url": self._browser.page.url if self._browser.page else "",
                    "pages": [p.url for p in self._browser._pages],
                })
            except Exception as exc:
                logger.exception(f"[douyin] 重启浏览器失败: {exc}")
                return error_response(f"重启失败：{exc}", status_code=500)

    async def api_debug_comment_reply(self):
        """调试：生成一条评论回复并过风控，不发出去。"""
        text = (request.query.get("text", "") or "").strip()
        video = (request.query.get("video", "") or "").strip()
        if not text:
            return error_response("缺少 text 参数", status_code=400)
        try:
            max_chars = int(self._cfg_get("comment_auto_reply_max_chars", 60) or 60)
            reply = await self._llm_comment_reply(text, video or "（未提供）", max_chars)
            ok, why = self._comment_guard.check(video, text, reply)
            return json_response({
                "comment": text,
                "reply": reply,
                "guard_ok": ok,
                "guard_reason": why,
            })
        except Exception as exc:
            logger.exception(f"[douyin] 调试评论回复失败: {exc}")
            return error_response(f"生成失败：{exc}", status_code=500)

    async def api_debug_click(self):
        """调试：直接对第一个会话做坐标点击，返回命中元素和切换结果。"""
        page = self._browser.page
        if page is None:
            return error_response("浏览器未启动", status_code=400)
        data = {"url": page.url}
        try:
            await page.bring_to_front()
            item = await page.query_selector("[data-e2e='conversation-item']")
            if item is None:
                return json_response({**data, "error": "没有会话项"})
            data["before"] = await page.evaluate(
                """() => {
                    const items = Array.from(document.querySelectorAll("[data-e2e='conversation-item']"));
                    const it = items[0];
                    const r = it.getBoundingClientRect();
                    const x = r.left + r.width / 2, y = r.top + r.height / 2;
                    const top = document.elementFromPoint(x, y);
                    return {
                        count: items.length,
                        classes: items.map(e => String(e.className || '')),
                        rect: {x: r.left, y: r.top, w: r.width, h: r.height},
                        point: {x, y},
                        top: top ? {tag: top.tagName, cls: String(top.className || '').slice(0,120)} : null,
                        stack: document.elementsFromPoint(x, y).slice(0, 8).map(e => ({
                            tag: e.tagName, cls: String(e.className || '').slice(0,100)
                        })),
                        attrs: Array.from(it.attributes).map(a => [a.name, a.value]),
                        html: (it.outerHTML || '').slice(0, 1800),
                        hasFocus: document.hasFocus(),
                        visibility: document.visibilityState,
                    };
                }"""
            )
            box = await item.bounding_box()
            if not box:
                return json_response({**data, "error": "没有 bounding box"})
            await page.mouse.click(box["x"] + box["width"] / 2, box["y"] + box["height"] / 2)
            await asyncio.sleep(2)
            data["after_mouse"] = await page.evaluate(
                """() => {
                    const items = Array.from(document.querySelectorAll("[data-e2e='conversation-item']"));
                    return {
                        classes: items.map(e => String(e.className || '')),
                        panes: document.querySelectorAll("[class*='messageMessageListwrapper']").length,
                    };
                }"""
            )
            # 再试 JS click
            await item.evaluate("el => el.click()")
            await asyncio.sleep(2)
            data["after_js"] = await page.evaluate(
                """() => {
                    const items = Array.from(document.querySelectorAll("[data-e2e='conversation-item']"));
                    return {
                        classes: items.map(e => String(e.className || '')),
                        panes: document.querySelectorAll("[class*='messageMessageListwrapper']").length,
                    };
                }"""
            )
            data["after_events"] = await page.evaluate(
                """async () => {
                    const items = Array.from(document.querySelectorAll("[data-e2e='conversation-item']"));
                    const it = items[0];
                    if (!it) return {error: 'no item'};
                    const title = it.querySelector("[class~='conversationConversationItemtitle']") || it;
                    const r = title.getBoundingClientRect();
                    const opts = {
                        bubbles: true, cancelable: true, composed: true, button: 0,
                        clientX: r.left + r.width / 2, clientY: r.top + r.height / 2,
                        view: window,
                    };
                    const seq = ['pointerover', 'pointerenter', 'pointerdown', 'mousedown',
                                 'pointerup', 'mouseup', 'click'];
                    for (const type of seq) {
                        const Ev = type.startsWith('pointer') ? PointerEvent : MouseEvent;
                        try { title.dispatchEvent(new Ev(type, opts)); } catch (e) {}
                    }
                    await new Promise(res => setTimeout(res, 1500));
                    return {
                        classes: items.map(e => String(e.className || '')),
                        panes: document.querySelectorAll("[class*='messageMessageListwrapper']").length,
                    };
                }"""
            )
            try:
                await item.evaluate("el => el.focus()")
                await page.keyboard.press("Enter")
                await asyncio.sleep(1.5)
            except Exception:
                pass
            data["after_keyboard"] = await page.evaluate(
                """() => {
                    const items = Array.from(document.querySelectorAll("[data-e2e='conversation-item']"));
                    return {
                        classes: items.map(e => String(e.className || '')),
                        panes: document.querySelectorAll("[class*='messageMessageListwrapper']").length,
                    };
                }"""
            )
            data["pages"] = [p.url for p in self._browser._pages]
        except Exception as exc:
            logger.exception(f"[douyin] 调试点击失败: {exc}")
            data["error"] = str(exc)
        return json_response(data)

    async def api_debug_process(self):
        """调试：立即读取并处理指定会话最新一条消息（会正常回复）。?name=会话名"""
        err = await self._require_login()
        if err:
            return err
        name = request.query.get("name", "").strip()
        if not name:
            return error_response("缺少 name 参数", status_code=400)
        try:
            async with self._client._lock:
                msg = await self._client._read_latest_message(
                    {"id": name, "name": name}
                )
            if msg is None:
                return json_response({"ok": False, "error": "没读到消息"})
            if msg.is_self:
                return json_response({
                    "ok": False,
                    "skipped": "self",
                    "content": msg.content,
                })
            await self._handle_message(msg)
            return json_response({
                "ok": True,
                "content": msg.content,
                "images": len(msg.images),
            })
        except Exception as exc:
            logger.exception(f"[douyin] 调试处理消息失败: {exc}")
            return error_response(f"处理失败：{exc}", status_code=500)

    async def api_accounts(self):
        """多账号档案列表。"""
        return json_response({"accounts": self._browser.list_accounts()})

    async def api_accounts_save(self):
        """保存当前登录态为账号档案。POST {name}"""
        try:
            body = await request.json()
        except Exception:
            body = {}
        name = (body.get("name") or "").strip()
        if not name:
            return error_response("缺少 name", status_code=400)
        meta = {}
        try:
            profile = await self._client.fetch_my_profile()
            if profile:
                meta = {
                    "nickname": profile.get("nickname") or "",
                    "sec_uid": profile.get("sec_uid") or "",
                }
        except Exception as exc:
            logger.warning(f"[douyin] 保存账号时读取资料失败: {exc}")
        ok, msg = self._browser.save_account(name, meta)
        return json_response({"ok": ok, "message": msg})

    async def api_accounts_switch(self):
        """切换账号档案。POST {name}；会重启浏览器，可能短暂掉线。"""
        try:
            body = await request.json()
        except Exception:
            body = {}
        name = (body.get("name") or "").strip()
        if not name:
            return error_response("缺少 name", status_code=400)
        try:
            async with self._client._lock:
                ok, msg = await self._browser.switch_account(name)
            if ok:
                try:
                    await self._browser.navigate("https://www.douyin.com/chat")
                except Exception:
                    pass
            return json_response({"ok": ok, "message": msg})
        except Exception as exc:
            logger.exception(f"[douyin] 切换账号失败: {exc}")
            return error_response(f"切换失败：{exc}", status_code=500)

    async def api_accounts_delete(self):
        """删除账号档案。POST {name}"""
        try:
            body = await request.json()
        except Exception:
            body = {}
        name = (body.get("name") or "").strip()
        if not name:
            return error_response("缺少 name", status_code=400)
        ok, msg = self._browser.delete_account(name)
        return json_response({"ok": ok, "message": msg})

    async def api_send_image(self):
        """发送图片私信。POST {path} 或 {data_b64, filename, conversation?}"""
        import base64
        import tempfile

        err = await self._require_login()
        if err:
            return err
        try:
            body = await request.json()
        except Exception:
            body = {}
        conv = (body.get("conversation") or "").strip() or None
        path = (body.get("path") or "").strip()
        tmp_path = ""
        try:
            if not path and body.get("data_b64"):
                raw = base64.b64decode(str(body["data_b64"]), validate=False)
                if len(raw) > 20 * 1024 * 1024:
                    return error_response("图片超过 20MB", status_code=400)
                filename = os.path.basename(str(body.get("filename") or "upload.png"))
                if not filename.lower().endswith((".jpg", ".jpeg", ".png", ".gif")):
                    return error_response("只支持 jpg/jpeg/png/gif", status_code=400)
                out_dir = os.path.join(self._data_dir, "outbox")
                os.makedirs(out_dir, exist_ok=True)
                tmp_path = os.path.join(out_dir, filename)
                with open(tmp_path, "wb") as f:
                    f.write(raw)
                path = tmp_path
            if not path:
                return error_response("缺少 path 或 data_b64", status_code=400)
            ok, msg = await self._client.send_image(path, conversation_id=conv)
            return json_response({"ok": ok, "message": msg})
        except Exception as exc:
            logger.exception(f"[douyin] 发送图片失败: {exc}")
            return error_response(f"发送图片失败：{exc}", status_code=500)
        finally:
            if tmp_path:
                try:
                    os.remove(tmp_path)
                except Exception:
                    pass

    async def api_send(self):
        """手动发送私信。POST {text, conversation?}"""
        err = await self._require_login()
        if err:
            return err
        try:
            body = await request.json()
        except Exception:
            body = {}
        text = (body.get("text") or "").strip()
        conv = (body.get("conversation") or "").strip() or None
        if not text:
            return error_response("缺少 text 参数", status_code=400)
        try:
            ok = await self._client.send_message(text, conversation_id=conv)
            return json_response({"ok": ok, "conversation": conv or "current"})
        except Exception as exc:
            logger.exception(f"[douyin] 手动发送失败: {exc}")
            return error_response(f"发送失败：{exc}", status_code=500)

    async def api_debug_input(self):
        """调试：在私信输入框打字但不发送，返回输入区按钮结构。?name=会话名"""
        err = await self._require_login()
        if err:
            return err
        name = request.query.get("name", "").strip()
        if not name:
            return error_response("缺少 name 参数", status_code=400)
        page = self._browser.page
        if page is None:
            return error_response("浏览器未启动", status_code=400)
        ok = await self._client.open_conversation(name)
        info = {"ok": ok}
        try:
            box = await page.query_selector("div[contenteditable='true']")
            if box is None:
                box = await page.query_selector("textarea")
            if box is None:
                return json_response({**info, "error": "找不到输入框"})
            await box.click()
            await page.keyboard.type("测试", delay=40)
            await asyncio.sleep(0.6)
            info.update(
                await page.evaluate(
                    """() => {
                        const root = document.querySelector("[class*='messageMsgInput']");
                        if (!root) return {error: 'no input root'};
                        const items = [];
                        for (const el of root.querySelectorAll('*')) {
                            const cls = String(el.className || '');
                            const tag = el.tagName;
                            const role = el.getAttribute('role') || '';
                            const label = el.getAttribute('aria-label') || el.getAttribute('title') || '';
                            const text = (el.innerText || '').trim().slice(0, 30);
                            const hasSvg = !!el.querySelector(':scope > svg');
                            if (hasSvg || tag === 'BUTTON' || role === 'button' || /send|submit/i.test(cls + ' ' + label)) {
                                items.push({
                                    tag, cls: cls.slice(0, 120), role, label, text, hasSvg,
                                    html: (el.outerHTML || '').slice(0, 400),
                                });
                            }
                        }
                        return {items: items.slice(0, 30), rootHtml: (root.outerHTML || '').slice(0, 2500)};
                    }"""
                )
            )
            # 清空输入框，避免残留
            await box.click()
            await page.keyboard.press("Control+A")
            await page.keyboard.press("Backspace")
        except Exception as exc:
            logger.exception(f"[douyin] 调试输入失败: {exc}")
            info["error"] = str(exc)
        return json_response(info)

    async def api_debug_reply(self):
        """调试：只生成回复不发出去。?text=...&conv=会话名"""
        err = await self._require_login()
        if err:
            return err
        text = (request.query.get("text", "") or "").strip()
        conv = (request.query.get("conv", "") or "").strip()
        if not text:
            return error_response("缺少 text 参数", status_code=400)
        try:
            ctx = ""
            if self._cfg_get("bridge_enabled", True):
                ctx = self._flow_context(
                    f"douyin:{conv}" if conv else "douyin:debug",
                    exclude=text,
                )
            reply = await self._llm_reply(
                text,
                ctx,
                int(self._cfg_get("max_reply_len", 500) or 500),
            )
            return json_response({
                "text": text,
                "conversation": conv,
                "reply": reply,
                "parts": self._split_human_reply(reply or "", max_parts=2),
            })
        except Exception as exc:
            logger.exception(f"[douyin] 调试生成回复失败: {exc}")
            return error_response(f"生成失败：{exc}", status_code=500)

    async def api_debug_files(self):
        """调试：列出私信输入区的文件上传控件。?name=会话名"""
        err = await self._require_login()
        if err:
            return err
        name = request.query.get("name", "").strip()
        page = self._browser.page
        if page is None:
            return error_response("浏览器未启动", status_code=400)
        ok = False
        if name:
            ok = await self._client.open_conversation(name)
        try:
            data = await page.evaluate(
                """() => {
                    const out = [];
                    for (const el of document.querySelectorAll("input[type='file']")) {
                        out.push({
                            accept: el.getAttribute('accept') || '',
                            multiple: !!el.multiple,
                            cls: String(el.className || '').slice(0, 120),
                            hidden: el.hidden || getComputedStyle(el).display === 'none',
                            parent: el.parentElement ? String(el.parentElement.className || '').slice(0, 120) : '',
                        });
                    }
                    return {items: out, url: location.href};
                }"""
            )
            data["ok"] = ok
            return json_response(data)
        except Exception as exc:
            logger.exception(f"[douyin] 调试文件控件失败: {exc}")
            return error_response(f"读取失败：{exc}", status_code=500)

    async def api_debug_flush_input(self):
        """调试：把当前输入框里残留的文字发出去。?name=会话名"""
        err = await self._require_login()
        if err:
            return err
        name = (request.query.get("name", "") or "").strip()
        page = self._browser.page
        if page is None:
            return error_response("浏览器未启动", status_code=400)
        try:
            if name:
                await self._client.open_conversation(name)
            box = await page.query_selector("div[contenteditable='true']")
            if box is None:
                box = await page.query_selector("textarea")
            if box is None:
                return error_response("找不到输入框", status_code=400)
            before = await box.evaluate(
                "el => el.value !== undefined ? el.value : (el.innerText || '')"
            )
            before_clean = (before or "").replace("\u200b", "").strip()
            if before_clean:
                await box.click()
                await asyncio.sleep(0.3)
                btn = await page.query_selector("[class*='publishBtn']")
                if btn:
                    await btn.click()
                else:
                    await page.keyboard.press("Enter")
                await asyncio.sleep(1.5)
            after = await box.evaluate(
                "el => el.value !== undefined ? el.value : (el.innerText || '')"
            )
            after_clean = (after or "").replace("\u200b", "").strip()
            return json_response({
                "ok": not after_clean,
                "before": before_clean[:200],
                "after": after_clean[:200],
            })
        except Exception as exc:
            logger.exception(f"[douyin] 冲刷输入框失败: {exc}")
            return error_response(f"发送失败：{exc}", status_code=500)

    async def api_debug_recent(self):
        """调试：查看会话最新消息和连续用户消息合并结果。?name=会话名"""
        err = await self._require_login()
        if err:
            return err
        name = (request.query.get("name", "") or "").strip()
        if not name:
            return error_response("缺少 name", status_code=400)
        try:
            async with self._client._lock:
                msg = await self._client._read_latest_message(
                    {"id": name, "name": name}
                )
            if msg is None:
                return json_response({"ok": False, "error": "没读到消息"})
            return json_response({
                "ok": True,
                "content": msg.content,
                "recent_user": (msg.raw or {}).get("recent_user") or [],
                "is_self": msg.is_self,
            })
        except Exception as exc:
            logger.exception(f"[douyin] 调试最近消息失败: {exc}")
            return error_response(f"读取失败：{exc}", status_code=500)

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
            # 与私信轮询共用一把锁，避免两边同时导航导致 ERR_ABORTED
            async with self._client._lock:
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
            async with self._client._lock:
                sec_uid = await self._client.fetch_my_sec_uid()
                if not sec_uid:
                    return error_response("无法定位自己的主页", status_code=500)
                works = await self._client.fetch_user_works_tab(sec_uid, tab, n)
            return json_response({"tab": tab, "works": works, "total": len(works)})
        except Exception as exc:
            logger.exception(f"[douyin] WUI 我的{tab}异常: {exc}")
            return error_response(f"抓取出错：{exc}", status_code=500)

    async def api_update_profile(self):
        """修改昵称。POST {nickname: 新昵称, dry_run?: bool}"""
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
        if len(nickname) > 20:
            return error_response("昵称最多 20 个字", status_code=400)
        dry_run = bool(body.get("dry_run"))
        try:
            ok, msg = await self._client.update_my_nickname(nickname, dry_run=dry_run)
            return json_response({
                "ok": ok,
                "message": msg,
                "nickname": nickname,
                "dry_run": dry_run,
            })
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

    @filter.llm_tool(name="dy_reply_comment")
    async def dy_reply_comment(
        self,
        event: AstrMessageEvent,
        video_url: str,
        target_text: str,
        reply_text: str,
    ) -> str:
        """回复抖音视频下包含关键词的评论。

        Args:
            video_url(string): 视频链接。
            target_text(string): 要回复的评论关键词或原文片段。
            reply_text(string): 回复内容，建议 60 字以内，不要带链接和联系方式。
        """
        if not self._browser.is_authenticated:
            return "还没登录抖音，先 /抖音登录 扫码。"
        link = self._extract_video_link(video_url)
        if not link:
            return "这个链接看起来不是抖音视频链接。"
        ok, reason = self._comment_guard.check(
            link, target_text, reply_text
        )
        if not ok:
            return f"风控拦截：{reason}"
        dry_run = bool(self._cfg_get("comment_reply_dry_run", True))
        try:
            ok, msg = await self._client.reply_to_comment(
                link, target_text, reply_text, dry_run=dry_run
            )
        except Exception as exc:
            logger.exception(f"[douyin] 回评异常: {exc}")
            return f"回评出错：{exc}"
        if ok and not dry_run:
            self._comment_guard.record(link, target_text, reply_text)
        return ("✅ " if ok else "❌ ") + msg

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
    @filter.llm_tool(name="dy_share_video")
    async def dy_share_video(self, event: AstrMessageEvent, query: str = ""):
        """搜索一条抖音视频并分享给用户（关键词或视频链接）。

        当用户说“给我分享个抖音视频/找个视频看看/分享这个视频”时调用。
        query 可以是关键词（如“猫”“美食”），也可以直接是抖音视频链接。

        Args:
            query (string): 搜索关键词或抖音视频链接

        Returns:
            视频标题、作者和链接文本。
        """
        query = (query or "").strip()
        if not query:
            return "缺少搜索关键词或视频链接。"
        try:
            card = await self._build_share_card(query)
            if not card or not card.get("link"):
                return f"没找到和「{query}」相关的视频，换个关键词试试。"
            parts = [f"给你分享一个抖音视频：{card.get('title') or '抖音视频'}"]
            if card.get("author"):
                parts.append(f"作者：{card['author']}")
            parts.append(str(card["link"]))
            return "\n".join(parts)
        except Exception as exc:
            logger.exception(f"[douyin] 工具分享视频失败: {exc}")
            return f"分享失败：{exc}"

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
