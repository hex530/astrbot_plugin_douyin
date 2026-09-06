"""抖音插件 - 互动养号引擎模块

从 douyin-nurture 移植并适配插件架构：
- 复用插件 BrowserManager 的浏览器与登录态（不重复扫码）
- 保留拟人化互动：点赞/评论/关注/收藏/分享/观看
- 页面状态检测、验证码冷却、弹窗关闭、互动重试
- 提供 start / stop / status 接口给插件主入口调用
"""

from __future__ import annotations

import asyncio
import json
import logging
import os
import random
import time
from dataclasses import dataclass, field
from datetime import datetime
from pathlib import Path
from typing import Optional

logger = logging.getLogger("douyin.nurture")

DOUYIN_URL = "https://www.douyin.com"
ELEMENT_TIMEOUT = 15000
NAVIGATION_TIMEOUT = 30000

INTERACTION_RETRY_COUNT = 3
INTERACTION_RETRY_DELAY = 2.0

USER_AGENTS = [
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Windows NT 10.0; Win64; x64) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/130.0.0.0 Safari/537.36",
    "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) AppleWebKit/537.36 (KHTML, like Gecko) Chrome/131.0.0.0 Safari/537.36",
]

VIEWPORTS = [
    {"width": 1440, "height": 900},
    {"width": 1366, "height": 768},
    {"width": 1536, "height": 864},
]

PAGE_ZOOM = 0.85

COMMENT_CORPUS = {
    "praise": {
        "weight": 30,
        "comments": ["太棒了！", "好厉害！", "学到了", "绝了", "太赞了", "这也太牛了吧", "厉害厉害", "高手在民间", "太强了", "真的绝了", "厉害了", "太有才了", "佩服佩服"],
        "templates": ["{keyword}太厉害了", "这个{keyword}绝了", "{keyword}学到了"],
    },
    "emotion": {
        "weight": 20,
        "comments": ["感动到了", "看哭了", "太暖心了", "破防了", "泪目了", "太感人了", "心都化了"],
        "templates": ["看{keyword}看哭了", "{keyword}破防了"],
    },
    "funny": {
        "weight": 20,
        "comments": ["哈哈哈笑死", "笑不活了", "太搞笑了", "笑出猪叫", "哈哈哈哈", "笑死我了", "太逗了"],
        "templates": ["{keyword}笑死我了", "看{keyword}笑不活了"],
    },
    "curious": {
        "weight": 15,
        "comments": ["这是在哪里呀", "求教程", "怎么做到的", "求分享", "在哪买的", "什么牌子", "求链接", "怎么弄的"],
        "templates": ["{keyword}怎么做到的", "求{keyword}教程"],
    },
    "agree": {
        "weight": 10,
        "comments": ["说得太对了", "深有同感", "就是就是", "没错没错", "赞同", "确实如此", "说到心坎里了"],
        "templates": ["{keyword}说得太对了", "对{keyword}深有同感"],
    },
    "encourage": {
        "weight": 5,
        "comments": ["加油！", "继续努力", "支持你", "冲冲冲", "未来可期", "越来越好", "坚持住"],
        "templates": [],
    },
    "serendipity": {
        "weight": 5,
        "comments": ["刷到了", "大数据推给我了", "缘分啊", "又刷到了", "首页推的", "推荐给我的"],
        "templates": [],
    },
}

POPUP_DISMISS_TEXTS = ["我知道了", "关闭", "跳过", "下一步", "不再提示", "以后再说", "暂不"]

CAPTCHA_INDICATORS = [
    "[class*='captcha']", "[class*='slider-verify']",
    "[class*='puzzle-verify']", "[class*='verify-bar']",
    "[class*='captcha-verify']", "[class*='secsdk-captcha']",
    "iframe[src*='captcha']", "[class*='captcha_container']",
]

LIKE_SELECTORS = [
    "[data-e2e='video-player-digg']",
    "[data-e2e='feed-like-icon']",
    "[data-e2e='like-button']",
    "[class*='likeicon']",
    "[class*='digg']",
    "[class*='heart']",
    "[class*='praise']",
    "[class*='xgplayer-digg']",
]

COLLECT_SELECTORS = [
    "[data-e2e='video-player-collect']",
    "[data-e2e='feed-collect-icon']",
    "[data-e2e='collect-button']",
    "[class*='collecticon']",
    "[class*='star'] [class*='icon']",
    "[class*='bookmark'] [class*='icon']",
    "[class*='favorite'] [class*='icon']",
    "[class*='xgplayer-collect']",
]

COMMENT_BTN_SELECTORS = [
    "[data-e2e='feed-comment-icon']",
    "[data-e2e='video-player-comment']",
    "[data-e2e='comment-button']",
    "[class*='commenticon']",
    "[class*='comment'] [class*='icon']",
]

FOLLOW_SELECTORS = [
    "[data-e2e='feed-follow-icon']",
    "[data-e2e='follow-button']",
    "[class*='followicon']",
    "[class*='follow'] button",
    "[class*='controls-follow']",
]

SHARE_SELECTORS = [
    "[data-e2e='video-player-share']",
    "[data-e2e='feed-share-icon']",
    "[data-e2e='share-button']",
    "[class*='shareicon']",
]

NEXT_VIDEO_SELECTORS = [
    "[data-e2e='video-switch-next-arrow']",
    "[class*='switch-next']",
    "[class*='next-arrow']",
    "[class*='player-next']",
]

COMMENT_INPUT_SELECTORS = [
    "[class*='comment-input'] textarea",
    "[class*='comment'] textarea",
    "[class*='comment'] [contenteditable='true']",
    "textarea[placeholder*='评论']",
    "textarea[placeholder*='说点什么']",
    "[class*='comment'] input",
    "[contenteditable='true'][class*='editor']",
]

COMMENT_SEND_SELECTORS = [
    "[class*='comment'] button:has-text('发送')",
    "[class*='comment'] button:has-text('发布')",
    "button:has-text('发送')",
    "button:has-text('发布')",
    "[class*='submit']",
    "[class*='comment-send']",
]


@dataclass
class NurtureConfig:
    """养号互动配置（从插件配置构建）。"""
    enabled: bool = True
    duration: int = 30
    min_watch_time: int = 5
    max_watch_time: int = 30
    like_prob: float = 0.3
    comment_prob: float = 0.1
    follow_prob: float = 0.05
    collect_prob: float = 0.15
    share_prob: float = 0.03
    categories: list[str] = field(default_factory=lambda: ["生活", "美食", "旅行", "科技", "搞笑"])
    prefer_category_prob: float = 0.6
    min_action_delay: int = 1000
    max_action_delay: int = 5000
    pause_prob: float = 0.1
    pause_min_duration: int = 5000
    pause_max_duration: int = 20000
    scroll_back_prob: float = 0.05
    max_consecutive_likes: int = 5
    rest_after_max_likes: int = 60000
    max_likes_per_session: int = 50
    max_comments_per_session: int = 15
    max_follows_per_session: int = 8
    max_collects_per_session: int = 20
    max_shares_per_session: int = 5
    headless: bool = True

    @classmethod
    def from_cfg(cls, cfg_get, defaults: Optional[dict] = None) -> "NurtureConfig":
        """从插件配置读取器构建配置。"""
        d = defaults or {}
        cfg = cls()
        cfg.enabled = bool(cfg_get("nurture_enabled", d.get("enabled", True)))
        cfg.duration = int(cfg_get("nurture_duration", d.get("duration", 30)))
        cfg.like_prob = float(cfg_get("nurture_like_prob", d.get("like_prob", 0.3)))
        cfg.comment_prob = float(cfg_get("nurture_comment_prob", d.get("comment_prob", 0.1)))
        cfg.follow_prob = float(cfg_get("nurture_follow_prob", d.get("follow_prob", 0.05)))
        cfg.collect_prob = float(cfg_get("nurture_collect_prob", d.get("collect_prob", 0.15)))
        cfg.share_prob = float(cfg_get("nurture_share_prob", d.get("share_prob", 0.03)))
        cats = cfg_get("nurture_categories", d.get("categories", ""))
        if isinstance(cats, str) and cats.strip():
            cfg.categories = [c.strip() for c in cats.split(",") if c.strip()]
        elif isinstance(cats, list) and cats:
            cfg.categories = cats
        cfg.max_likes_per_session = int(cfg_get("nurture_max_likes", d.get("max_likes_per_session", 50)))
        cfg.max_comments_per_session = int(cfg_get("nurture_max_comments", d.get("max_comments_per_session", 15)))
        cfg.max_follows_per_session = int(cfg_get("nurture_max_follows", d.get("max_follows_per_session", 8)))
        cfg.max_collects_per_session = int(cfg_get("nurture_max_collects", d.get("max_collects_per_session", 20)))
        return cfg


@dataclass
class SessionStats:
    """一次养号会话的统计。"""
    is_running: bool = False
    start_time: float = 0.0
    end_time: float = 0.0
    videos_watched: int = 0
    videos_actually_switched: int = 0
    likes_given: int = 0
    likes_failed: int = 0
    comments_posted: int = 0
    comments_failed: int = 0
    follows_given: int = 0
    follows_failed: int = 0
    collects_given: int = 0
    collects_failed: int = 0
    shares_given: int = 0
    shares_failed: int = 0
    consecutive_likes: int = 0
    total_pause_time: int = 0
    popups_dismissed: int = 0
    exit_reason: str = ""
    errors_count: int = 0
    captcha_detected: int = 0
    page_states_detected: dict = field(default_factory=dict)
    interactions_detail: list = field(default_factory=list)

    def to_dict(self) -> dict:
        return {
            "is_running": self.is_running,
            "start_time": self.start_time,
            "end_time": self.end_time,
            "videos_watched": self.videos_watched,
            "videos_actually_switched": self.videos_actually_switched,
            "likes_given": self.likes_given,
            "likes_failed": self.likes_failed,
            "comments_posted": self.comments_posted,
            "comments_failed": self.comments_failed,
            "follows_given": self.follows_given,
            "follows_failed": self.follows_failed,
            "collects_given": self.collects_given,
            "collects_failed": self.collects_failed,
            "shares_given": self.shares_given,
            "shares_failed": self.shares_failed,
            "consecutive_likes": self.consecutive_likes,
            "total_pause_time": self.total_pause_time,
            "popups_dismissed": self.popups_dismissed,
            "exit_reason": self.exit_reason,
            "errors_count": self.errors_count,
            "captcha_detected": self.captcha_detected,
            "page_states_detected": self.page_states_detected,
            "interactions_detail": self.interactions_detail[-50:],
        }


class PageStateDetector:
    HOME = "HOME"
    PLAYER = "PLAYER"
    SEARCH = "SEARCH"
    SEARCH_PLAYER = "SEARCH_PLAYER"
    POPUP = "POPUP"
    LOGIN = "LOGIN"
    CAPTCHA = "CAPTCHA"
    UNKNOWN = "UNKNOWN"

    @staticmethod
    async def detect(page) -> str:
        try:
            anchors = await PageStateDetector._collect_anchors(page)
            return PageStateDetector._classify(anchors)
        except Exception:
            return PageStateDetector.UNKNOWN

    @staticmethod
    async def _collect_anchors(page) -> dict:
        return await page.evaluate("""() => {
            const result = {
                url: window.location.href,
                title: document.title,
                video_count: document.querySelectorAll('video').length,
                card_count: document.querySelectorAll('[class*="video-card"], [class*="feed-card"], [class*="recommend-card"], [class*="discover-video-card"], [class*="jingxuanvideocard"], [class*="waterfall"], [class*="search-result-card"]').length,
                has_search_input: !!document.querySelector('input[placeholder*="搜索"], [class*="search"] input'),
                has_login_ui: !!(document.querySelector('[class*="login-button"]') || document.querySelector('[class*="login-btn"]')),
                has_popup_close: !!document.querySelector('[class*="modal"] [class*="close"], [class*="dialog"] [class*="close"], [class*="guide"] [class*="close"]'),
                has_comment_panel: !!document.querySelector('[class*="comment-list"], [class*="comment-panel"]'),
                has_like_button: !!document.querySelector('[data-e2e="video-player-digg"], [data-e2e="like-button"], [class*="digg"]'),
                has_follow_button: !!document.querySelector('[class*="follow"] button'),
                has_captcha: (() => {
                    const iframes = document.querySelectorAll('iframe[src*="captcha"]');
                    for (const iframe of iframes) {
                        if (iframe.offsetParent === null) continue;
                        const rect = iframe.getBoundingClientRect();
                        if (rect.width < 100 || rect.height < 100) continue;
                        const parent = iframe.parentElement;
                        if (parent) {
                            const ps = getComputedStyle(parent);
                            const pz = parseInt(ps.zIndex) || 0;
                            if (pz >= 1000) return true;
                            if ((ps.position === 'fixed' || ps.position === 'absolute') && pz >= 100) return true;
                        }
                    }
                    const els = document.querySelectorAll('[class*="captcha-verify"], [class*="secsdk-captcha"], [class*="slider-verify"], [class*="puzzle-verify"]');
                    for (const el of els) {
                        if (el.offsetParent === null) continue;
                        const r = el.getBoundingClientRect();
                        if (r.width > 200 && r.height > 200) return true;
                    }
                    return false;
                })(),
            };
            try {
                const v = document.querySelector('video');
                result.video_src = v ? v.src : '';
                result.video_paused = v ? v.paused : true;
                result.video_ready = v ? v.readyState : 0;
            } catch(e) {
                result.video_src = '';
                result.video_paused = true;
                result.video_ready = 0;
            }
            return result;
        }""")

    @staticmethod
    def _classify(a: dict) -> str:
        url = a.get("url", "")
        title = a.get("title", "")
        vc = a.get("video_count", 0)
        cc = a.get("card_count", 0)
        has_login = a.get("has_login_ui", False)
        has_popup = a.get("has_popup_close", False)
        has_search = a.get("has_search_input", False)
        has_captcha = a.get("has_captcha", False)

        if has_captcha:
            return PageStateDetector.CAPTCHA
        if has_login:
            return PageStateDetector.LOGIN
        if has_popup and vc == 0:
            return PageStateDetector.POPUP
        if "/search" in url or "搜索" in title:
            if vc >= 1:
                return PageStateDetector.SEARCH_PLAYER
            return PageStateDetector.SEARCH
        if vc >= 1 and "/video/" in url:
            return PageStateDetector.PLAYER
        if cc > 0 or vc == 1:
            return PageStateDetector.HOME
        if vc >= 2:
            return PageStateDetector.PLAYER
        return PageStateDetector.UNKNOWN


class CommentEngine:
    """拟人化评论生成：权重语料库 + 模板 + 关键词感知。"""

    def __init__(self, corpus: dict = None):
        self._corpus = corpus or COMMENT_CORPUS
        self._used_comments = []
        self._max_repeat = 3

    def get_comment(self, keyword: str = "") -> str:
        categories = []
        for cat_key, cat_data in self._corpus.items():
            weight = cat_data.get("weight", 0)
            if weight > 0:
                categories.append((cat_key, cat_data, weight))

        if not categories:
            return "👍"

        keys, datas, weights = zip(*categories)
        chosen_key = random.choices(keys, weights=weights, k=1)[0]
        chosen_data = datas[keys.index(chosen_key)]

        comments = chosen_data.get("comments", [])
        templates = chosen_data.get("templates", [])

        if templates and random.random() < 0.35:
            template = random.choice(templates)
            comment = template.format(keyword=keyword or "这个")
        elif comments:
            comment = random.choice(comments)
        elif templates:
            template = random.choice(templates)
            comment = template.format(keyword=keyword or "这个")
        else:
            comment = "👍"

        if random.random() < 0.3:
            emojis = ["😂", "👍", "❤️", "🔥", "👏", "💯", "✨", "😊", "🤣", "💪"]
            comment += random.choice(emojis)

        repeat_count = self._used_comments.count(comment)
        if repeat_count >= self._max_repeat and len(comments) > 1:
            for _ in range(5):
                alt = random.choice(comments)
                if self._used_comments.count(alt) < self._max_repeat:
                    comment = alt
                    break

        self._used_comments.append(comment)
        if len(self._used_comments) > 100:
            self._used_comments = self._used_comments[-50:]
        return comment


def random_int(min_val: int, max_val: int) -> int:
    return random.randint(min_val, max_val)


def random_float(min_val: float, max_val: float) -> float:
    return random.uniform(min_val, max_val)


def chance(probability: float) -> bool:
    return random.random() < probability


def format_duration(ms: int) -> str:
    seconds = ms // 1000
    minutes = seconds // 60
    secs = seconds % 60
    if minutes > 0:
        return f"{minutes}分{secs}秒"
    return f"{secs}秒"


def get_time_period() -> str:
    hour = datetime.now().hour
    if 6 <= hour < 9:
        return "early_morning"
    elif 9 <= hour < 12:
        return "morning"
    elif 12 <= hour < 14:
        return "noon"
    elif 14 <= hour < 18:
        return "afternoon"
    elif 18 <= hour < 22:
        return "evening"
    else:
        return "late_night"


def get_time_adjusted_delays() -> dict:
    period = get_time_period()
    adjustments = {
        "early_morning": {"delay_mult": 1.3, "pause_mult": 1.5},
        "morning": {"delay_mult": 1.0, "pause_mult": 1.0},
        "noon": {"delay_mult": 0.9, "pause_mult": 0.8},
        "afternoon": {"delay_mult": 1.0, "pause_mult": 1.0},
        "evening": {"delay_mult": 0.8, "pause_mult": 0.7},
        "late_night": {"delay_mult": 1.5, "pause_mult": 2.0},
    }
    return adjustments.get(period, {"delay_mult": 1.0, "pause_mult": 1.0})



class DouyinNurturer:
    """互动养号引擎（适配插件架构）。

    复用 BrowserManager 的浏览器与登录态，不重复启动浏览器：
    - 传入 BrowserManager 实例，使用其 page/context
    - 提供 start / stop / status / report 接口给插件主入口调用
    """

    def __init__(self, browser_manager, config=None):
        self._bm = browser_manager
        # config 支持两种形态：dict（直接取值）或可调用（cfg_get(key, default)）
        if callable(config):
            self._cfg = NurtureConfig.from_cfg(config)
        else:
            self._cfg = NurtureConfig.from_cfg(lambda k, d=None: (config or {}).get(k, d)) if config else NurtureConfig()
        self.stats = SessionStats()
        self._comment_engine = CommentEngine()
        self._shutdown_requested = False
        self._current_video_src = ""
        self._time_adjustments = get_time_adjusted_delays()
        self._captcha_cooldown_until = 0
        self._task: Optional[asyncio.Task] = None

    @property
    def page(self):
        return self._bm.page

    @property
    def is_running(self) -> bool:
        return self.stats.is_running

    def request_shutdown(self):
        logger.info("收到退出信号，正在优雅退出...")
        self._shutdown_requested = True
        self.stats.is_running = False
        self.stats.exit_reason = "用户手动退出"

    # ── 生命周期接口 ────────────────────────────────────────────────
    async def start(self, duration: int = None) -> bool:
        """启动养号会话。duration 为分钟，不传用配置默认值。"""
        if self.stats.is_running:
            return False
        if duration:
            self._cfg.duration = int(duration)
        if not self._bm.is_started:
            try:
                await self._bm.start()
            except Exception as exc:
                logger.error("浏览器启动失败: %s", exc)
                return False
        if not await self._bm.verify_online():
            logger.warning("登录态校验未通过，养号需要有效登录态")
            return False
        self._shutdown_requested = False
        self.stats = SessionStats()
        self.stats.is_running = True
        self.stats.start_time = time.time()
        self.stats.end_time = self.stats.start_time + self._cfg.duration * 60
        self._task = asyncio.create_task(self._run_session())
        logger.info("养号会话已启动，计划运行 %d 分钟", self._cfg.duration)
        return True

    async def stop(self) -> None:
        """停止养号会话。"""
        self._shutdown_requested = True
        if self._task:
            try:
                await asyncio.wait_for(self._task, timeout=10)
            except Exception:
                self._task.cancel()
            self._task = None
        self.stats.is_running = False
        if not self.stats.exit_reason:
            self.stats.exit_reason = "用户手动停止"
        self.stats.end_time = time.time()
        logger.info("养号会话已停止")

    def status(self) -> dict:
        d = self.stats.to_dict()
        d["config"] = {
            "duration": self._cfg.duration,
            "like_prob": self._cfg.like_prob,
            "comment_prob": self._cfg.comment_prob,
            "follow_prob": self._cfg.follow_prob,
            "collect_prob": self._cfg.collect_prob,
            "share_prob": self._cfg.share_prob,
            "categories": self._cfg.categories,
        }
        d["period"] = get_time_period()
        return d

    def report(self) -> str:
        """生成会话报告文本。"""
        if self.stats.start_time == 0:
            return "未执行养号会话"
        duration_ms = int((time.time() - self.stats.start_time) * 1000)
        interaction_total = self.stats.likes_given + self.stats.comments_posted + self.stats.follows_given + self.stats.collects_given
        interaction_rate = (interaction_total / self.stats.videos_watched * 100) if self.stats.videos_watched > 0 else 0
        switch_rate = (self.stats.videos_actually_switched / max(self.stats.videos_watched, 1)) * 100
        lines = [
            "=" * 46,
            "       抖音养号会话报告",
            "=" * 46,
            f"  运行时长: {format_duration(duration_ms)}",
            f"  退出原因: {self.stats.exit_reason}",
            f"  时间段: {get_time_period()}",
            "-" * 46,
            f"  观看视频: {self.stats.videos_watched} 个",
            f"  视频切换率: {switch_rate:.1f}%",
            f"  点赞: {self.stats.likes_given} 次 (失败 {self.stats.likes_failed})",
            f"  评论: {self.stats.comments_posted} 次 (失败 {self.stats.comments_failed})",
            f"  关注: {self.stats.follows_given} 次 (失败 {self.stats.follows_failed})",
            f"  收藏: {self.stats.collects_given} 次 (失败 {self.stats.collects_failed})",
            f"  分享: {self.stats.shares_given} 次 (失败 {self.stats.shares_failed})",
            f"  弹窗关闭: {self.stats.popups_dismissed} 次",
            f"  验证码检测: {self.stats.captcha_detected} 次",
            f"  错误次数: {self.stats.errors_count} 次",
            f"  互动率: {interaction_rate:.1f}%",
            "=" * 46,
        ]
        return "\n".join(lines)

    # ── 页面基础操作 ────────────────────────────────────────────────
    async def _safe_goto(self, url: str) -> bool:
        try:
            await self.page.goto(url, timeout=NAVIGATION_TIMEOUT, wait_until="domcontentloaded")
            return True
        except Exception:
            pass
        try:
            await self.page.evaluate(f"window.location.href = '{url}'")
            await asyncio.sleep(3)
            return True
        except Exception:
            pass
        try:
            await self.page.goto(url, timeout=NAVIGATION_TIMEOUT, wait_until="commit")
            return True
        except Exception:
            return False

    async def _dismiss_popups(self):
        try:
            for text in POPUP_DISMISS_TEXTS:
                try:
                    btn = self.page.locator(f'button:has-text("{text}")').first
                    if await btn.count() > 0 and await btn.is_visible():
                        await btn.click()
                        await asyncio.sleep(0.3)
                        self.stats.popups_dismissed += 1
                        logger.info("关闭弹窗: %s", text)
                except Exception:
                    continue
            try:
                close_icons = await self.page.query_selector_all(
                    "[class*='modal'] [class*='close'], [class*='dialog'] [class*='close'], "
                    "[class*='guide'] [class*='close'], [class*='popup'] [class*='close']"
                )
                for icon in close_icons[:3]:
                    if await icon.is_visible():
                        await icon.click()
                        await asyncio.sleep(0.3)
                        self.stats.popups_dismissed += 1
                        logger.info("关闭弹窗图标")
            except Exception:
                pass
            await self._dismiss_guide_mask()
        except Exception as exc:
            logger.debug("弹窗关闭异常: %s", exc)

    async def _ensure_video_focus(self):
        try:
            await self.page.evaluate("""() => {
                const video = document.querySelector('video');
                if (video) { video.click(); return; }
                const player = document.querySelector('[class*="xgplayer"], [class*="player-container"]');
                if (player) { player.click(); return; }
                const slideItem = document.querySelector('[class*="slideItem"], [class*="feed-item"]');
                if (slideItem) { slideItem.setAttribute('tabindex', '0'); slideItem.focus(); }
            }""")
            await asyncio.sleep(0.3)
        except Exception:
            pass

    async def _detect_live(self) -> bool:
        try:
            return await self.page.evaluate("""() => {
                const liveIndicators = [
                    '[class*="live"] [class*="badge"]', '[class*="living"]',
                    '[class*="LiveRoom"]', '[data-e2e="live-card"]',
                    '[class*="broadcast"]', '[class*="live-icon"]',
                ];
                for (const sel of liveIndicators) {
                    const el = document.querySelector(sel);
                    if (el && el.offsetParent !== null) return true;
                }
                const video = document.querySelector('video');
                if (video) {
                    const src = video.src || '';
                    if (src.includes('live') || src.includes('flv') || src.includes('pull')) return true;
                    if (!isFinite(video.duration) || video.duration === 0) {
                        const container = video.closest('[class*="live"], [class*="LiveRoom"], [class*="broadcast"]');
                        if (container) return true;
                    }
                }
                return false;
            }""")
        except Exception:
            return False

    async def _dismiss_guide_mask(self):
        try:
            mask = await self.page.query_selector(
                "[data-e2e='recommend-guide-mask'], #douyin-web-recommend-guide-mask"
            )
            if mask and await mask.is_visible():
                try:
                    close_btn = await mask.query_selector("[class*='close'], [class*='dismiss'], button")
                    if close_btn:
                        await close_btn.click()
                        await asyncio.sleep(0.5)
                        self.stats.popups_dismissed += 1
                        return
                except Exception:
                    pass
                try:
                    await self.page.evaluate("""() => {
                        const mask = document.querySelector('[data-e2e="recommend-guide-mask"], #douyin-web-recommend-guide-mask');
                        if (mask) { mask.remove(); }
                    }""")
                    self.stats.popups_dismissed += 1
                except Exception:
                    pass
        except Exception:
            pass

    async def _detect_captcha(self) -> bool:
        try:
            has_blocking_captcha = await self.page.evaluate("""() => {
                const iframes = document.querySelectorAll('iframe[src*="captcha"]');
                for (const iframe of iframes) {
                    if (iframe.offsetParent === null) continue;
                    const rect = iframe.getBoundingClientRect();
                    if (rect.width < 100 || rect.height < 100) continue;
                    const style = getComputedStyle(iframe);
                    if (style.display === 'none' || style.visibility === 'hidden') continue;
                    const parent = iframe.parentElement;
                    if (parent) {
                        const parentStyle = getComputedStyle(parent);
                        const parentZIndex = parseInt(parentStyle.zIndex) || 0;
                        if (parentZIndex >= 1000) return true;
                        if ((parentStyle.position === 'fixed' || parentStyle.position === 'absolute') && parentZIndex >= 100) return true;
                    }
                }
                const captchaEls = document.querySelectorAll('[class*="captcha-verify"], [class*="secsdk-captcha"], [class*="slider-verify"], [class*="puzzle-verify"]');
                for (const el of captchaEls) {
                    if (el.offsetParent === null) continue;
                    const rect = el.getBoundingClientRect();
                    if (rect.width > 200 && rect.height > 200) return true;
                }
                return false;
            }""")
            if has_blocking_captcha:
                logger.warning("检测到阻塞式验证码")
                self.stats.captcha_detected += 1
                return True
            return False
        except Exception:
            return False

    async def _handle_captcha(self):
        logger.warning("检测到验证码，暂停互动等待冷却...")
        self._captcha_cooldown_until = time.time() + 120
        cooldown = random_float(30.0, 60.0)
        logger.info("验证码冷却 %.0f 秒，期间仅浏览不互动", cooldown)
        await asyncio.sleep(cooldown)

    # ── 拟人化点击辅助 ─────────────────────────────────────────────
    async def _click_with_retry(self, locator, max_retries: int = INTERACTION_RETRY_COUNT) -> bool:
        """拟人化点击：先滚动到可见，带随机延迟，失败重试。"""
        for attempt in range(max_retries):
            try:
                if await locator.count() == 0:
                    await asyncio.sleep(random_float(0.5, 1.2))
                    continue
                await locator.scroll_into_view_if_needed(timeout=3000)
                await asyncio.sleep(random_float(0.2, 0.6))
                if not await locator.is_visible():
                    await asyncio.sleep(random_float(0.5, 1.0))
                    continue
                await locator.click(timeout=3000)
                return True
            except Exception as exc:
                logger.debug("点击重试 %d/%d: %s", attempt + 1, max_retries, exc)
                await asyncio.sleep(INTERACTION_RETRY_DELAY)
        return False

    async def _find_and_click(self, selectors: list, action_desc: str = "") -> bool:
        """多选择器降级：依次尝试每个选择器，直到点击成功。"""
        for sel in selectors:
            try:
                locator = self.page.locator(sel).first
                if await locator.count() > 0 and await locator.is_visible():
                    if await self._click_with_retry(locator):
                        logger.info("%s 成功: %s", action_desc or "点击", sel)
                        return True
            except Exception:
                continue
        return False

    # ── 点赞 ──────────────────────────────────────────────────────
    async def _like_video(self) -> bool:
        """点赞当前视频：优先键盘 z，失败则点击按钮降级。"""
        if self.stats.likes_given >= self._cfg.max_likes_per_session:
            return False
        try:
            await self._ensure_video_focus()
            already = await self.page.evaluate("""() => {
                const btns = document.querySelectorAll('[data-e2e="video-player-digg"], [data-e2e="like-button"], [class*="digg"], [class*="likeicon"]');
                for (const b of btns) {
                    const cls = b.className || '';
                    if (typeof cls === 'string' && (cls.includes('active') || cls.includes('liked') || cls.includes('selected'))) return true;
                }
                return false;
            }""")
            if already:
                logger.info("视频已点赞，跳过")
                return True
            await self.page.keyboard.press("z")
            await asyncio.sleep(random_float(0.5, 1.0))
            still = await self.page.evaluate("""() => {
                const btns = document.querySelectorAll('[data-e2e="video-player-digg"], [data-e2e="like-button"], [class*="digg"], [class*="likeicon"]');
                for (const b of btns) {
                    const cls = b.className || '';
                    if (typeof cls === 'string' && (cls.includes('active') || cls.includes('liked') || cls.includes('selected'))) return true;
                }
                return false;
            }""")
            if still:
                self.stats.likes_given += 1
                self.stats.consecutive_likes += 1
                logger.info("点赞成功 (快捷键)")
                return True
            if await self._find_and_click(LIKE_SELECTORS, "点赞"):
                await asyncio.sleep(random_float(0.4, 0.8))
                self.stats.likes_given += 1
                self.stats.consecutive_likes += 1
                logger.info("点赞成功 (按钮)")
                return True
            self.stats.likes_failed += 1
            logger.warning("点赞失败：未找到可点击的点赞按钮")
            return False
        except Exception as exc:
            self.stats.likes_failed += 1
            logger.error("点赞异常: %s", exc)
            return False

    # ── 评论 ──────────────────────────────────────────────────────
    async def _comment_video(self, keyword: str = "") -> bool:
        """评论当前视频：打开评论面板，真人化逐字输入，发送。"""
        if self.stats.comments_posted >= self._cfg.max_comments_per_session:
            return False
        try:
            if not await self._find_and_click(COMMENT_BTN_SELECTORS, "打开评论"):
                self.stats.comments_failed += 1
                logger.warning("评论失败：找不到评论入口")
                return False
            await asyncio.sleep(random_float(1.0, 1.8))
            input_loc = None
            for sel in COMMENT_INPUT_SELECTORS:
                try:
                    loc = self.page.locator(sel).first
                    if await loc.count() > 0 and await loc.is_visible():
                        input_loc = loc
                        break
                except Exception:
                    continue
            if not input_loc:
                self.stats.comments_failed += 1
                logger.warning("评论失败：找不到输入框")
                return False
            await input_loc.click()
            await asyncio.sleep(random_float(0.5, 1.0))
            comment = self._comment_engine.get_comment(keyword)
            for ch in comment:
                await self.page.keyboard.type(ch, delay=random_float(50, 150))
            await asyncio.sleep(random_float(0.3, 0.8))
            sent = await self._find_and_click(COMMENT_SEND_SELECTORS, "发送评论")
            if sent:
                self.stats.comments_posted += 1
                logger.info("评论成功: %s", comment)
                await asyncio.sleep(random_float(1.0, 2.0))
                try:
                    await self.page.keyboard.press("Escape")
                except Exception:
                    pass
                return True
            self.stats.comments_failed += 1
            logger.warning("评论失败：发送按钮未找到")
            return False
        except Exception as exc:
            self.stats.comments_failed += 1
            logger.error("评论异常: %s", exc)
            return False

    # ── 关注 ──────────────────────────────────────────────────────
    async def _follow_user(self) -> bool:
        """关注当前视频作者。"""
        if self.stats.follows_given >= self._cfg.max_follows_per_session:
            return False
        try:
            already = await self.page.evaluate("""() => {
                const btns = document.querySelectorAll('[data-e2e="follow-button"], [class*="follow"] button, [class*="controls-follow"]');
                for (const b of btns) {
                    const t = (b.textContent || '').trim();
                    const cls = b.className || '';
                    if (t.includes('已关注') || t.includes('回关') || (typeof cls === 'string' && cls.includes('active'))) return true;
                }
                return false;
            }""")
            if already:
                logger.info("已关注该作者，跳过")
                return True
            if await self._find_and_click(FOLLOW_SELECTORS, "关注"):
                await asyncio.sleep(random_float(0.5, 1.0))
                self.stats.follows_given += 1
                logger.info("关注成功")
                return True
            self.stats.follows_failed += 1
            logger.warning("关注失败：未找到关注按钮")
            return False
        except Exception as exc:
            self.stats.follows_failed += 1
            logger.error("关注异常: %s", exc)
            return False

    # ── 收藏 ──────────────────────────────────────────────────────
    async def _collect_video(self) -> bool:
        """收藏当前视频。"""
        if self.stats.collects_given >= self._cfg.max_collects_per_session:
            return False
        try:
            already = await self.page.evaluate("""() => {
                const btns = document.querySelectorAll('[data-e2e="video-player-collect"], [data-e2e="collect-button"], [class*="collecticon"], [class*="favorite"] [class*="icon"]');
                for (const b of btns) {
                    const cls = b.className || '';
                    if (typeof cls === 'string' && (cls.includes('active') || cls.includes('collected'))) return true;
                }
                return false;
            }""")
            if already:
                logger.info("已收藏，跳过")
                return True
            if await self._find_and_click(COLLECT_SELECTORS, "收藏"):
                await asyncio.sleep(random_float(0.5, 1.2))
                try:
                    await self.page.keyboard.press("Escape")
                except Exception:
                    pass
                self.stats.collects_given += 1
                logger.info("收藏成功")
                return True
            self.stats.collects_failed += 1
            logger.warning("收藏失败：未找到收藏按钮")
            return False
        except Exception as exc:
            self.stats.collects_failed += 1
            logger.error("收藏异常: %s", exc)
            return False

    # ── 分享 ──────────────────────────────────────────────────────
    async def _share_video(self) -> bool:
        """分享当前视频。"""
        if self.stats.shares_given >= self._cfg.max_shares_per_session:
            return False
        try:
            if await self._find_and_click(SHARE_SELECTORS, "分享"):
                await asyncio.sleep(random_float(0.6, 1.2))
                try:
                    await self.page.keyboard.press("Escape")
                except Exception:
                    pass
                self.stats.shares_given += 1
                logger.info("分享成功")
                return True
            self.stats.shares_failed += 1
            logger.warning("分享失败：未找到分享按钮")
            return False
        except Exception as exc:
            self.stats.shares_failed += 1
            logger.error("分享异常: %s", exc)
            return False

    # ── 观看与切换 ────────────────────────────────────────────────
    async def _watch_current_video(self) -> bool:
        """观看当前视频，随机时长，模拟真人浏览。"""
        try:
            state = await PageStateDetector.detect(self.page)
            self.stats.page_states_detected[state] = self.stats.page_states_detected.get(state, 0) + 1
            if state in (PageStateDetector.LOGIN, PageStateDetector.CAPTCHA):
                if state == PageStateDetector.CAPTCHA:
                    await self._handle_captcha()
                return False
            await self._dismiss_popups()
            if await self._detect_captcha():
                await self._handle_captcha()
                return False
            try:
                src = await self.page.evaluate("() => { const v = document.querySelector('video'); return v ? (v.src || v.currentSrc || '') : ''; }")
                if src and src != self._current_video_src:
                    self._current_video_src = src
                    self.stats.videos_watched += 1
                    self.stats.videos_actually_switched += 1
            except Exception:
                pass
            base = random_int(self._cfg.min_watch_time, self._cfg.max_watch_time)
            delay_mult = self._time_adjustments.get("delay_mult", 1.0)
            watch_time = base * delay_mult
            segments = max(1, int(watch_time // 3))
            for _ in range(segments):
                if self._shutdown_requested:
                    return False
                await asyncio.sleep(3)
                if chance(0.15):
                    try:
                        await self.page.mouse.wheel(0, random_int(-80, 80))
                    except Exception:
                        pass
                if chance(0.05):
                    try:
                        await self.page.keyboard.press(" ")
                        await asyncio.sleep(1.0)
                        await self.page.keyboard.press(" ")
                    except Exception:
                        pass
            return True
        except Exception as exc:
            self.stats.errors_count += 1
            logger.error("观看异常: %s", exc)
            return False

    async def _switch_to_next_video(self) -> bool:
        """切换到下一个视频。"""
        try:
            if await self._find_and_click(NEXT_VIDEO_SELECTORS, "切换视频"):
                await asyncio.sleep(random_float(1.0, 2.0))
                return True
            try:
                await self.page.keyboard.press("ArrowDown")
                await asyncio.sleep(random_float(1.0, 2.0))
                return True
            except Exception:
                pass
            try:
                await self.page.mouse.wheel(0, random_int(600, 900))
                await asyncio.sleep(random_float(1.5, 2.5))
                return True
            except Exception:
                pass
            return False
        except Exception as exc:
            self.stats.errors_count += 1
            logger.error("切换视频异常: %s", exc)
            return False

    # ── 关键词搜索浏览 ────────────────────────────────────────────
    async def _search_and_browse(self, keyword: str) -> bool:
        """搜索关键词并按分类浏览。"""
        try:
            await self._safe_goto(DOUYIN_URL + "/search/" + keyword)
            await asyncio.sleep(random_float(3.0, 4.0))
            await self._dismiss_popups()
            for _ in range(random_int(2, 4)):
                if self._shutdown_requested:
                    return False
                await self.page.mouse.wheel(0, random_int(400, 800))
                await asyncio.sleep(random_float(1.0, 2.0))
            return True
        except Exception as exc:
            self.stats.errors_count += 1
            logger.error("搜索浏览异常: %s", exc)
            return False

    # ── 主循环 ────────────────────────────────────────────────────
    async def _run_session(self):
        """养号主循环：浏览-互动-切换，直到时长耗尽或收到停止信号。"""
        logger.info("养号主循环开始")
        try:
            await self._safe_goto(DOUYIN_URL)
            await asyncio.sleep(random_float(2.0, 3.0))
            await self._dismiss_popups()
            
            if self._cfg.categories and chance(self._cfg.prefer_category_prob):
                keyword = random.choice(self._cfg.categories)
                logger.info("按偏好分类浏览: %s", keyword)
                await self._search_and_browse(keyword)
            
            while not self._shutdown_requested:
                if time.time() >= self.stats.end_time:
                    self.stats.exit_reason = "运行时长已到"
                    break
                
                if time.time() < self._captcha_cooldown_until:
                    logger.info("验证码冷却中，仅浏览")
                    await self._watch_current_video()
                    await self._switch_to_next_video()
                    continue
                
                if not await self._watch_current_video():
                    if self._shutdown_requested:
                        break
                    await self._switch_to_next_video()
                    continue
                
                if self.stats.consecutive_likes >= self._cfg.max_consecutive_likes:
                    rest = self._cfg.rest_after_max_likes * self._time_adjustments.get("pause_mult", 1.0)
                    logger.info("连续点赞 %d 次，休息 %.0f 秒", self.stats.consecutive_likes, rest / 1000)
                    await asyncio.sleep(rest / 1000)
                    self.stats.consecutive_likes = 0
                
                if chance(self._cfg.like_prob):
                    await self._like_video()
                if chance(self._cfg.comment_prob):
                    keyword = random.choice(self._cfg.categories) if self._cfg.categories else ""
                    await self._comment_video(keyword)
                if chance(self._cfg.follow_prob):
                    await self._follow_user()
                if chance(self._cfg.collect_prob):
                    await self._collect_video()
                if chance(self._cfg.share_prob):
                    await self._share_video()
                
                if chance(self._cfg.pause_prob):
                    pause = random_int(self._cfg.pause_min_duration, self._cfg.pause_max_duration) * self._time_adjustments.get("pause_mult", 1.0)
                    logger.info("随机暂停 %.1f 秒", pause / 1000)
                    await asyncio.sleep(pause / 1000)
                
                if chance(self._cfg.scroll_back_prob):
                    await self.page.mouse.wheel(0, random_int(-400, -200))
                    await asyncio.sleep(random_float(1.0, 2.0))
                
                await self._switch_to_next_video()
        except asyncio.CancelledError:
            self.stats.exit_reason = "任务被取消"
        except Exception as exc:
            self.stats.errors_count += 1
            logger.error("主循环异常: %s", exc)
            self.stats.exit_reason = f"异常终止: {exc}"
        finally:
            self.stats.is_running = False
            self.stats.end_time = time.time()
            logger.info("养号会话结束: %s", self.stats.exit_reason or "正常结束")
