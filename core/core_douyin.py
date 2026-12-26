"""抖音插件 - 私信收发模块（DOM 轮询）

基于 Playwright 无头浏览器操作抖音网页版私信页面：
- 轮询会话列表，识别新消息
- 打开会话读取最新消息内容
- 模拟输入发送回复
- 提取对方主页信息，抓取作品列表
- 解析视频页元数据（标题/描述/封面）

选择器尽量宽松多级兜底，适配抖音前端改版。
"""

from __future__ import annotations

import asyncio
import json
import logging
import re
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional

logger = logging.getLogger("douyin.client")

MESSAGES_URL = "https://www.douyin.com/chat"
BASE_URL = "https://www.douyin.com"


def _abs_url(href: str) -> str:
    """把 //www.douyin.com/... 或 /note/... 补成完整链接。"""
    href = (href or "").strip()
    if href.startswith("//"):
        return "https:" + href
    if href.startswith("/"):
        return BASE_URL + href
    return href


# 会话列表项选择器（多级兜底）
CONV_SELECTORS = [
    "[data-e2e='conversation-item']",
    "[data-e2e=\"conversation-item\"]",
    "div[class*='conversationConversationItemwrapper']",
    "div[class*='ConversationItemwrapper']",
    "div[class*='conversation'] div[class*='Itemwrapper']",
    "div[class*='conversation']",
    "div[class*='session']",
    "li[class*='session']",
    "div[class*='chat-list'] div[class*='item']",
    "div[class*='message-list'] div[class*='item']",
    "[data-e2e*='conversation']",
]

# 消息气泡选择器
MSG_SELECTORS = [
    "div[class*='message-content']",
    "div[class*='bubble']",
    "div[class*='msg-content']",
    "div[class*='chat-message']",
    "[data-e2e*='message']",
]

# 输入框选择器
INPUT_SELECTORS = [
    "textarea",
    "div[contenteditable='true']",
    "div[contenteditable='plaintext-only']",
    "input[type='text']",
    "[data-e2e*='input']",
]


@dataclass
class DouyinMessage:
    """一条抖音私信。"""

    conversation_id: str
    sender_name: str
    content: str
    ts: float = 0.0
    images: list = field(default_factory=list)
    raw: dict = field(default_factory=dict)

    @property
    def key(self) -> str:
        """去重键：会话 + 内容 + 时间。"""
        return f"{self.conversation_id}|{self.content}|{int(self.ts)}"


class DouyinClient:
    """抖音网页版私信客户端。"""

    def __init__(self, browser_manager) -> None:
        self._bm = browser_manager
        self._last_snapshot: dict[str, str] = {}  # conv_id -> 最后一条消息内容

    # ── 页面准备 ────────────────────────────────────────────────
    async def ensure_ready(self) -> bool:
        """确保已登录且私信页可用。"""
        if not await self._bm.ensure_authenticated():
            return False
        try:
            await self._bm.navigate(MESSAGES_URL)
            await asyncio.sleep(3)
            return True
        except Exception as exc:
            logger.error(f"打开私信页失败: {exc}")
            return False

    # ── 轮询新消息 ──────────────────────────────────────────────
    async def poll_new_messages(self) -> list[DouyinMessage]:
        """轮询一次，返回所有会话里新增的最后一条消息。"""
        try:
            page = self._bm.page
            if "/chat" not in (page.url or ""):
                await self._bm.navigate(MESSAGES_URL)
                await asyncio.sleep(3)
            else:
                await page.reload(wait_until="domcontentloaded", timeout=30000)
        except Exception:
            pass
        await asyncio.sleep(2)
        try:
            await self._bm.page.wait_for_selector(
                "[data-e2e='conversation-item'], "
                "div[class*='ConversationItemwrapper']",
                timeout=8000,
            )
        except Exception:
            pass

        convs = await self._list_conversations()
        if not convs:
            return []

        new_msgs: list[DouyinMessage] = []
        for conv in convs[:10]:  # 每次最多看前 10 个会话，降低风控压力
            conv_id = conv.get("id") or conv.get("name") or ""
            if not conv_id:
                continue
            try:
                msg = await self._read_latest_message(conv)
            except Exception as exc:
                logger.debug(f"读取会话 {conv_id} 失败: {exc}")
                continue
            if not msg or (not msg.content and not msg.images):
                continue

            last = self._last_snapshot.get(conv_id, "")
            cur = msg.content or ("[图片]" + ("|".join(msg.images[-1:]) if msg.images else ""))
            if cur != last:
                self._last_snapshot[conv_id] = cur
                # 首次建立快照不视为新消息（避免启动即轰炸）
                if last == "":
                    continue
                new_msgs.append(msg)
        return new_msgs

    async def _list_conversations(self) -> list[dict]:
        """提取会话列表（名称 + id）。"""
        page = self._bm.page
        for sel in CONV_SELECTORS:
            try:
                items = await page.query_selector_all(sel)
                if items:
                    out = []
                    for it in items[:15]:
                        try:
                            name = await it.inner_text()
                            name = name.strip().split("\n")[0][:40]
                            if name:
                                out.append({"id": name, "name": name, "el": it})
                        except Exception:
                            continue
                    if out:
                        return out
            except Exception:
                continue
        return []

    async def _read_latest_message(self, conv: dict) -> Optional[DouyinMessage]:
        """点击会话，读取最后一条消息。"""
        page = self._bm.page
        el = conv.get("el")
        if el is None:
            return None
        try:
            await el.click()
        except Exception:
            return None
        await asyncio.sleep(1.5)

        # 读取消息区文本
        texts: list[str] = []
        images: list[str] = []
        for sel in MSG_SELECTORS:
            try:
                nodes = await page.query_selector_all(sel)
                if nodes:
                    for n in nodes[-8:]:
                        try:
                            t = (await n.inner_text()).strip()
                            if t and len(t) <= 2000:
                                texts.append(t)
                        except Exception:
                            continue
                        # 提取图片
                        try:
                            imgs = await n.query_selector_all("img")
                            for im in imgs:
                                src = (await im.get_attribute("src") or "").strip()
                                if src and src.startswith("http") and src not in images:
                                    images.append(src)
                        except Exception:
                            continue
                    break
            except Exception:
                continue

        # 兜底：直接读整个消息面板文本
        if not texts:
            try:
                panel = await page.query_selector("div[class*='chat-dialog']")
                if panel:
                    raw = (await panel.inner_text()).strip()
                    lines = [l for l in raw.split("\n") if l.strip()]
                    texts = lines[-8:]
                    # 面板兜底提取图片
                    try:
                        imgs = await panel.query_selector_all("img")
                        for im in imgs[-5:]:
                            src = (await im.get_attribute("src") or "").strip()
                            if src and src.startswith("http") and src not in images:
                                images.append(src)
                    except Exception:
                        pass
            except Exception:
                pass

        if not texts and not images:
            return None

        # 过滤掉自己的消息面板里可能混入的 UI 文案
        content = texts[-1] if texts else ""
        content = re.sub(r"^\d+:\d+$", "", content).strip()
        content = re.sub(r"^(昨天|今天|刚刚)$", "", content).strip()
        if not content and not images:
            return None

        return DouyinMessage(
            conversation_id=conv.get("id", ""),
            sender_name=conv.get("name", ""),
            content=content[:2000],
            images=images[-5:],
            ts=asyncio.get_event_loop().time(),
        )

    # ── 发送消息 ────────────────────────────────────────────────
    async def _find_conversation(self, conv_id: str):
        """按会话名/ID 找到会话列表项（精选择器优先）。"""
        conv_id = (conv_id or "").strip()
        if not conv_id:
            return None
        page = self._bm.page
        for sel in CONV_SELECTORS:
            try:
                items = await page.query_selector_all(sel)
            except Exception:
                continue
            if not items:
                continue
            fallback = None
            for it in items[:30]:
                try:
                    raw = (await it.inner_text()).strip()
                except Exception:
                    continue
                if not raw:
                    continue
                lines = [l.strip() for l in raw.split("\n") if l.strip()]
                if lines and (conv_id == lines[0] or conv_id in lines[:3]):
                    return it
                if fallback is None and conv_id in raw:
                    fallback = it
            if fallback is not None:
                return fallback
        return None

    async def open_conversation(self, conv_id: str) -> bool:
        """打开指定会话；找不到时刷新私信页再试一次。"""
        page = self._bm.page
        el = await self._find_conversation(conv_id)
        if el is None:
            try:
                await self._bm.navigate(MESSAGES_URL)
                await asyncio.sleep(3)
                el = await self._find_conversation(conv_id)
            except Exception:
                el = None
        if el is None:
            logger.warning(f"找不到会话: {conv_id}")
            return False

        # 会话行内不同区域挨个试点，直到出现输入框/消息区
        targets = [el]
        for sel in ("[class*='rowArea2']", "[class*='Itemtitle']"):
            try:
                sub = await el.query_selector(sel)
                if sub:
                    targets.append(sub)
            except Exception:
                continue
        pane_selectors = (
            "div[class*='messageMsgInputcontainer']",
            "div[class*='messageMessageList']",
            "div[class*='chat-dialog']",
            "div[contenteditable='true']",
            "textarea",
        )
        for target in targets:
            try:
                await target.click()
            except Exception:
                continue
            await asyncio.sleep(1.0)
            try:
                for sel in pane_selectors:
                    if await page.query_selector(sel):
                        logger.debug(f"已打开会话: {conv_id}")
                        return True
            except Exception:
                continue
        logger.warning(f"会话 {conv_id} 点击后未出现消息区")
        return False

    async def send_message(self, text: str, conversation_id: Optional[str] = None) -> bool:
        """在指定会话里发送文本；发送后读回输入框，确认已清空。"""
        if not text or not text.strip():
            return False
        page = self._bm.page
        text = text.strip()[:1000]

        if conversation_id:
            if not await self.open_conversation(conversation_id):
                return False

        # 找输入框
        box = None
        for sel in INPUT_SELECTORS:
            try:
                box = await page.query_selector(sel)
                if box:
                    break
            except Exception:
                continue
        if box is None:
            logger.error("找不到私信输入框")
            return False

        try:
            # 模拟真人输入：逐段键入
            await box.click()
            await asyncio.sleep(0.3)
            await page.keyboard.type(text, delay=40)
            await asyncio.sleep(0.5)
            await page.keyboard.press("Enter")
            await asyncio.sleep(1.2)

            # 读回校验：输入框清空说明消息已发出
            try:
                left = await box.evaluate(
                    "el => el.value !== undefined ? el.value : (el.innerText || '')"
                )
            except Exception:
                left = ""
            if (left or "").strip():
                logger.warning(f"抖音私信可能未发出（输入框仍有内容）: {text[:30]}")
                return False

            logger.info(f"抖音私信已发送 -> {conversation_id or '当前会话'}: {text[:30]}...")
            return True
        except Exception as exc:
            logger.error(f"发送私信失败: {exc}")
            return False

    # ── 对方主页 / 作品 ─────────────────────────────────────────
    async def get_current_peer(self) -> Optional[dict]:
        """从当前会话页提取对方主页信息（昵称 + sec_uid）。"""
        page = self._bm.page
        try:
            links = await page.query_selector_all("a[href*='/user/']")
            for link in links:
                try:
                    href = await link.get_attribute("href")
                    if not href:
                        continue
                    m = re.search(r"/user/([A-Za-z0-9_\-]+)", href)
                    if not m:
                        continue
                    sec_uid = m.group(1)
                    if sec_uid in ("self", "follow", "fans"):
                        continue
                    name = (await link.inner_text()).strip() or ""
                    if not name:
                        parent = await link.evaluate_handle("(el) => el.closest('div,li,a')")
                        try:
                            name = (await parent.as_element().inner_text()).strip().split("\n")[0][:40] if parent else ""
                        except Exception:
                            name = ""
                    if sec_uid:
                        return {"sec_uid": sec_uid, "name": name}
                except Exception:
                    continue
        except Exception as exc:
            logger.debug(f"提取对方主页失败: {exc}")
        return None

    async def fetch_user_works(self, sec_uid: str, limit: int = 10) -> list[dict]:
        """抓取用户主页作品列表（封面/标题/点赞/链接）。"""
        page = self._bm.page
        url = f"https://www.douyin.com/user/{sec_uid}"
        try:
            await self._bm.navigate(url)
        except Exception as exc:
            logger.error(f"打开用户主页失败: {exc}")
            return []
        await asyncio.sleep(4)

        # 滚动加载作品网格
        for _ in range(4):
            try:
                await page.mouse.wheel(0, 1500)
            except Exception:
                pass
            await asyncio.sleep(1.2)

        # 作品卡片选择器（多级兜底）
        work_selectors = [
            "li[class*='work-card']",
            "li[class*='video-card']",
            "div[class*='work-card']",
            "a[class*='video-card']",
            "li[data-e2e*='user-post']",
            "div[class*='user-post']",
            "ul[class*='works'] li",
            "li[class*='content-item']",
            "div[class*='content-item']",
        ]
        works: list[dict] = []
        for sel in work_selectors:
            try:
                cards = await page.query_selector_all(sel)
            except Exception:
                continue
            if not cards:
                continue
            for card in cards[:limit]:
                try:
                    # 标题
                    title = ""
                    for attr in ("title", "aria-label", "alt"):
                        try:
                            title = (await card.get_attribute(attr)) or ""
                        except Exception:
                            title = ""
                        if title:
                            break
                    if not title:
                        try:
                            title = (await card.inner_text()).strip().split("\n")[0][:80]
                        except Exception:
                            title = ""

                    # 封面图
                    cover = ""
                    img = await card.query_selector("img")
                    if img:
                        for attr in ("src", "data-src"):
                            try:
                                cover = (await img.get_attribute(attr)) or ""
                            except Exception:
                                cover = ""
                            if cover:
                                break
                        if cover and cover.startswith("//"):
                            cover = "https:" + cover
                        cover = cover.split("~")[0]  # 去掉压缩参数尾巴

                    # 作品链接
                    link = ""
                    try:
                        href = await card.get_attribute("href")
                        if href:
                            link = _abs_url(href)
                    except Exception:
                        pass

                    # 点赞数（文本里找）
                    likes = ""
                    try:
                        txt = (await card.inner_text()).strip()
                        m = re.search(r"([\d.]+[万wW]?)", txt)
                        if m:
                            likes = m.group(1)
                    except Exception:
                        pass

                    if title or cover:
                        works.append({"title": title, "cover": cover, "link": link, "likes": likes})
                except Exception:
                    continue
            if works:
                break

        # 兜底：若卡片选择器全部失效，尝试读网格里所有 a 标签
        if not works:
            try:
                anchors = await page.query_selector_all("a[href*='/video/'], a[href*='/note/']")
                for a in anchors[:limit]:
                    try:
                        href = await a.get_attribute("href")
                        if not href:
                            continue
                        title = (await a.get_attribute("title")) or ""
                        img = await a.query_selector("img")
                        cover = ""
                        if img:
                            cover = (await img.get_attribute("src")) or ""
                        if title or cover:
                            works.append({
                                "title": title,
                                "cover": cover,
                                "link": _abs_url(href),
                                "likes": "",
                            })
                    except Exception:
                        continue
            except Exception:
                pass
        return works[:limit]

    # ── 搜索视频 ────────────────────────────────────────────────
    async def search_videos(self, keyword: str, limit: int = 8) -> list[dict]:
        """搜索抖音视频，返回标题/作者/点赞/链接。"""
        page = self._bm.page
        url = f"https://www.douyin.com/search/{keyword}"
        try:
            await self._bm.navigate(url)
        except Exception as exc:
            logger.error(f"打开搜索页失败: {exc}")
            return []
        await asyncio.sleep(4)

        # 滚动加载更多结果
        for _ in range(3):
            try:
                await page.mouse.wheel(0, 1200)
            except Exception:
                pass
            await asyncio.sleep(1.0)

        results: list[dict] = []
        # 搜索结果卡片选择器（多级兜底）
        search_selectors = [
            "li[class*='search-result-card']",
            "div[class*='search-result']",
            "li[class*='video-card']",
            "div[class*='video-card']",
            "a[href*='/video/']",
            "a[href*='/note/']",
        ]
        seen_links: set[str] = set()
        for sel in search_selectors:
            try:
                cards = await page.query_selector_all(sel)
            except Exception:
                continue
            if not cards:
                continue
            for card in cards[:limit * 3]:
                try:
                    link = ""
                    try:
                        href = await card.get_attribute("href")
                        if href:
                            link = _abs_url(href)
                    except Exception:
                        pass
                    if not link or "/video/" not in link and "/note/" not in link:
                        continue
                    if link in seen_links:
                        continue
                    seen_links.add(link)

                    title = ""
                    for attr in ("title", "aria-label", "alt"):
                        try:
                            title = (await card.get_attribute(attr)) or ""
                        except Exception:
                            title = ""
                        if title:
                            break
                    if not title:
                        try:
                            title = (await card.inner_text()).strip().split("\n")[0][:80]
                        except Exception:
                            title = ""

                    # 作者名（尽量取）
                    author = ""
                    try:
                        txt = (await card.inner_text()).strip()
                        parts = [p.strip() for p in txt.split("\n") if p.strip()]
                        if len(parts) > 1:
                            author = parts[1][:30]
                    except Exception:
                        pass

                    if title:
                        results.append({"title": title, "author": author, "link": link})
                    if len(results) >= limit:
                        break
                except Exception:
                    continue
            if results:
                break
        return results[:limit]

    # ── 视频评论 ────────────────────────────────────────────────
    async def fetch_video_comments(self, video_url: str, limit: int = 8) -> list[dict]:
        """抓取视频页热门评论。"""
        page = self._bm.page
        try:
            await self._bm.navigate(video_url)
        except Exception as exc:
            logger.error(f"打开视频页失败: {exc}")
            return []
        await asyncio.sleep(4)
        # 滚动触发评论加载
        for _ in range(3):
            try:
                await page.mouse.wheel(0, 1000)
            except Exception:
                pass
            await asyncio.sleep(1.0)

        comments: list[dict] = []
        # 评论选择器（多级兜底）
        comment_selectors = [
            "div[class*='comment-item']",
            "li[class*='comment-item']",
            "div[class*='comment-list'] > div",
            "div[class*='comment-content']",
            "[data-e2e*='comment-item']",
        ]
        for sel in comment_selectors:
            try:
                items = await page.query_selector_all(sel)
            except Exception:
                continue
            if not items:
                continue
            for it in items[:limit * 3]:
                try:
                    txt = (await it.inner_text()).strip()
                    if not txt:
                        continue
                    # 过滤掉明显的 UI 文案
                    if txt in ("评论", "共条回复", "展开", "更多"):
                        continue
                    lines = [l.strip() for l in txt.split("\n") if l.strip()]
                    # 去重：短文案或时间戳行跳过
                    content = ""
                    for l in lines:
                        if re.match(r"^\d+分钟前|^\d+小时前|^\d+天前|^昨天|^刚刚|^\d{4}-\d{2}-\d{2}", l):
                            continue
                        if l in ("回复", "点赞", "分享"):
                            continue
                        content = l
                        break
                    if content and len(content) >= 2:
                        comments.append({"content": content[:120], "raw": txt[:200]})
                    if len(comments) >= limit:
                        break
                except Exception:
                    continue
            if comments:
                break
        return comments[:limit]

    # ── 评论回复（DOM） ────────────────────────────────────────
    async def reply_to_comment(
        self,
        video_url: str,
        target_text: str,
        reply_text: str,
        dry_run: bool = False,
    ) -> tuple[bool, str]:
        """回复视频评论区里包含 target_text 的那条评论。

        返回 (ok, message)。dry_run=True 时只定位、不输入、不发送。
        """
        target_text = str(target_text or "").strip()
        reply_text = str(reply_text or "").strip()
        if not target_text:
            return False, "缺少评论关键词"
        if not reply_text:
            return False, "缺少回复内容"
        page = self._bm.page
        if page is None:
            await self._bm.start()
            page = self._bm.page
        try:
            await self._bm.navigate(video_url)
        except Exception as exc:
            return False, f"打开视频页失败: {exc}"
        await asyncio.sleep(4)
        for _ in range(3):
            try:
                await page.mouse.wheel(0, 1200)
            except Exception:
                pass
            await asyncio.sleep(1)

        if await self._captcha_visible(page):
            return False, "页面出现验证码/安全验证，已停止"

        selectors = [
            "[data-e2e='comment-item']",
            "[data-e2e=\"comment-item\"]",
            "div[class*='commentItem']",
            "div[class*='comment-item']",
            "li[class*='comment-item']",
        ]
        items = []
        for sel in selectors:
            try:
                items = await page.query_selector_all(sel)
            except Exception:
                items = []
            if items:
                break
        if not items:
            return False, "没找到评论列表（可能未加载或页面改版）"

        target_item = None
        for item in items[:40]:
            try:
                text = (await item.inner_text()).strip()
            except Exception:
                continue
            if target_text in text:
                target_item = item
                break
        if target_item is None:
            return False, "没找到匹配的评论"
        if dry_run:
            return True, "已定位到评论（dry-run，未发送）"

        clicked = await target_item.evaluate(
            """(el) => {
                const nodes = Array.from(el.querySelectorAll('*'));
                const btn = nodes.find((n) => {
                    const t = (n.innerText || '').trim();
                    return t === '回复' && n.getBoundingClientRect().width > 0;
                });
                if (!btn) return false;
                btn.click();
                return true;
            }"""
        )
        if not clicked:
            return False, "没找到这条评论的「回复」按钮"
        await asyncio.sleep(1.2)

        editor = await page.query_selector(".public-DraftEditor-content")
        if editor is None:
            editor = await page.query_selector("[contenteditable='true']")
        if editor is None:
            return False, "没找到评论输入框"
        try:
            await editor.click()
            await editor.evaluate("(el) => el.focus()")
        except Exception:
            pass
        await asyncio.sleep(0.3)
        try:
            await page.keyboard.press("Control+A")
            await page.keyboard.press("Backspace")
        except Exception:
            pass
        await page.keyboard.type(reply_text, delay=55)
        await asyncio.sleep(0.6)

        sent = await page.evaluate(
            """() => {
                const roots = Array.from(document.querySelectorAll(
                    '[class*="comment-input-inner-container"], #comment-input-container'
                ));
                for (const root of roots) {
                    for (const svg of root.querySelectorAll('svg')) {
                        const html = (svg.outerHTML || '').toLowerCase();
                        if (html.includes('fe2c55')) {
                            let el = svg;
                            for (let i = 0; i < 3 && el.parentElement; i++) {
                                el = el.parentElement;
                            }
                            el.click();
                            return true;
                        }
                    }
                }
                return false;
            }"""
        )
        if not sent:
            try:
                await page.keyboard.press("Enter")
            except Exception:
                return False, "没找到发送按钮，Enter 也失败"
        await asyncio.sleep(2.5)

        if await self._captcha_visible(page):
            return False, "发送后出现验证码/安全验证，结果未知，请勿重发"
        try:
            editor_text = (await editor.inner_text()).strip()
        except Exception:
            editor_text = ""
        try:
            body_text = await page.inner_text("body")
        except Exception:
            body_text = ""
        if reply_text[:20] in body_text or not editor_text:
            return True, "评论回复已发送"
        return False, "发送后没读到回复，可能失败（请勿重发）"

    async def _captcha_visible(self, page) -> bool:
        for sel in (
            "iframe[src*='verifycenter']",
            "iframe[src*='captcha']",
            "iframe[src*='/captcha']",
            "[class*='captcha']",
            "[class*='slide-verify']",
        ):
            try:
                el = await page.query_selector(sel)
                if el and await el.is_visible():
                    return True
            except Exception:
                continue
        try:
            text = await page.inner_text("body")
            return ("验证码" in text) or ("安全验证" in text)
        except Exception:
            return False

    # ── 视频下载直链 ────────────────────────────────────────────
    async def extract_video_download(self, video_url: str) -> Optional[dict]:
        """提取视频无水印直链（meta + 页面 JSON 双重兜底）。"""
        page = self._bm.page
        try:
            await self._bm.navigate(video_url)
        except Exception as exc:
            logger.error(f"打开视频页失败: {exc}")
            return None
        await asyncio.sleep(3.5)
        try:
            info = await page.evaluate(
                """() => {
                    const pick = (sel) => {
                        const el = document.querySelector(sel);
                        return el ? (el.content || el.textContent || '').trim() : '';
                    };
                    const title = pick("meta[property='og:title']") || document.title;
                    let playUrl = pick("meta[property='og:video:url']") || pick("meta[property='og:video']");
                    // 从页面 JSON 里找 playAddr（带完整签名的直链）
                    if (!playUrl) {
                        const m = document.documentElement.innerHTML.match(/"playAddr"\\s*:\\s*"([^"]+)"/);
                        if (m) playUrl = m[1].replace(/\\\\u002F/g, '/');
                    }
                    if (!playUrl) {
                        const m2 = document.documentElement.innerHTML.match(/"playApi"\\s*:\\s*"([^"]+)"/);
                        if (m2) playUrl = m2[1];
                    }
                    return {
                        title: title.replace(/ - 抖音$/, ''),
                        cover: pick("meta[property='og:image']"),
                        play_url: playUrl || '',
                    };
                }"""
            )
            if info and (info.get("play_url") or info.get("cover")):
                return info
        except Exception as exc:
            logger.debug(f"视频直链提取失败: {exc}")
        return None

    # ── 用户主页资料 ────────────────────────────────────────────
    async def fetch_user_profile(self, sec_uid: str) -> Optional[dict]:
        """抓取用户主页资料（昵称/签名/粉丝/作品数）。"""
        page = self._bm.page
        url = f"https://www.douyin.com/user/{sec_uid}"
        try:
            await self._bm.navigate(url)
        except Exception as exc:
            logger.error(f"打开用户主页失败: {exc}")
            return None
        await asyncio.sleep(4)
        try:
            profile = await page.evaluate(
                """() => {
                    const txt = (el) => el ? (el.textContent || '').trim() : '';
                    const nickname = txt(document.querySelector("[data-e2e='user-title'], .nickname, h1, [class*='nickname']"));
                    const signature = txt(document.querySelector("[data-e2e='user-signature'], [class*='signature'], [class*='desc']"));
                    const body = document.body ? document.body.innerText : '';
                    let fans = '', works = '', likes = '';
                    const mFans = body.match(/([\\d.]+[万wW]?)\\s*粉丝/);
                    const mWorks = body.match(/([\\d.]+[万wW]?)\\s*作品/);
                    const mLikes = body.match(/([\\d.]+[万wW]?)\\s*获赞/);
                    if (mFans) fans = mFans[1];
                    if (mWorks) works = mWorks[1];
                    if (mLikes) likes = mLikes[1];
                    return {nickname, signature, fans, works, likes};
                }"""
            )
            if profile and profile.get("nickname"):
                return profile
        except Exception as exc:
            logger.debug(f"主页资料提取失败: {exc}")
        return None

    # ── 抖音热榜 ────────────────────────────────────────────────
    async def fetch_hot_list(self, limit: int = 10) -> list[dict]:
        """抓取抖音热点榜。"""
        page = self._bm.page
        try:
            await self._bm.navigate("https://www.douyin.com/hot")
        except Exception as exc:
            logger.error(f"打开热榜失败: {exc}")
            return []
        await asyncio.sleep(4)

        hot: list[dict] = []
        hot_selectors = [
            "li[class*='hot-item']",
            "div[class*='hot-item']",
            "div[class*='hot-list'] li",
            "ul[class*='hot'] li",
            "[data-e2e*='hot-item']",
            "a[href*='/hot/']",
        ]
        seen: set[str] = set()
        for sel in hot_selectors:
            try:
                items = await page.query_selector_all(sel)
            except Exception:
                continue
            if not items:
                continue
            for it in items[:limit * 2]:
                try:
                    txt = (await it.inner_text()).strip()
                    if not txt:
                        continue
                    lines = [l.strip() for l in txt.split("\n") if l.strip()]
                    if not lines:
                        continue
                    # 标题通常是第一个有效行
                    title = lines[0]
                    # 数字排名行跳过
                    if re.match(r"^\d+$", title) and len(lines) > 1:
                        title = lines[1]
                    if title in seen or len(title) < 2:
                        continue
                    seen.add(title)
                    hot.append({"title": title[:50], "rank": len(hot) + 1})
                    if len(hot) >= limit:
                        break
                except Exception:
                    continue
            if hot:
                break
        return hot[:limit]

    # ── 视频元数据 ──────────────────────────────────────────────
    async def extract_video_meta(self, video_url: str) -> Optional[dict]:
        """打开视频页提取 meta（标题/描述/封面/作者）。"""
        page = self._bm.page
        try:
            await self._bm.navigate(video_url)
        except Exception as exc:
            logger.error(f"打开视频页失败: {exc}")
            return None
        await asyncio.sleep(3.5)
        try:
            meta = await page.evaluate(
                """() => {
                    const pick = (sel) => {
                        const el = document.querySelector(sel);
                        return el ? (el.content || el.textContent || '').trim() : '';
                    };
                    const title = pick("meta[property='og:title']") || document.title;
                    return {
                        title: title.replace(/ - 抖音$/, ''),
                        description: pick("meta[property='og:description']"),
                        cover: pick("meta[property='og:image']"),
                        video_url: pick("meta[property='og:video:url']") || location.href,
                    };
                }"""
            )
            if meta and (meta.get("title") or meta.get("cover")):
                return meta
        except Exception as exc:
            logger.debug(f"视频 meta 提取失败: {exc}")
        return None

    async def download_image(self, url: str, dest: str) -> bool:
        """用浏览器上下文下载图片（带登录态，反爬友好）。"""
        if not url:
            return False
        try:
            resp = await self._bm.context.request.get(url, timeout=30000)
            if resp and resp.ok:
                data = await resp.body()
                Path(dest).parent.mkdir(parents=True, exist_ok=True)
                Path(dest).write_bytes(data)
                return True
        except Exception as exc:
            logger.debug(f"图片下载失败: {exc}")
        return False

    # ── 会话列表 / 消息记录（WUI 私信页） ─────────────────────────
    async def fetch_conversations(self, limit: int = 10) -> list[dict]:
        """返回会话列表，附带每个会话最后一条消息预览。"""
        try:
            await self._bm.page.reload(wait_until="domcontentloaded", timeout=30000)
        except Exception:
            pass
        await asyncio.sleep(2)
        try:
            await self._bm.page.wait_for_selector(
                "[data-e2e='conversation-item'], "
                "div[class*='ConversationItemwrapper']",
                timeout=8000,
            )
        except Exception:
            pass

        convs = await self._list_conversations()
        out: list[dict] = []
        for conv in convs[:limit]:
            conv_id = conv.get("id") or conv.get("name") or ""
            if not conv_id:
                continue
            last = ""
            try:
                msg = await self._read_latest_message(conv)
                if msg and msg.content:
                    last = msg.content[:80]
            except Exception:
                pass
            out.append({"name": conv.get("name", ""), "last": last})
        return out

    async def fetch_messages(self, conv_name: str, limit: int = 30) -> list[dict]:
        """打开指定会话，读取最近消息列表（尽量区分发送方向）。"""
        page = self._bm.page
        try:
            if "/chat" not in page.url:
                await self._bm.navigate(MESSAGES_URL)
                await asyncio.sleep(2)
        except Exception:
            pass

        # 找到目标会话并点击
        convs = await self._list_conversations()
        target = None
        for c in convs:
            if c.get("name") == conv_name:
                target = c
                break
        if target is None:
            return []
        try:
            await target["el"].click()
        except Exception:
            return []
        await asyncio.sleep(1.8)

        # 一次性 evaluate：收集消息气泡文本 + 方向（自身/对方）
        try:
            bubbles = await page.evaluate(
                """(maxCount) => {
                    const selectors = [
                        "div[class*='message-content']",
                        "div[class*='bubble']",
                        "div[class*='msg-content']",
                        "div[class*='chat-message']",
                        "[data-e2e*='message']",
                    ];
                    let nodes = [];
                    for (const s of selectors) {
                        const list = document.querySelectorAll(s);
                        if (list.length) { nodes = Array.from(list); break; }
                    }
                    const out = [];
                    const seen = new Set();
                    for (const n of nodes.slice(-maxCount)) {
                        const txt = (n.innerText || '').trim();
                        if (!txt) continue;
                        const clean = txt.replace(/^\\d+:\\d+$/, '').trim();
                        if (!clean || clean.length < 1 || seen.has(clean)) continue;
                        seen.add(clean);
                        let el = n, cls = '';
                        for (let i = 0; i < 5 && el; i++) {
                            const c = (typeof el.className === 'string') ? el.className : '';
                            cls += ' ' + c;
                            el = el.parentElement;
                        }
                        const self = /self|mine|right|owner|send/i.test(cls);
                        out.push({ content: clean.slice(0, 500), self });
                    }
                    return out;
                }""",
                limit,
            )
            if bubbles:
                return bubbles
        except Exception as exc:
            logger.debug(f"消息气泡提取失败: {exc}")

        # 兜底：读整个消息面板文本
        try:
            panel = await page.query_selector(
                "div[class*='chat-dialog'], div[class*='message-panel'], div[class*='chat-content']"
            )
            if panel:
                raw = (await panel.inner_text()).strip()
                lines = [l.strip() for l in raw.split("\n") if l.strip()]
                bubbles = []
                for l in lines[-limit:]:
                    if re.match(r"^\d+:\d+$", l) or l in ("昨天", "今天", "刚刚"):
                        continue
                    bubbles.append({"content": l[:500], "self": False})
                return bubbles
        except Exception:
            pass
        return []

    # ── 我的主页 / 点赞 / 收藏 / 改名（WUI 我的主页页） ──────────────
    async def fetch_my_sec_uid(self) -> Optional[str]:
        """获取当前登录账号自己的 sec_uid（导航到 user/self 让抖音跳转后读 URL）。"""
        page = self._bm.page
        try:
            await self._bm.navigate("https://www.douyin.com/user/self")
        except Exception as exc:
            logger.error(f"打开我的主页失败: {exc}")
            return None
        await asyncio.sleep(4)
        try:
            m = re.search(r"/user/([A-Za-z0-9_\-]+)", page.url)
            if m and m.group(1) not in ("self", "follow", "fans"):
                return m.group(1)
        except Exception:
            pass
        # 兜底：从页面 a 标签里找自己的主页链接（当前用户）
        try:
            links = await page.query_selector_all("a[href*='/user/']")
            for link in links[:20]:
                href = await link.get_attribute("href")
                if not href:
                    continue
                m = re.search(r"/user/([A-Za-z0-9_\-]+)", href)
                if m and m.group(1) not in ("self", "follow", "fans"):
                    return m.group(1)
        except Exception:
            pass
        return None

    async def fetch_my_profile(self) -> Optional[dict]:
        """抓取当前登录账号的主页资料（头像/昵称/签名/粉丝/获赞/作品数）。"""
        sec_uid = await self.fetch_my_sec_uid()
        if not sec_uid:
            return None
        profile = await self.fetch_user_profile(sec_uid)
        if not profile:
            return None
        profile["sec_uid"] = sec_uid
        # 额外抓头像
        try:
            page = self._bm.page
            avatar = await page.evaluate(
                """() => {
                    const img = document.querySelector("img[class*='avatar'], [data-e2e='user-avatar'] img, [class*='avatar'] img");
                    return img ? (img.src || '') : '';
                }"""
            )
            if avatar:
                profile["avatar"] = avatar
        except Exception:
            pass
        return profile

    async def fetch_user_works_tab(self, sec_uid: str, tab: str = "post", limit: int = 12) -> list[dict]:
        """抓取用户主页作品列表，tab: post=作品 / like=点赞 / favorite=收藏。"""
        page = self._bm.page
        url = f"https://www.douyin.com/user/{sec_uid}"
        if tab == "like":
            url += "?tab=like"
        elif tab == "favorite":
            url += "?tab=favorite"
        try:
            await self._bm.navigate(url)
        except Exception as exc:
            logger.error(f"打开用户主页({tab})失败: {exc}")
            return []
        await asyncio.sleep(4)
        for _ in range(4):
            try:
                await page.mouse.wheel(0, 1500)
            except Exception:
                pass
            await asyncio.sleep(1.2)
        return await self._grab_works_cards(page, limit)

    async def _grab_works_cards(self, page, limit: int) -> list[dict]:
        """从已打开的主页抓取作品卡片（供 fetch_user_works / tab 复用）。"""
        work_selectors = [
            "li[class*='work-card']",
            "li[class*='video-card']",
            "div[class*='work-card']",
            "a[class*='video-card']",
            "li[data-e2e*='user-post']",
            "div[class*='user-post']",
            "ul[class*='works'] li",
            "li[class*='content-item']",
            "div[class*='content-item']",
        ]
        works: list[dict] = []
        for sel in work_selectors:
            try:
                cards = await page.query_selector_all(sel)
            except Exception:
                continue
            if not cards:
                continue
            for card in cards[:limit]:
                try:
                    title = ""
                    for attr in ("title", "aria-label", "alt"):
                        try:
                            title = (await card.get_attribute(attr)) or ""
                        except Exception:
                            title = ""
                        if title:
                            break
                    if not title:
                        try:
                            title = (await card.inner_text()).strip().split("\n")[0][:80]
                        except Exception:
                            title = ""
                    cover = ""
                    img = await card.query_selector("img")
                    if img:
                        for attr in ("src", "data-src"):
                            try:
                                cover = (await img.get_attribute(attr)) or ""
                            except Exception:
                                cover = ""
                            if cover:
                                break
                        if cover and cover.startswith("//"):
                            cover = "https:" + cover
                        cover = cover.split("~")[0]
                    link = ""
                    try:
                        href = await card.get_attribute("href")
                        if href:
                            link = _abs_url(href)
                    except Exception:
                        pass
                    likes = ""
                    try:
                        txt = (await card.inner_text()).strip()
                        m = re.search(r"([\d.]+[万wW]?)", txt)
                        if m:
                            likes = m.group(1)
                    except Exception:
                        pass
                    if title or cover:
                        works.append({"title": title, "cover": cover, "link": link, "likes": likes})
                except Exception:
                    continue
            if works:
                break
        if not works:
            try:
                anchors = await page.query_selector_all("a[href*='/video/'], a[href*='/note/']")
                for a in anchors[:limit]:
                    try:
                        href = await a.get_attribute("href")
                        if not href:
                            continue
                        title = (await a.get_attribute("title")) or ""
                        img = await a.query_selector("img")
                        cover = ""
                        if img:
                            cover = (await img.get_attribute("src")) or ""
                        if title or cover:
                            works.append({
                                "title": title,
                                "cover": cover,
                                "link": _abs_url(href),
                                "likes": "",
                            })
                    except Exception:
                        continue
            except Exception:
                pass
        return works[:limit]

    async def update_my_nickname(self, new_name: str) -> tuple[bool, str]:
        """在编辑资料弹窗里修改昵称。

        返回 (成功?, 提示消息)。抖音昵称修改入口：主页 → 编辑资料 → 昵称输入框。
        """
        if not new_name or not new_name.strip():
            return False, "昵称不能为空"
        new_name = new_name.strip()[:30]
        page = self._bm.page
        try:
            # 确保在主页
            if "/user/" not in page.url:
                await self._bm.navigate("https://www.douyin.com/user/self")
                await asyncio.sleep(4)
            # 找"编辑资料"按钮并点击
            clicked = False
            edit_selectors = [
                "button[class*='edit-profile']",
                "button[class*='edit-info']",
                "button[class*='edit']",
                "a[class*='edit-profile']",
                "a[class*='edit-info']",
                "[data-e2e*='edit-profile']",
            ]
            for sel in edit_selectors:
                try:
                    btn = await page.query_selector(sel)
                    if btn:
                        await btn.click()
                        clicked = True
                        break
                except Exception:
                    continue
            if not clicked:
                # 兜底：按文本找按钮
                try:
                    btns = await page.query_selector_all("button, a")
                    for b in btns:
                        try:
                            t = (await b.inner_text()).strip()
                        except Exception:
                            continue
                        if t == "编辑资料" or "编辑资料" in t:
                            await b.click()
                            clicked = True
                            break
                except Exception:
                    pass
            if not clicked:
                return False, "找不到「编辑资料」按钮，请确认已登录"
            await asyncio.sleep(2)
            # 找昵称输入框
            nick_input = None
            nick_selectors = [
                "input[placeholder*='昵称']",
                "input[class*='nickname']",
                "input[class*='name']",
                "[data-e2e*='nickname'] input",
                "input[type='text']",
            ]
            for sel in nick_selectors:
                try:
                    el = await page.query_selector(sel)
                    if el:
                        nick_input = el
                        break
                except Exception:
                    continue
            if nick_input is None:
                return False, "找不到昵称输入框（可能编辑弹窗未弹出）"
            # 清空并输入新昵称
            await nick_input.click()
            await asyncio.sleep(0.3)
            await page.keyboard.press("Control+A")
            await page.keyboard.press("Backspace")
            await asyncio.sleep(0.2)
            await page.keyboard.type(new_name, delay=60)
            await asyncio.sleep(0.5)
            # 点保存
            saved = False
            save_selectors = [
                "button[class*='save']",
                "button[class*='submit']",
                "button[class*='confirm']",
                "button:has-text('保存')",
            ]
            for sel in save_selectors:
                try:
                    btn = await page.query_selector(sel)
                    if btn:
                        await btn.click()
                        saved = True
                        break
                except Exception:
                    continue
            if not saved:
                try:
                    btns = await page.query_selector_all("button")
                    for b in btns:
                        try:
                            t = (await b.inner_text()).strip()
                        except Exception:
                            continue
                        if t in ("保存", "完成", "确定"):
                            await b.click()
                            saved = True
                            break
                except Exception:
                    pass
            await asyncio.sleep(1.5)
            if saved:
                return True, f"昵称已修改为「{new_name}」（抖音侧可能需刷新页面生效）"
            return True, f"已输入新昵称「{new_name}」，但没找到保存按钮，请到远程浏览器手动点保存"
        except Exception as exc:
            logger.exception(f"[douyin] 修改昵称失败: {exc}")
            return False, f"修改昵称失败：{exc}"

    # ── 状态 ────────────────────────────────────────────────────
    async def status(self) -> dict:
        return {
            "authenticated": self._bm.is_authenticated,
            "conversations_tracked": len(self._last_snapshot),
        }

    def reset_snapshot(self) -> None:
        """清空快照（退出登录时用）。"""
        self._last_snapshot = {}
