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
import time
from dataclasses import dataclass, field
from pathlib import Path
from typing import Optional
from urllib.parse import quote, urlencode

logger = logging.getLogger("douyin.client")

MESSAGES_URL = "https://www.douyin.com/chat"
BASE_URL = "https://www.douyin.com"

# 发布评论接口需要的浏览器指纹参数（和插件 UA 保持一致：Linux / Chrome 125）
_COMMON_WEB = {
    "device_platform": "webapp",
    "aid": "6383",
    "channel": "channel_pc_web",
    "pc_client_type": "1",
    "version_code": "190500",
    "version_name": "19.5.0",
    "cookie_enabled": "true",
    "screen_width": "1440",
    "screen_height": "900",
    "browser_language": "zh-CN",
    "browser_platform": "Linux x86_64",
    "browser_name": "Chrome",
    "browser_version": "125.0.0.0",
    "engine_name": "Blink",
    "engine_version": "125.0.0.0",
    "os_name": "Linux",
    "os_version": "10",
    "platform": "PC",
}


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

SEND_SELECTORS = [
    ".e2e-send-msg-btn",
    "svg.e2e-send-msg-btn",
    "[class*='publishRedBtn']",
    "[class*='publishBtn']",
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
    is_self: bool = False

    @property
    def key(self) -> str:
        """去重键：会话 + 内容（不含读取时间，避免同一消息被重复处理）。"""
        return f"{self.conversation_id}|{self.content}|{'|'.join(self.images[-1:])}"


class DouyinClient:
    """抖音网页版私信客户端。"""

    def __init__(self, browser_manager) -> None:
        self._bm = browser_manager
        self._last_snapshot: dict[str, str] = {}  # conv_id -> 最后一条消息内容
        self._preview_snapshot: dict[str, str] = {}  # conv_id -> 会话列表预览
        self._lock = asyncio.Lock()  # 串行化页面操作，避免轮询和面板互相抢页面
        self._last_poll_ts = 0.0
        try:
            self._snapshot_path = Path(browser_manager._data_dir) / "chat_snapshots.json"
        except Exception:
            self._snapshot_path = None
        self._load_snapshots()

    def _load_snapshots(self) -> None:
        if self._snapshot_path is None:
            return
        try:
            data = json.loads(self._snapshot_path.read_text(encoding="utf-8"))
            self._preview_snapshot = dict(data.get("preview") or {})
            self._last_snapshot = dict(data.get("last") or {})
            logger.info(
                f"[douyin] 已恢复会话快照 {len(self._preview_snapshot)} 个"
            )
        except Exception:
            pass

    def _save_snapshots(self) -> None:
        if self._snapshot_path is None:
            return
        try:
            data = {
                "preview": self._preview_snapshot,
                "last": self._last_snapshot,
            }
            tmp = self._snapshot_path.with_suffix(".tmp")
            tmp.write_text(
                json.dumps(data, ensure_ascii=False),
                encoding="utf-8",
            )
            tmp.replace(self._snapshot_path)
        except Exception as exc:
            logger.debug(f"[douyin] 保存会话快照失败: {exc}")

    @staticmethod
    def _recent_time_text(text: str) -> bool:
        """判断会话列表的时间文本是不是最近消息，避免重启后回旧消息。"""
        text = str(text or "").strip()
        if not text:
            return True
        if "刚刚" in text or "今天" in text:
            return True
        m = re.search(r"(\d+)\s*分钟前", text)
        if m:
            return int(m.group(1)) <= 30
        m = re.search(r"(\d+)\s*小时前", text)
        if m:
            return int(m.group(1)) <= 2
        # 昨天/日期/更早：不自动回复
        return False

    # ── 页面准备 ────────────────────────────────────────────────
    async def ensure_ready(self) -> bool:
        """确保已登录且私信页可用。"""
        async with self._lock:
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
        async with self._lock:
            return await self._poll_new_messages_locked()

    async def _poll_new_messages_locked(self) -> list[DouyinMessage]:
        try:
            page = self._bm.page
            if "/chat" not in (page.url or ""):
                await self._bm.navigate(MESSAGES_URL)
                await asyncio.sleep(3)
            else:
                # 已在私信页就别 reload，抖音是 SPA，列表会自己更新；
                # 频繁 reload 会导致点击时页面还没 hydrate，会话点不开。
                await asyncio.sleep(1)
        except Exception:
            pass
        await asyncio.sleep(2)
        try:
            await self._bm.page.wait_for_selector(
                "[data-e2e='conversation-item'], "
                "div[class*='ConversationItemwrapper']",
                timeout=8000,
            )
            try:
                await self._bm.page.wait_for_selector(
                    "[class~='conversationConversationItemtitle']",
                    timeout=5000,
                )
            except Exception:
                pass
            # 等预览文本渲染出来，否则这一轮不判断
            for _ in range(10):
                try:
                    hint = await self._bm.page.query_selector(
                        "[class*='ConversationItemHinttextBox']"
                    )
                    if hint and (await hint.inner_text()).strip():
                        break
                except Exception:
                    pass
                await asyncio.sleep(0.5)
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
            preview = str(conv.get("preview") or "").strip()
            if not preview:
                # 页面还没渲染出预览时不打开会话，避免每轮误点
                continue
            preview_key = preview
            prev_preview = self._preview_snapshot.get(conv_id)
            if prev_preview is None:
                # 首次只记录当前预览，不把历史消息当新消息
                self._preview_snapshot[conv_id] = preview_key
                self._save_snapshots()
                continue
            if preview_key == prev_preview:
                continue
            # 重启后可能看到旧消息：只处理最近 30 分钟/2 小时内的
            if not self._recent_time_text(conv.get("time")):
                self._preview_snapshot[conv_id] = preview_key
                self._save_snapshots()
                logger.info(
                    f"[douyin] 会话 {conv_id} 变更但时间较旧"
                    f"（{conv.get('time')}），只更新快照不回复"
                )
                continue
            try:
                msg = await self._read_latest_message(conv)
            except Exception as exc:
                logger.debug(f"读取会话 {conv_id} 失败: {exc}")
                continue
            if not msg or (not msg.content and not msg.images):
                continue
            self._preview_snapshot[conv_id] = preview_key
            self._save_snapshots()
            # 自己发的最后一条不当作新消息，避免自问自答
            if msg.is_self:
                continue

            last = self._last_snapshot.get(conv_id, "")
            cur = msg.content or ("[图片]" + ("|".join(msg.images[-1:]) if msg.images else ""))
            if cur != last:
                self._last_snapshot[conv_id] = cur
                self._save_snapshots()
                new_msgs.append(msg)
        self._last_poll_ts = time.time()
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
                            name = ""
                            title_el = await it.query_selector(
                                "[class~='conversationConversationItemtitle'], "
                                "[class~='ConversationItemtitle']"
                            )
                            if title_el:
                                name = (await title_el.inner_text()).strip()
                                name = name.split("\n")[0].strip()
                            if not name:
                                raw = (await it.inner_text()).strip()
                                name = raw.split("\n")[0].strip() if "\n" in raw else raw
                            name = name.strip()[:40]
                            preview = ""
                            try:
                                desc_el = await it.query_selector(
                                    "[class*='ConversationItemHinttextBox'], "
                                    "[class*='ConversationItemDescleft']"
                                )
                                if desc_el:
                                    preview = (await desc_el.inner_text()).strip()
                            except Exception:
                                preview = ""
                            time_text = ""
                            try:
                                time_el = await it.query_selector(
                                    "[class*='ConversationItemTagNextToTitletimeStr']"
                                )
                                if time_el:
                                    time_text = (await time_el.inner_text()).strip()
                            except Exception:
                                time_text = ""
                            if name:
                                out.append({
                                    "id": name,
                                    "name": name,
                                    "preview": preview[:120],
                                    "time": time_text[:20],
                                    "el": it,
                                })
                        except Exception:
                            continue
                    if out:
                        return out
            except Exception:
                continue
        return []

    async def _extract_message_nodes(self, limit: int = 30) -> list[dict]:
        """提取消息气泡，返回 DOM 顺序（抖音当前是最新在上）。"""
        page = self._bm.page
        try:
            rows = await page.evaluate(
                """(maxCount) => {
                    const boxes = Array.from(document.querySelectorAll(
                        "div[class*='messageMessageBoxcontentBox']"
                    ));
                    const out = [];
                    for (const b of boxes.slice(0, maxCount)) {
                        const txtEl = b.querySelector(
                            "[class*='MessageItemTextbubbleTextContent'], [class*='TextMessageTextpureText']"
                        );
                        let text = (txtEl ? txtEl.innerText : b.innerText) || '';
                        text = text.replace(/^(已读|未读)$/gm, '').trim();
                        const self = /isFromMe/.test(String(b.className || ''));
                        const images = Array.from(b.querySelectorAll('img'))
                            .map(i => i.src || '')
                            .filter(s => s.startsWith('http'));
                        if (text || images.length) {
                            out.push({
                                content: text.slice(0, 2000),
                                self,
                                images: images.slice(-5),
                            });
                        }
                    }
                    return out;
                }""",
                limit,
            )
            return rows or []
        except Exception as exc:
            logger.debug(f"提取消息气泡失败: {exc}")
            return []

    async def _read_latest_message(self, conv: dict) -> Optional[DouyinMessage]:
        """点击会话，读取最新一条消息。"""
        conv_id = conv.get("id") or conv.get("name") or ""
        if not conv_id:
            return None
        if not await self.open_conversation(conv_id):
            return None
        try:
            await self._bm.page.wait_for_selector(
                "[class*='messageMessageBoxcontentBox']", timeout=5000
            )
        except Exception:
            pass
        await asyncio.sleep(1.2)

        rows = await self._extract_message_nodes(20)
        if not rows:
            return None

        # DOM 顺序：最新在上；取第一条非空消息
        latest = rows[0]
        content = (latest.get("content") or "").strip()
        images = latest.get("images") or []
        content = re.sub(r"^\d+:\d+$", "", content).strip()
        content = re.sub(r"^(昨天|今天|刚刚)$", "", content).strip()
        if not content and not images:
            return None

        # 连续发送的多条：从最新往回收集，直到遇到自己发的消息为止
        recent_user = []
        for row in rows:
            if row.get("self"):
                break
            text = (row.get("content") or "").strip()
            text = re.sub(r"^\d+:\d+$", "", text).strip()
            if text:
                recent_user.append(text)
            elif row.get("images"):
                recent_user.append("[图片]")
        recent_user.reverse()

        return DouyinMessage(
            conversation_id=conv_id,
            sender_name=conv.get("name", ""),
            content=content[:2000],
            images=images[-5:],
            ts=asyncio.get_event_loop().time(),
            raw={"recent_user": recent_user},
            is_self=bool(latest.get("self")),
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
                    title_el = await it.query_selector(
                        "[class~='conversationConversationItemtitle'], "
                        "[class~='ConversationItemtitle']"
                    )
                    title = (await title_el.inner_text()).strip() if title_el else ""
                    title = title.split("\n")[0].strip()
                    raw = (await it.inner_text()).strip()
                except Exception:
                    continue
                if not raw and not title:
                    continue
                lines = [l.strip() for l in raw.split("\n") if l.strip()]
                if title and conv_id == title:
                    return it
                if lines and (conv_id == lines[0] or conv_id in lines[:3]):
                    return it
                if fallback is None and conv_id in raw:
                    fallback = it
            if fallback is not None:
                return fallback
        return None

    async def _conversation_active(self, conv_id: str) -> bool:
        """重新查 DOM 判断会话是否高亮（点击后 React 可能重建节点）。"""
        try:
            return bool(
                await self._bm.page.evaluate(
                    """(name) => {
                        const items = Array.from(document.querySelectorAll(
                            "[data-e2e='conversation-item']"
                        ));
                        for (const it of items) {
                            const t = it.querySelector(
                                "[class~='conversationConversationItemtitle']"
                            );
                            const title = t ? (t.innerText || '').split('\\n')[0].trim() : '';
                            if (title === name && /curConversation/.test(String(it.className || ''))) {
                                return true;
                            }
                        }
                        return false;
                    }""",
                    conv_id,
                )
            )
        except Exception:
            return False

    async def open_conversation(self, conv_id: str) -> bool:
        """打开指定会话；找不到时刷新私信页再试一次。"""
        page = self._bm.page
        try:
            await page.bring_to_front()
        except Exception:
            pass
        try:
            if "/chat" not in (page.url or ""):
                await self._bm.navigate(MESSAGES_URL)
                await asyncio.sleep(3)
        except Exception:
            pass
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
        # 已经是当前会话就不用再点，避免把已打开的会话点关
        try:
            cls = await el.get_attribute("class") or ""
            if "curConversation" in cls:
                return True
        except Exception:
            pass

        # 会话行内不同区域挨个试点，直到出现输入框/消息区
        targets = [el]
        for sel in (
            "[class*='rowArea2']",
            "[class~='conversationConversationItemtitle']",
            "[class*='rowArea1']",
            "[class*='commonIMAvatar']",
        ):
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
        try:
            had_pane = await page.query_selector(
                "div[class*='messageMessageListwrapper']"
            ) is not None
        except Exception:
            had_pane = True
        for target in targets:
            clicked = False
            try:
                await target.click(timeout=4000)
                clicked = True
            except Exception as exc:
                logger.warning(f"点击会话元素失败，改用 JS click: {exc}")
            if not clicked:
                try:
                    await target.evaluate("el => el.click()")
                    clicked = True
                except Exception as exc:
                    logger.warning(f"JS 点击会话也失败: {exc}")
            if not clicked:
                try:
                    box = await target.bounding_box()
                    if box:
                        await page.mouse.click(
                            box["x"] + box["width"] / 2,
                            box["y"] + box["height"] / 2,
                        )
                        clicked = True
                except Exception as exc:
                    logger.warning(f"坐标点击会话也失败: {exc}")
            if not clicked:
                continue
            # 先给普通点击一点时间
            for _ in range(2):
                await asyncio.sleep(0.5)
                if await self._conversation_active(conv_id):
                    logger.debug(f"已打开会话: {conv_id}")
                    return True
            # 抖音某些时段只响应完整的 pointer/mouse 序列，补一遍
            try:
                await target.evaluate(
                    """el => {
                        const r = el.getBoundingClientRect();
                        const opts = {
                            bubbles: true, cancelable: true, composed: true,
                            button: 0, clientX: r.left + r.width / 2,
                            clientY: r.top + r.height / 2, view: window,
                        };
                        for (const type of ['pointerover','pointerenter','pointerdown',
                                            'mousedown','pointerup','mouseup','click']) {
                            const Ev = type.startsWith('pointer') ? PointerEvent : MouseEvent;
                            try { el.dispatchEvent(new Ev(type, opts)); } catch (e) {}
                        }
                    }"""
                )
            except Exception as exc:
                logger.debug(f"补发 pointer 事件失败: {exc}")
            for _ in range(8):
                await asyncio.sleep(0.5)
                if await self._conversation_active(conv_id):
                    logger.debug(f"已打开会话: {conv_id}")
                    return True
            # 原本没有消息区时，出现消息区也可视为打开成功
            if not had_pane:
                try:
                    for sel in pane_selectors:
                        if await page.query_selector(sel):
                            logger.debug(f"已打开会话（无高亮类）: {conv_id}")
                            return True
                except Exception:
                    pass
        logger.warning(f"会话 {conv_id} 点击后未切换成功")
        return False

    async def send_message(self, text: str, conversation_id: Optional[str] = None) -> bool:
        """在指定会话里发送文本；发送后读回输入框，确认已清空。"""
        async with self._lock:
            return await self._send_message_locked(text, conversation_id)

    async def _send_message_locked(self, text: str, conversation_id: Optional[str] = None) -> bool:
        if not text or not text.strip():
            return False
        page = self._bm.page
        text = text.strip()[:1000]
        # 抖音输入框里换行会被当成发送，先把换行压成空格
        text = re.sub(r"[ \t]*\n+[ \t]*", " ", text).strip()
        if not text:
            return False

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
            # 模拟真人输入：先清掉残留草稿，避免多条回复叠在一起
            await box.click()
            await asyncio.sleep(0.3)
            # 用元素级快捷键清空，保留 Slate 编辑器状态；fill 会让发布按钮失效
            try:
                await box.press("Control+A")
                await box.press("Backspace")
            except Exception:
                try:
                    await page.keyboard.press("Control+A")
                    await page.keyboard.press("Backspace")
                except Exception:
                    pass
            await asyncio.sleep(0.2)
            await page.keyboard.type(text, delay=40)
            await asyncio.sleep(0.5)
            # 抖音私信优先点红色发布按钮；回车只做兜底
            clicked = False
            for sel in SEND_SELECTORS:
                try:
                    btn = await page.query_selector(sel)
                    if not btn:
                        continue
                    try:
                        await btn.click(force=True)
                    except Exception:
                        # SVG 有时不接 element.click，改用真实鼠标坐标点
                        bb = await btn.bounding_box()
                        if bb:
                            await page.mouse.click(
                                bb["x"] + bb["width"] / 2,
                                bb["y"] + bb["height"] / 2)
                        else:
                            raise
                    clicked = True
                    break
                except Exception:
                    continue
            if not clicked:
                await page.keyboard.press("Enter")
            await asyncio.sleep(1.2)

            # 读回校验：输入框清空说明消息已发出
            try:
                left = await box.evaluate(
                    "el => el.value !== undefined ? el.value : (el.innerText || '')"
                )
            except Exception:
                left = ""
            left = (
                (left or "")
                .replace("\u200b", "")
                .replace("\u200c", "")
                .replace("\u200d", "")
                .replace("\ufeff", "")
                .strip()
            )
            if left:
                # 有时第一次点发布没生效，再补一次：换选择器 + 真实鼠标坐标
                try:
                    for sel in SEND_SELECTORS:
                        try:
                            btn = await page.query_selector(sel)
                            if not btn:
                                continue
                            try:
                                await btn.click(force=True)
                            except Exception:
                                bb = await btn.bounding_box()
                                if bb:
                                    await page.mouse.click(
                                        bb["x"] + bb["width"] / 2,
                                        bb["y"] + bb["height"] / 2)
                                else:
                                    raise
                            break
                        except Exception:
                            continue
                    else:
                        await page.keyboard.press("Enter")
                    await asyncio.sleep(1.2)
                    left = await box.evaluate(
                        "el => el.value !== undefined ? el.value : (el.innerText || '')"
                    )
                    left = (
                        (left or "")
                        .replace("\u200b", "")
                        .replace("\u200c", "")
                        .replace("\u200d", "")
                        .replace("\ufeff", "")
                        .strip()
                    )
                except Exception:
                    pass
            if left:
                # 有些版本发布按钮存在但点击不触发；最后强制走一次回车兜底。
                try:
                    try:
                        await box.press("Enter")
                    except Exception:
                        await page.keyboard.press("Enter")
                    await asyncio.sleep(1.2)
                    left = await box.evaluate(
                        "el => el.value !== undefined ? el.value : (el.innerText || '')"
                    )
                    left = (
                        (left or "")
                        .replace("\u200b", "")
                        .replace("\u200c", "")
                        .replace("\u200d", "")
                        .replace("\ufeff", "")
                        .strip()
                    )
                except Exception:
                    pass
            if left:
                # 失败时也清掉草稿，避免下一条继续叠在一起
                try:
                    await box.press("Control+A")
                    await box.press("Backspace")
                except Exception:
                    pass
                logger.warning(f"抖音私信可能未发出（输入框仍有内容）: {text[:30]}")
                return False

            logger.info(f"抖音私信已发送 -> {conversation_id or '当前会话'}: {text[:30]}...")
            return True
        except Exception as exc:
            logger.error(f"发送私信失败: {exc}")
            return False

    async def send_image(
        self, image_path: str, conversation_id: Optional[str] = None
    ) -> tuple[bool, str]:
        """在当前/指定会话发送一张图片。"""
        async with self._lock:
            return await self._send_image_locked(image_path, conversation_id)

    async def _send_image_locked(
        self, image_path: str, conversation_id: Optional[str] = None
    ) -> tuple[bool, str]:
        path = Path(str(image_path or "")).expanduser()
        if not path.is_file():
            return False, "图片文件不存在"
        if path.suffix.lower() not in (".jpg", ".jpeg", ".png", ".gif"):
            return False, "只支持 jpg/jpeg/png/gif"
        if path.stat().st_size > 20 * 1024 * 1024:
            return False, "图片超过 20MB"
        page = self._bm.page
        if conversation_id and not await self.open_conversation(conversation_id):
            return False, "打开会话失败"
        try:
            inputs = await page.query_selector_all("input[type='file']")
        except Exception:
            inputs = []
        target_input = None
        for el in inputs:
            try:
                accept = (await el.get_attribute("accept")) or ""
                if not accept or "image" in accept or "jpg" in accept or "png" in accept:
                    target_input = el
                    break
            except Exception:
                continue
        if target_input is None:
            return False, "找不到图片上传控件"
        try:
            await target_input.set_input_files(str(path))
        except Exception as exc:
            return False, f"上传图片失败: {exc}"
        await asyncio.sleep(2.5)

        def latest_has_image(rows):
            return bool(rows and rows[0].get("images"))

        # 有的版本选图后自动发，有的要再点发布
        try:
            rows = await self._extract_message_nodes(3)
        except Exception:
            rows = []
        if latest_has_image(rows):
            return True, "图片已发送"
        btn = None
        for sel in (
            "svg[class*='publishBtn']",
            "[class*='publishBtn']",
            "[class*='MsgInput'] button",
        ):
            try:
                btn = await page.query_selector(sel)
                if btn:
                    break
            except Exception:
                continue
        if btn is not None:
            try:
                await btn.click()
                await asyncio.sleep(2.0)
            except Exception as exc:
                logger.warning(f"点击图片发布失败: {exc}")
        try:
            rows = await self._extract_message_nodes(3)
        except Exception:
            rows = []
        if latest_has_image(rows):
            return True, "图片已发送"
        return False, "图片可能未发出（没检测到新的图片消息）"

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
        url = f"https://www.douyin.com/search/{quote(str(keyword or ''))}?type=video"
        try:
            await self._bm.navigate(url)
        except Exception as exc:
            logger.error(f"打开搜索页失败: {exc}")
            return []
        await asyncio.sleep(3)
        try:
            await page.wait_for_selector("a[href*='/video/']", timeout=8000)
        except Exception:
            pass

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
        # 兜底：直接扫所有视频链接（新版搜索页卡片结构经常变）
        if not results:
            try:
                anchors = await page.evaluate(
                    """() => Array.from(document.querySelectorAll("a[href*='/video/']"))
                        .map(a => ({
                            href: a.getAttribute('href') || '',
                            title: a.getAttribute('title') || '',
                            text: (a.innerText || '').trim().slice(0, 120),
                        })).slice(0, 80)"""
                )
                for item in anchors or []:
                    link = _abs_url(item.get("href") or "")
                    if not link or "/video/" not in link or link in seen_links:
                        continue
                    seen_links.add(link)
                    text = str(item.get("text") or "").strip()
                    title = str(item.get("title") or "").strip() or (
                        text.split("\n")[0][:80] if text else ""
                    )
                    if not title:
                        continue
                    results.append({"title": title, "author": "", "link": link})
                    if len(results) >= limit:
                        break
            except Exception as exc:
                logger.debug(f"搜索兜底提取失败: {exc}")
        return results[:limit]

    # ── 抖音 Web 接口（页面内同源 fetch，真 cookie / 页面签名） ─────
    async def _web_api_json(
        self,
        path: str,
        params: Optional[dict] = None,
        method: str = "GET",
        body: Optional[dict] = None,
        full_common: bool = False,
    ) -> dict:
        """在页面上下文里请求抖音接口，返回带 `_http` 的 JSON dict。"""
        page = self._bm.page
        if page is None:
            return {}
        common = dict(_COMMON_WEB) if full_common else {
            "device_platform": "webapp",
            "aid": "6383",
            "channel": "channel_pc_web",
        }
        query = dict(common)
        for key, value in (params or {}).items():
            if value is not None:
                query[str(key)] = str(value)
        url = path + "?" + urlencode(query)
        try:
            result = await page.evaluate(
                """async ({url, method, body}) => {
                    const opt = {method, credentials: 'include'};
                    if (body !== null) {
                        opt.headers = {'Content-Type': 'application/x-www-form-urlencoded'};
                        opt.body = new URLSearchParams(body).toString();
                    }
                    try {
                        const r = await fetch(url, opt);
                        const text = await r.text();
                        let j = null;
                        try { j = JSON.parse(text); } catch (e) { j = {}; }
                        return {http: r.status, json: j};
                    } catch (e) {
                        return {http: 0, json: {}, error: String(e)};
                    }
                }""",
                {"url": url, "method": method, "body": body},
            )
        except Exception as exc:
            logger.debug(f"[douyin] 接口请求失败 {path}: {exc}")
            return {}
        data = (result or {}).get("json") or {}
        if not isinstance(data, dict):
            data = {}
        data["_http"] = int((result or {}).get("http") or 0)
        if (result or {}).get("error"):
            data["_error"] = str(result["error"])
        return data

    async def fetch_feed_api(self, count: int = 20, refresh_index: int = 1) -> list[dict]:
        """推荐流采样（不刷 UI）。"""
        data = await self._web_api_json(
            "/aweme/v1/web/tab/feed/",
            {"count": count, "refresh_index": refresh_index},
        )
        if not data or int(data.get("_http") or 0) != 200:
            return []
        return data.get("aweme_list") or data.get("data") or []

    async def fetch_history_api(self, count: int = 20) -> list[dict]:
        """读当前账号的观看历史（只读）。"""
        data = await self._web_api_json(
            "/aweme/v1/web/history/read/", {"count": count}
        )
        if not data or int(data.get("_http") or 0) != 200:
            return []
        return data.get("aweme_list") or data.get("data") or []

    async def fetch_comments_api(self, aweme_id: str, cursor: int = 0, count: int = 20) -> dict:
        """读视频评论列表（含 cid / 用户 / text_extra）。"""
        return await self._web_api_json(
            "/aweme/v1/web/comment/list/",
            {
                "aweme_id": str(aweme_id),
                "cursor": cursor,
                "count": count,
                "item_type": 0,
            },
        )

    async def fetch_notices_api(self, group: int = 700, count: int = 20, min_time: int = 0) -> list[dict]:
        """读互动通知（@我 / 回复我的评论 / 评论我的作品）。"""
        data = await self._web_api_json(
            "/aweme/v1/web/notice/",
            {
                "is_new_notice": 1,
                "is_mark_read": 0,
                "count": count,
                "min_time": min_time,
                "group": group,
                "notice_group": group,
            },
        )
        if not data or int(data.get("_http") or 0) != 200:
            return []
        return data.get("notice_list_v2") or data.get("notice_list") or []

    @staticmethod
    def extract_aweme_id(url: str) -> str:
        """从视频链接/当前页 URL 里取 aweme_id。"""
        text = str(url or "")
        for pattern in (r"/video/(\d+)", r"[?&]modal_id=(\d+)", r"/note/(\d+)"):
            match = re.search(pattern, text)
            if match:
                return match.group(1)
        return ""

    async def _reply_via_api(
        self,
        aweme_id: str,
        target_text: str,
        reply_text: str,
        dry_run: bool = False,
    ) -> tuple[bool, str, Optional[dict]]:
        """用评论接口定位并回复，自动 @ 被回复的人。"""
        target = None
        root_cid = ""
        cursor = 0
        got_data = False
        for _ in range(3):
            data = await self.fetch_comments_api(aweme_id, cursor=cursor, count=20)
            if not data or int(data.get("_http") or 0) != 200:
                break
            comments = data.get("comments") or []
            got_data = True
            logger.info(
                f"[douyin] 评论接口 aweme={aweme_id} http={data.get('_http')} "
                f"code={data.get('status_code')} count={len(comments)}"
            )
            for comment in comments:
                if target_text in str(comment.get("text") or ""):
                    target = comment
                    root_cid = str(comment.get("cid") or "")
                    break
                for child in comment.get("reply_comment") or []:
                    if target_text in str(child.get("text") or ""):
                        target = child
                        root_cid = str(comment.get("cid") or "")
                        break
                if target:
                    break
            if target:
                break
            if not data.get("has_more"):
                break
            cursor = int(data.get("cursor") or (cursor + 20))
            await asyncio.sleep(0.4)

        if not got_data:
            logger.warning(f"[douyin] 评论接口不可用 aweme={aweme_id}")
            return False, "__api_unavailable__", None
        if not target:
            return False, "没找到匹配的评论", None

        cid = str(target.get("cid") or "")
        if not cid:
            return False, "这条评论没有 cid，未发送", target
        logger.info(f"[douyin] 评论接口定位到 cid={cid[:10]}…")

        user = target.get("user") or {}
        uid = user.get("uid")
        sec_uid = str(user.get("sec_uid") or "")
        name = str(user.get("nickname") or "")
        if not uid or not sec_uid or not name:
            return False, "评论作者信息不全（缺 uid/sec_uid/昵称），未发送", target

        is_child = bool(root_cid and root_cid != cid)
        reply_id = root_cid if is_child else cid
        reply_to_reply_id = cid
        if dry_run:
            return True, f"已定位评论（dry-run，未发送；将 @{name}）", target

        ok, message, _data = await self.publish_comment_api(
            aweme_id,
            reply_text,
            reply_id=reply_id,
            reply_to_reply_id=reply_to_reply_id,
            mention={"uid": uid, "sec_uid": sec_uid, "name": name},
        )
        if ok:
            return True, f"评论回复已发送（已 @{name}）", target
        return False, message, target

    async def publish_comment_api(
        self,
        aweme_id: str,
        text: str,
        reply_id: str = "",
        reply_to_reply_id: str = "",
        mention: Optional[dict] = None,
    ) -> tuple[bool, str, dict]:
        """用页面内 fetch 发评论/回复；成功以拿到 comment.cid 为准。"""
        content = str(text or "").strip()
        if not content:
            return False, "回复内容为空", {}
        extras = []
        if mention:
            name = str(mention.get("name") or "").strip()
            uid = mention.get("uid")
            sec_uid = str(mention.get("sec_uid") or "").strip()
            if name and uid and sec_uid:
                lead = "@" + name
                if not content.startswith(lead):
                    content = lead + " " + content
                # JS 的 String.length 按 UTF-16 计，和接口下标保持一致
                end = len(lead.encode("utf-16-le")) // 2
                extras.append(
                    {
                        "user_id": uid,
                        "sec_uid": sec_uid,
                        "type": 0,
                        "start": 0,
                        "end": end,
                    }
                )
        body = {
            "aweme_id": str(aweme_id),
            "text": content,
            "text_extra": json.dumps(extras, ensure_ascii=False),
            "aweme_type": "0",
            "channel_id": "0",
            "city": "",
            "sticker_id": "",
            "is_fold": "0",
        }
        if reply_id:
            body["reply_id"] = str(reply_id)
            body["reply_to_reply_id"] = str(reply_to_reply_id or reply_id)
        data = await self._web_api_json(
            "/aweme/v1/web/comment/publish/",
            {"app_name": "aweme"},
            method="POST",
            body=body,
            full_common=True,
        )
        http = int((data or {}).get("_http") or 0)
        comment = (data or {}).get("comment") or {}
        cid = str(comment.get("cid") or "")
        if http == 200 and cid:
            return True, "ok", data
        status_code = (data or {}).get("status_code")
        status_msg = (data or {}).get("status_msg") or (data or {}).get("err_msg")
        if http == 200 and not cid:
            return False, "接口返回 200 但没有 cid，结果不确定，请勿重发", data
        return False, status_msg or f"发布失败（HTTP {http}, status_code={status_code}）", data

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

    # ── 评论回复（接口优先，DOM 兜底） ───────────────────────────
    async def reply_to_comment(
        self,
        video_url: str,
        target_text: str,
        reply_text: str,
        dry_run: bool = False,
    ) -> tuple[bool, str]:
        """回复评论：和私信轮询共用一把锁，避免两边抢页面。"""
        async with self._lock:
            return await self._reply_to_comment_locked(
                video_url, target_text, reply_text, dry_run=dry_run
            )

    async def _reply_to_comment_locked(
        self,
        video_url: str,
        target_text: str,
        reply_text: str,
        dry_run: bool = False,
    ) -> tuple[bool, str]:
        """回复视频评论区里包含 target_text 的那条评论。

        优先走评论接口（带真 @），接口不可用再退回 DOM。
        返回 (ok, message)。dry_run=True 时只定位、不发送。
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
        await asyncio.sleep(3)

        # 优先走接口：定位评论并带真 @ 回复；接口不可用/找不到再退回 DOM
        aweme_id = self.extract_aweme_id(video_url) or self.extract_aweme_id(page.url)
        logger.info(f"[douyin] 回评页面：{page.url} aweme={aweme_id or '?'}")
        if aweme_id:
            api_ok, api_msg, _api_target = await self._reply_via_api(
                aweme_id, target_text, reply_text, dry_run=dry_run
            )
            if api_ok:
                return True, api_msg
            if api_msg != "__api_unavailable__":
                return False, api_msg

        await asyncio.sleep(1)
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
                    // 当前页面 <video> 元素兜底（新版抖音常常只在这里）
                    if (!playUrl) {
                        const v = document.querySelector("video");
                        if (v) playUrl = v.currentSrc || v.src || "";
                    }
                    if (!playUrl) {
                        const s = document.querySelector("video source");
                        if (s) playUrl = s.src || "";
                    }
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
        async with self._lock:
            return await self._fetch_conversations_locked(limit)

    async def _fetch_conversations_locked(self, limit: int = 10) -> list[dict]:
        try:
            if "/chat" not in (self._bm.page.url or ""):
                await self._bm.navigate(MESSAGES_URL)
                await asyncio.sleep(3)
            else:
                await asyncio.sleep(1)
        except Exception:
            pass
        try:
            await self._bm.page.wait_for_selector(
                "[data-e2e='conversation-item'], "
                "div[class*='ConversationItemwrapper']",
                timeout=8000,
            )
            try:
                await self._bm.page.wait_for_selector(
                    "[class~='conversationConversationItemtitle']",
                    timeout=5000,
                )
            except Exception:
                pass
            # 等预览文本渲染出来，否则这一轮不判断
            for _ in range(10):
                try:
                    hint = await self._bm.page.query_selector(
                        "[class*='ConversationItemHinttextBox']"
                    )
                    if hint and (await hint.inner_text()).strip():
                        break
                except Exception:
                    pass
                await asyncio.sleep(0.5)
        except Exception:
            pass

        convs = await self._list_conversations()
        out: list[dict] = []
        for conv in convs[:limit]:
            name = (conv.get("name") or "").strip()
            if not name:
                continue
            out.append({
                "name": name,
                "last": str(conv.get("preview") or "")[:80],
            })
        return out

    async def fetch_messages(self, conv_name: str, limit: int = 30) -> list[dict]:
        """打开指定会话，读取最近消息列表（尽量区分发送方向）。"""
        async with self._lock:
            return await self._fetch_messages_locked(conv_name, limit)

    async def _fetch_messages_locked(self, conv_name: str, limit: int = 30) -> list[dict]:
        page = self._bm.page
        try:
            if "/chat" not in page.url:
                await self._bm.navigate(MESSAGES_URL)
                await asyncio.sleep(2)
        except Exception:
            pass

        # 找到目标会话并打开
        if not await self.open_conversation(conv_name):
            return []
        await asyncio.sleep(1.0)

        rows = await self._extract_message_nodes(limit)
        if rows:
            # DOM 是最新在上，按时间正序返回更方便阅读
            return [
                {"content": r.get("content", ""), "self": bool(r.get("self"))}
                for r in reversed(rows)
            ]
        return []

    # ── 我的主页 / 点赞 / 收藏 / 改名（WUI 我的主页页） ──────────────
    async def fetch_my_sec_uid(self) -> Optional[str]:
        """获取当前登录账号自己的 sec_uid（优先用站内 self 接口）。"""
        page = self._bm.page
        try:
            data = await page.evaluate(
                """async () => {
                    try {
                        const r = await fetch(
                            '/aweme/v1/web/user/profile/self/?device_platform=webapp&aid=6383&channel=channel_pc_web',
                            {credentials: 'include'}
                        );
                        return await r.json();
                    } catch (e) { return null; }
                }"""
            )
            user = (data or {}).get("user") or {}
            sec_uid = str(user.get("sec_uid") or "").strip()
            if sec_uid:
                return sec_uid
        except Exception as exc:
            logger.debug(f"self 接口取 sec_uid 失败: {exc}")

        # 兜底：导航到 user/self 读跳转后的 URL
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

    async def update_my_nickname(self, new_name: str, dry_run: bool = False) -> tuple[bool, str]:
        """修改当前账号昵称。

        入口在“我的”主页昵称右侧的铅笔图标，不是文字按钮。
        返回 (成功?, 提示消息)。dry_run=True 只走到“保存”可用，然后取消，不提交。
        """
        if not new_name or not new_name.strip():
            return False, "昵称不能为空"
        new_name = new_name.strip()
        if len(new_name) > 20:
            return False, "昵称最多 20 个字"
        page = self._bm.page
        if page is None:
            return False, "浏览器未启动"

        async with self._lock:
            was_chat = "/chat" in (page.url or "")
            try:
                old_name = ""
                try:
                    prof = await self.fetch_my_profile()
                    old_name = str((prof or {}).get("nickname") or "")
                except Exception:
                    pass
                if old_name and old_name == new_name:
                    return False, "新昵称与当前昵称相同"

                # 1. 打开“编辑资料”弹窗
                if not await self._open_edit_dialog(page):
                    logger.info(f"[douyin] 改昵称：编辑资料入口未打开 url={page.url}")
                    return False, "编辑资料弹窗没有打开（找不到昵称输入框）"
                nick_input = await page.query_selector('input[placeholder*="昵称"]')
                if nick_input is None:
                    return False, "找不到昵称输入框"

                # 4. 填新昵称
                await nick_input.fill(new_name)
                await asyncio.sleep(0.4)
                try:
                    await nick_input.dispatch_event("input")
                    await nick_input.dispatch_event("change")
                except Exception:
                    pass

                # 5. 找“保存”按钮，等它从禁用变为可用
                save_btn = None
                for _ in range(10):
                    save_btn = None
                    btns = await page.query_selector_all("button")
                    for b in btns:
                        try:
                            t = (await b.inner_text()).strip()
                        except Exception:
                            continue
                        if t != "保存":
                            continue
                        try:
                            if not await b.is_visible():
                                continue
                        except Exception:
                            continue
                        save_btn = b
                        break
                    if save_btn is not None:
                        if (await save_btn.get_attribute("disabled")) is None:
                            break
                    await asyncio.sleep(0.3)

                if save_btn is None:
                    await self._close_edit_dialog(page)
                    return False, "找不到「保存」按钮"
                if (await save_btn.get_attribute("disabled")) is not None:
                    await self._close_edit_dialog(page)
                    return False, "「保存」按钮仍不可用（昵称可能未变化或包含不允许的字符）"

                if dry_run:
                    await self._close_edit_dialog(page)
                    if was_chat:
                        await self._back_to_chat()
                    return True, f"流程验证通过：可以修改为「{new_name}」，本次未保存"

                # 6. 保存
                await save_btn.click()
                closed = False
                try:
                    await page.wait_for_selector(
                        'input[placeholder*="昵称"]', state="hidden", timeout=8000
                    )
                    closed = True
                except Exception:
                    pass

                if not closed:
                    reason = ""
                    try:
                        reason = await page.evaluate(
                            """() => {
                                const el = Array.from(document.querySelectorAll('div,span'))
                                  .find(e => {
                                    const t = (e.innerText || '').trim();
                                    return t.length > 0 && t.length < 80 &&
                                      /频繁|失败|违规|不允许|敏感|审核|限制/.test(t);
                                  });
                                return el ? el.innerText.trim() : '';
                            }"""
                        )
                    except Exception:
                        pass
                    await self._close_edit_dialog(page)
                    if was_chat:
                        await self._back_to_chat()
                    return False, reason or "点保存后弹窗没有关闭，可能保存失败"

                # 7. 重新抓资料，确认昵称真的变了
                actual = ""
                for _ in range(3):
                    await asyncio.sleep(1.2)
                    try:
                        prof = await self.fetch_my_profile()
                        actual = str((prof or {}).get("nickname") or "")
                    except Exception:
                        actual = ""
                    if actual == new_name:
                        break

                if was_chat:
                    await self._back_to_chat()

                if actual == new_name:
                    return True, f"昵称已修改为「{new_name}」"
                return False, f"保存已提交，但资料仍显示「{actual or '未知'}」，可能还在审核或未生效"
            except Exception as exc:
                logger.exception(f"[douyin] 修改昵称失败: {exc}")
                try:
                    await self._close_edit_dialog(page)
                except Exception:
                    pass
                if was_chat:
                    await self._back_to_chat()
                return False, f"修改昵称失败：{exc}"

    async def _open_edit_dialog(self, page) -> bool:
        """打开“编辑资料”弹窗；返回是否成功。调用方需持有 self._lock。"""
        if "/user/self" not in (page.url or ""):
            await self._bm.navigate("https://www.douyin.com/user/self")
            await asyncio.sleep(4)
        try:
            await page.wait_for_selector('[data-e2e="user-info"]', timeout=10000)
        except Exception:
            pass

        # 铅笔是懒渲染的，用 locator.click 自动等它出现；
        # 不能先用 .semi-icon 泛匹配，user-info 里还有群聊等别的图标。
        for sel in (
            '[data-e2e="user-info"] h1 + span.semi-icon',
            '[data-e2e="user-info"] h1 + span',
        ):
            try:
                await page.locator(sel).first.click(timeout=12000)
            except Exception:
                continue
            try:
                await page.wait_for_selector(
                    'input[placeholder*="昵称"]', state="visible", timeout=8000
                )
                return True
            except Exception:
                pass
            try:
                await page.keyboard.press("Escape")
            except Exception:
                pass
            await asyncio.sleep(0.5)

        # 旧版兜底：按“编辑资料”文字找入口
        try:
            for b in await page.query_selector_all("button, a, span"):
                try:
                    if (await b.inner_text()).strip() == "编辑资料":
                        await b.click()
                        break
                except Exception:
                    continue
            await page.wait_for_selector(
                'input[placeholder*="昵称"]', state="visible", timeout=5000
            )
            return True
        except Exception:
            return False

    async def _save_previous_avatar(self, url: str) -> str:
        """把当前头像下载到本地，供“换回上一张”使用。"""
        if not url:
            return ""
        try:
            out_dir = Path(self._bm._data_dir) / "avatar_history"
            out_dir.mkdir(parents=True, exist_ok=True)
            path = out_dir / f"prev_{int(time.time())}.jpg"
            if not await self.download_image(url, str(path)):
                return ""
            (out_dir / "previous.json").write_text(
                json.dumps(
                    {"path": str(path), "url": url, "ts": int(time.time())},
                    ensure_ascii=False,
                ),
                encoding="utf-8",
            )
            return str(path)
        except Exception as exc:
            logger.debug(f"[douyin] 备份当前头像失败: {exc}")
            return ""

    async def update_my_avatar(self, image_path: str, dry_run: bool = False) -> tuple[bool, str]:
        """把本地图片设为当前账号头像。

        抖音头像保存后会先审核（“审核通过后展示”），所以保存成功但资料
        头像没立刻变化时，按“已提交”返回，不当作失败。
        """
        path = Path(image_path)
        if not path.is_file():
            return False, "图片文件不存在"
        try:
            if path.stat().st_size > 8 * 1024 * 1024:
                return False, "图片超过 8MB"
        except Exception:
            pass
        page = self._bm.page
        if page is None:
            return False, "浏览器未启动"

        async with self._lock:
            was_chat = "/chat" in (page.url or "")
            try:
                old_avatar = ""
                try:
                    prof = await self.fetch_my_profile()
                    old_avatar = str((prof or {}).get("avatar") or "")
                except Exception:
                    pass
                if old_avatar:
                    await self._save_previous_avatar(old_avatar)

                if not await self._open_edit_dialog(page):
                    return False, "编辑资料弹窗没有打开"

                file_input = await page.query_selector('input[type=file][accept*=".png"]')
                if file_input is None:
                    file_input = await page.query_selector("input[type=file]")
                if file_input is None:
                    await self._close_edit_dialog(page)
                    return False, "找不到头像上传控件"
                await file_input.set_input_files(str(path))
                await asyncio.sleep(1.5)

                # 等“修改头像”弹窗里的保存按钮可用
                save_btn = None
                for _ in range(20):
                    save_btn = None
                    for b in await page.query_selector_all("button"):
                        try:
                            if (await b.inner_text()).strip() != "保存":
                                continue
                            if not await b.is_visible():
                                continue
                        except Exception:
                            continue
                        save_btn = b
                        break
                    if save_btn is not None:
                        if (await save_btn.get_attribute("disabled")) is None:
                            break
                    await asyncio.sleep(0.5)

                if save_btn is None:
                    await self._close_edit_dialog(page)
                    return False, "上传后没找到头像保存按钮"
                if (await save_btn.get_attribute("disabled")) is not None:
                    await self._close_edit_dialog(page)
                    return False, "头像保存按钮不可用（图片可能不合格）"

                if dry_run:
                    await self._close_edit_dialog(page)
                    if was_chat:
                        await self._back_to_chat()
                    return True, "流程验证通过：头像可以上传，本次未保存"

                await save_btn.click()

                # 等“修改头像”弹窗关闭；成功/失败都会变化
                closed = False
                for _ in range(20):
                    await asyncio.sleep(0.5)
                    try:
                        still = await page.evaluate(
                            "() => { const t = document.body.innerText || '';"
                            " return t.includes('修改头像') && t.includes('头像预览'); }"
                        )
                    except Exception:
                        still = False
                    if not still:
                        closed = True
                        break

                reason = ""
                if not closed:
                    try:
                        reason = await page.evaluate(
                            """() => {
                                const el = Array.from(document.querySelectorAll('div,span'))
                                  .find(e => {
                                    const t = (e.innerText || '').trim();
                                    return t.length > 0 && t.length < 80 &&
                                      /失败|审核|违规|不支持|格式|大小|限制/.test(t);
                                  });
                                return el ? el.innerText.trim() : '';
                            }"""
                        )
                    except Exception:
                        pass

                # 头像审核通过前，资料里的头像地址不会变
                new_avatar = ""
                for _ in range(4):
                    await asyncio.sleep(1.0)
                    try:
                        prof = await self.fetch_my_profile()
                        new_avatar = str((prof or {}).get("avatar") or "")
                    except Exception:
                        pass
                    if new_avatar and new_avatar != old_avatar:
                        break

                # 收尾：关掉可能还开着的编辑资料弹窗
                for _ in range(2):
                    try:
                        if await page.query_selector('input[placeholder*="昵称"]'):
                            await self._close_edit_dialog(page)
                            await asyncio.sleep(0.3)
                    except Exception:
                        pass
                if was_chat:
                    await self._back_to_chat()

                if new_avatar and new_avatar != old_avatar:
                    return True, "头像已更新"
                if closed and not reason:
                    return True, "头像已提交，审核通过后展示"
                return False, reason or "头像保存失败"
            except Exception as exc:
                logger.exception(f"[douyin] 修改头像失败: {exc}")
                try:
                    await self._close_edit_dialog(page)
                except Exception:
                    pass
                if was_chat:
                    await self._back_to_chat()
                return False, f"修改头像失败：{exc}"

    async def _close_edit_dialog(self, page) -> None:
        """取消弹窗；头像上传会多一层“修改头像”弹窗，可能要连点两次。"""
        for _ in range(3):
            clicked = False
            try:
                for b in await page.query_selector_all("button"):
                    try:
                        if (await b.inner_text()).strip() != "取消":
                            continue
                        if not await b.is_visible():
                            continue
                    except Exception:
                        continue
                    await b.click()
                    clicked = True
                    break
            except Exception:
                pass
            if not clicked:
                return
            await asyncio.sleep(0.4)

    async def _back_to_chat(self) -> None:
        """改完资料回到私信页，减少轮询等待。"""
        try:
            await self._bm.navigate(MESSAGES_URL)
            await asyncio.sleep(1.5)
        except Exception as exc:
            logger.debug(f"[douyin] 改资料后返回私信页失败: {exc}")

    # ── 状态 ────────────────────────────────────────────────────
    async def status(self) -> dict:
        return {
            "authenticated": self._bm.is_authenticated,
            "conversations_tracked": len(self._preview_snapshot),
            "last_poll_ts": self._last_poll_ts,
        }

    def reset_snapshot(self) -> None:
        """清空快照（退出登录时用）。"""
        self._last_snapshot = {}
        self._preview_snapshot = {}
        self._last_poll_ts = 0.0
        self._save_snapshots()
