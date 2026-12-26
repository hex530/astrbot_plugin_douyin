"""评论回复风控台账：字数、频率、去重、屏蔽词/联系方式。"""

import json
import re
import threading
import time
from pathlib import Path

PATTERNS = [
    (re.compile(r"https?://", re.I), "带网址"),
    (re.compile(r"\bwww\.", re.I), "带网址"),
    (
        re.compile(
            r"\b[a-z0-9][a-z0-9-]{0,40}\."
            r"(com|cn|net|org|io|me|top|xyz|cc|tv|app)\b",
            re.I,
        ),
        "带域名",
    ),
    (re.compile(r"(?<!\d)1[3-9]\d{9}(?!\d)"), "带手机号"),
    (
        re.compile(
            r"(微信|weixin|wechat|wx\s*[:：]|vx\s*[:：]|v信|"
            r"加我|私聊|私我|扣扣|qq\s*[:：]|邮箱|e-?mail|二维码|扫码)",
            re.I,
        ),
        "带站外联系方式",
    ),
]


def normalize(text):
    text = str(text or "")
    text = re.sub(r"[\u200b\s]+", "", text)
    text = re.sub(r"[，。！？、,.!?~～…—\-“”\"'（）()【】\[\]]", "", text)
    return text.lower()


class CommentGuard:
    def __init__(
        self,
        ledger_path,
        max_chars=60,
        per_hour=6,
        per_day=30,
        dedupe_hours=168,
        banned_words="",
    ):
        self.path = Path(ledger_path)
        self.max_chars = max(1, int(max_chars or 60))
        self.per_hour = max(1, int(per_hour or 6))
        self.per_day = max(1, int(per_day or 30))
        self.dedupe_hours = max(1, int(dedupe_hours or 168))
        self.banned = [
            w.strip()
            for w in re.split(r"[,，、\s]+", str(banned_words or ""))
            if w.strip()
        ]
        self._lock = threading.Lock()

    def _read(self, limit=4000):
        rows = []
        try:
            with open(self.path, encoding="utf-8") as f:
                lines = f.readlines()[-limit:]
        except Exception:
            return rows
        for line in lines:
            try:
                item = json.loads(line)
                if isinstance(item, dict):
                    rows.append(item)
            except Exception:
                continue
        return rows

    def count_recent(self, seconds, state=None):
        """统计最近一段时间内已发送的条数，可按 state 过滤。"""
        now = time.time()
        rows = self._read()
        total = 0
        for row in rows:
            try:
                if now - float(row.get("at") or 0) >= seconds:
                    continue
            except Exception:
                continue
            if state and row.get("state") != state:
                continue
            total += 1
        return total

    def check(self, video, target, text):
        text = str(text or "").strip()
        if not text:
            return False, "回复为空"
        if len(text) > self.max_chars:
            return False, f"超过 {self.max_chars} 字"
        for word in self.banned:
            if word and word in text:
                return False, f"命中屏蔽词「{word}」"
        for pattern, why in PATTERNS:
            if pattern.search(text):
                return False, f"公开评论不能{why}"

        rows = self._read()
        now = time.time()
        in_hour = sum(
            1 for r in rows if now - float(r.get("at") or 0) < 3600
        )
        in_day = sum(
            1 for r in rows if now - float(r.get("at") or 0) < 86400
        )
        if in_hour >= self.per_hour:
            return False, f"这一小时已发 {in_hour} 条（上限 {self.per_hour}）"
        if in_day >= self.per_day:
            return False, f"今天已发 {in_day} 条（上限 {self.per_day}）"
        key = "%s|%s|%s" % (
            video or "",
            normalize(target),
            normalize(text),
        )
        dedupe_seconds = self.dedupe_hours * 3600
        for row in rows:
            if row.get("key") != key:
                continue
            if now - float(row.get("at") or 0) < dedupe_seconds:
                return False, "这条评论/回复最近已经发过"
        return True, ""

    def record(self, video, target, text, cid="", state="ok"):
        key = "%s|%s|%s" % (
            video or "",
            normalize(target),
            normalize(text),
        )
        row = {
            "at": time.time(),
            "video": video or "",
            "target": str(target or "")[:200],
            "text": str(text or "")[:200],
            "cid": str(cid or ""),
            "state": state,
            "key": key,
        }
        with self._lock:
            try:
                self.path.parent.mkdir(parents=True, exist_ok=True)
                with open(self.path, "a", encoding="utf-8") as f:
                    f.write(json.dumps(row, ensure_ascii=False) + "\n")
            except Exception:
                pass
