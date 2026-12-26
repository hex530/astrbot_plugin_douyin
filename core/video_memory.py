"""视频记忆：SQLite 存储 + 关键词/标签检索。

只存摘要和元数据，不存视频文件；默认最多 200 条，超出删最旧。
"""

from __future__ import annotations

import logging
import re
import sqlite3
import threading
import time
from pathlib import Path
from typing import Optional

logger = logging.getLogger("douyin.video_memory")

STOPWORDS = (
    "视频", "那个", "这个", "上次", "这次", "记得", "你", "我", "他", "她",
    "的", "了", "吗", "呢", "看过", "刷到", "发给", "一个", "一条", "这条",
    "那条", "抖音", "链接", "还", "有", "和", "是", "在", "说", "什么",
)


class VideoMemoryStore:
    def __init__(self, db_path: str, max_items: int = 200) -> None:
        self._path = Path(db_path)
        self._path.parent.mkdir(parents=True, exist_ok=True)
        self._max = max(20, int(max_items or 200))
        self._lock = threading.Lock()
        self._db = sqlite3.connect(str(self._path), check_same_thread=False)
        self._db.row_factory = sqlite3.Row
        self._db.execute(
            """CREATE TABLE IF NOT EXISTS video_memory (
                aweme_id TEXT PRIMARY KEY,
                title TEXT,
                author TEXT,
                author_sec_uid TEXT,
                link TEXT,
                cover TEXT,
                source TEXT,
                first_seen INTEGER,
                watched_at INTEGER,
                summary TEXT,
                tags TEXT,
                raw_desc TEXT,
                recall_count INTEGER DEFAULT 0,
                last_recall_at INTEGER DEFAULT 0
            )"""
        )
        self._db.execute(
            "CREATE INDEX IF NOT EXISTS idx_vm_first ON video_memory(first_seen)"
        )
        self._db.execute(
            "CREATE INDEX IF NOT EXISTS idx_vm_author ON video_memory(author)"
        )
        self._db.commit()
        self._prune()

    def close(self) -> None:
        try:
            self._db.close()
        except Exception:
            pass

    def get(self, aweme_id: str) -> Optional[dict]:
        with self._lock:
            row = self._db.execute(
                "SELECT * FROM video_memory WHERE aweme_id = ?", (str(aweme_id),)
            ).fetchone()
        return dict(row) if row else None

    def exists(self, aweme_id: str) -> bool:
        return self.get(aweme_id) is not None

    def upsert(self, item: dict) -> None:
        aweme_id = str(item.get("aweme_id") or "").strip()
        if not aweme_id:
            return
        now = int(time.time())
        values = {
            "aweme_id": aweme_id,
            "title": str(item.get("title") or "").strip(),
            "author": str(item.get("author") or "").strip(),
            "author_sec_uid": str(item.get("author_sec_uid") or "").strip(),
            "link": str(item.get("link") or "").strip(),
            "cover": str(item.get("cover") or "").strip(),
            "source": str(item.get("source") or "").strip(),
            "first_seen": int(item.get("first_seen") or now),
            "watched_at": int(item.get("watched_at") or now),
            "summary": str(item.get("summary") or "").strip(),
            "tags": ",".join(
                str(tag).strip().lstrip("#")
                for tag in (item.get("tags") or [])
                if str(tag).strip()
            ),
            "raw_desc": str(item.get("raw_desc") or "").strip()[:2000],
        }
        with self._lock:
            self._db.execute(
                """INSERT INTO video_memory
                   (aweme_id, title, author, author_sec_uid, link, cover, source,
                    first_seen, watched_at, summary, tags, raw_desc)
                   VALUES (:aweme_id, :title, :author, :author_sec_uid, :link, :cover,
                           :source, :first_seen, :watched_at, :summary, :tags, :raw_desc)
                   ON CONFLICT(aweme_id) DO UPDATE SET
                     title = COALESCE(NULLIF(excluded.title, ''), title),
                     author = COALESCE(NULLIF(excluded.author, ''), author),
                     author_sec_uid = COALESCE(NULLIF(excluded.author_sec_uid, ''), author_sec_uid),
                     link = COALESCE(NULLIF(excluded.link, ''), link),
                     cover = COALESCE(NULLIF(excluded.cover, ''), cover),
                     source = COALESCE(NULLIF(excluded.source, ''), source),
                     watched_at = excluded.watched_at,
                     summary = COALESCE(NULLIF(excluded.summary, ''), summary),
                     tags = COALESCE(NULLIF(excluded.tags, ''), tags),
                     raw_desc = COALESCE(NULLIF(excluded.raw_desc, ''), raw_desc)
                """,
                values,
            )
            self._db.commit()
        self._prune()

    def recent(self, limit: int = 10) -> list[dict]:
        count = max(1, min(int(limit or 10), 50))
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM video_memory ORDER BY COALESCE(last_recall_at, 0) DESC, first_seen DESC, rowid DESC LIMIT ?",
                (count,),
            ).fetchall()
        return [dict(row) for row in rows]

    def search(self, query: str, limit: int = 5) -> list[dict]:
        text = str(query or "").strip()
        if not text:
            return self.recent(limit)
        cleaned = text
        for word in STOPWORDS:
            cleaned = cleaned.replace(word, " ")
        tokens = [
            token
            for token in re.split(r"[\s,，。！？!?、/]+", cleaned)
            if token
        ]
        if not tokens:
            tokens = [text]
        clauses = []
        params = []
        for token in tokens[:6]:
            like = f"%{token}%"
            clauses.append(
                "(title LIKE ? OR summary LIKE ? OR tags LIKE ? OR author LIKE ?)"
            )
            params.extend([like, like, like, like])
        with self._lock:
            rows = self._db.execute(
                "SELECT * FROM video_memory WHERE "
                + " OR ".join(clauses)
                + " ORDER BY first_seen DESC LIMIT 60",
                params,
            ).fetchall()
        items = [dict(row) for row in rows]

        def score(row: dict) -> int:
            value = 0
            for token in tokens:
                if token in str(row.get("title") or ""):
                    value += 3
                if token in str(row.get("tags") or ""):
                    value += 2
                if token in str(row.get("summary") or ""):
                    value += 1
                if token in str(row.get("author") or ""):
                    value += 1
            return value

        items.sort(
            key=lambda row: (
                score(row),
                int(row.get("last_recall_at") or 0),
                int(row.get("first_seen") or 0),
            ),
            reverse=True,
        )
        matched = [row for row in items if score(row) > 0][: max(1, int(limit or 5))]
        return matched or self.recent(limit)

    def mark_recalled(self, aweme_ids: list[str]) -> None:
        ids = [str(x) for x in (aweme_ids or []) if str(x).strip()]
        if not ids:
            return
        now = int(time.time())
        with self._lock:
            for aweme_id in ids:
                self._db.execute(
                    "UPDATE video_memory SET recall_count = recall_count + 1, last_recall_at = ? WHERE aweme_id = ?",
                    (now, aweme_id),
                )
            self._db.commit()

    def delete(self, aweme_id: str) -> bool:
        with self._lock:
            cur = self._db.execute(
                "DELETE FROM video_memory WHERE aweme_id = ?", (str(aweme_id),)
            )
            self._db.commit()
            return cur.rowcount > 0

    def count(self) -> int:
        with self._lock:
            row = self._db.execute("SELECT COUNT(*) AS n FROM video_memory").fetchone()
        return int(row["n"] if row else 0)

    def _prune(self) -> None:
        with self._lock:
            self._db.execute(
                """DELETE FROM video_memory WHERE aweme_id IN (
                     SELECT aweme_id FROM video_memory
                     ORDER BY first_seen DESC, rowid DESC LIMIT -1 OFFSET ?
                   )""",
                (self._max,),
            )
            self._db.commit()
