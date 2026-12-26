"""头像候选图与历史头像的本地存储。

只登记主人私信里发来的图片；每张图有稳定编号（A1、A2…），
换头像时按编号取本地文件，避免多张图时搞混是哪一张。
"""

from __future__ import annotations

import hashlib
import json
import logging
import time
from pathlib import Path
from typing import Optional

logger = logging.getLogger("douyin.avatar")


class AvatarStore:
    def __init__(self, data_dir: str, max_items: int = 30) -> None:
        self._root = Path(data_dir)
        self._dir = self._root / "avatar_candidates"
        self._history_dir = self._root / "avatar_history"
        self._index_path = self._root / "avatar_candidates.json"
        self._max_items = max(5, int(max_items or 30))
        self._dir.mkdir(parents=True, exist_ok=True)
        self._history_dir.mkdir(parents=True, exist_ok=True)
        self._data = self._load()

    def _load(self) -> dict:
        try:
            data = json.loads(self._index_path.read_text(encoding="utf-8"))
            if isinstance(data, dict):
                data["next_seq"] = int(data.get("next_seq") or 1)
                if not isinstance(data.get("items"), list):
                    data["items"] = []
                return data
        except Exception:
            pass
        return {"next_seq": 1, "items": []}

    def _save(self) -> None:
        try:
            tmp = self._index_path.with_suffix(".tmp")
            tmp.write_text(
                json.dumps(self._data, ensure_ascii=False, indent=2),
                encoding="utf-8",
            )
            tmp.replace(self._index_path)
        except Exception as exc:
            logger.warning(f"[avatar] 保存候选索引失败: {exc}")

    def path_for(self, url: str) -> Path:
        digest = hashlib.sha1((url or "").encode("utf-8")).hexdigest()[:16]
        return self._dir / f"{digest}.jpg"

    def find_by_url(self, url: str) -> Optional[dict]:
        for item in self._data["items"]:
            if item.get("url") == url:
                return item
        return None

    def add(
        self,
        url: str,
        conv: str,
        sender: str,
        text: str,
        desc: str = "",
        batch: str = "",
    ) -> Optional[dict]:
        if not url:
            return None
        existing = self.find_by_url(url)
        if existing:
            if desc and not existing.get("desc"):
                existing["desc"] = str(desc)[:160]
                self._save()
            return existing

        code = f"A{int(self._data['next_seq'])}"
        self._data["next_seq"] = int(self._data["next_seq"]) + 1
        batch_index = 0
        if batch:
            batch_index = 1 + sum(
                1 for item in self._data["items"] if item.get("batch") == batch
            )
        item = {
            "code": code,
            "url": url,
            "path": str(self.path_for(url)),
            "conv": str(conv or ""),
            "sender": str(sender or ""),
            "text": str(text or "")[:80],
            "desc": str(desc or "")[:160],
            "batch": str(batch or ""),
            "batch_index": batch_index,
            "ts": int(time.time()),
            "used_at": 0,
        }
        self._data["items"].append(item)
        self._prune()
        self._save()
        return item

    def recent(self, limit: int = 10) -> list[dict]:
        count = max(1, int(limit or 10))
        return list(reversed(self._data["items"][-count:]))

    def latest_batch(self, limit: int = 8) -> list[dict]:
        items = self._data["items"]
        if not items:
            return []
        batch = items[-1].get("batch")
        batch_items = [item for item in items if item.get("batch") == batch]
        return batch_items[-max(1, int(limit or 8)):]

    def get(self, code: str) -> Optional[dict]:
        key = str(code or "").strip().lower()
        if not key:
            return None
        for item in self._data["items"]:
            if str(item.get("code") or "").lower() == key:
                return item
        return None

    def mark_used(self, code: str) -> None:
        item = self.get(code)
        if item:
            item["used_at"] = int(time.time())
            self._save()

    def get_previous(self) -> Optional[dict]:
        """上一张头像由 DouyinClient.update_my_avatar 写入。"""
        try:
            data = json.loads(
                (self._history_dir / "previous.json").read_text(encoding="utf-8")
            )
            path = str(data.get("path") or "")
            if path and Path(path).exists():
                return data
        except Exception:
            pass
        return None

    def _prune(self) -> None:
        items = self._data["items"]
        removed = []
        while len(items) > self._max_items:
            removed.append(items.pop(0))
        cutoff = int(time.time()) - 7 * 86400
        keep = []
        for item in items:
            if int(item.get("ts") or 0) and int(item["ts"]) < cutoff:
                removed.append(item)
            else:
                keep.append(item)
        self._data["items"] = keep
        for item in removed:
            try:
                path = Path(str(item.get("path") or ""))
                if path.is_file():
                    path.unlink()
            except Exception:
                pass
