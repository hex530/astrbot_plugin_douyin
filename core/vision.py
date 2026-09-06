"""抖音插件 - 多模型视觉识别模块

支持三种视觉链路：
- auto（默认）：走 AstrBot 当前聊天 LLM 的 image_urls 视觉能力
- openai：任意 OpenAI 兼容接口（可配 base_url / api_key / model）
- siliconflow：硅基流动（SiliconFlow）API，模型如 Qwen/Qwen2.5-VL-72B-Instruct

OpenAI 兼容链路用标准库实现（urllib），不引入额外依赖，容器内必然可用。
"""

from __future__ import annotations

import base64
import io
import json
import logging
import os
import tempfile
import urllib.request
import urllib.error
from typing import Optional

logger = logging.getLogger("douyin.vision")

# Gemini 等模型不支持的图片格式（需要转 PNG/JPEG 再喂）
_UNSUPPORTED_EXTS = {"gif", "webp", "bmp", "tif", "tiff", "ico", "svg"}

SILICONFLOW_BASE = "https://api.siliconflow.cn/v1"
SILICONFLOW_DEFAULT_MODEL = "Qwen/Qwen2.5-VL-72B-Instruct"

# 常用视觉模型提示
VISION_MODEL_HINTS = {
    "auto": "跟随 AstrBot 当前聊天模型（自动）",
    "openai": "OpenAI 兼容接口（自定义 base_url / api_key / model）",
    "siliconflow": "硅基流动（默认 Qwen2.5-VL-72B-Instruct，需填 api_key）",
}


class VisionAnalyzer:
    """统一视觉识别入口。"""

    def __init__(self, cfg_get) -> None:
        self._cfg_get = cfg_get

    # ── 配置 ────────────────────────────────────────────────────
    def _provider(self) -> str:
        return str(self._cfg_get("vision_provider", "auto") or "auto").strip().lower()

    def _api_key(self) -> str:
        return str(self._cfg_get("vision_api_key", "") or "").strip()

    def _base_url(self) -> str:
        v = str(self._cfg_get("vision_base_url", "") or "").strip()
        return v or SILICONFLOW_BASE

    def _model(self) -> str:
        return str(self._cfg_get("vision_model", "") or "").strip()

    def enabled(self) -> bool:
        """是否配置了独立视觉模型。"""
        return self._provider() in ("openai", "siliconflow")

    def describe(self) -> str:
        """当前视觉配置描述（状态指令用）。"""
        p = self._provider()
        if p == "siliconflow":
            model = self._model() or SILICONFLOW_DEFAULT_MODEL
            key = "已配置" if self._api_key() else "未配置"
            return f"硅基流动（{model}，{key}）"
        if p == "openai":
            return f"OpenAI 兼容（{self._base_url()}，model={self._model() or '未填'}）"
        return "跟随 AstrBot 聊天模型（auto）"

    # ── 调用 ────────────────────────────────────────────────────
    def _encode_image(self, image_path: str) -> str:
        """图片转 base64 data url。

        若图片是 GIF/WebP/BMP 等视觉模型不支持的格式，自动转成 PNG
        （GIF 取第一帧）后再编码，避免 Gemini 等模型报
        "mime type is not supported" 错误。
        """
        # 先按真实内容检测格式（扩展名可能是 .jpg 但内容是 GIF）
        real_ext = self._detect_format(image_path)
        ext = real_ext or (os.path.splitext(image_path)[1].lower().lstrip(".") or "jpeg")
        if ext == "jpg":
            ext = "jpeg"
        # 开关关闭时不做转换，按原格式发送
        convert_on = bool(self._cfg_get("image_auto_convert", True))
        # 不支持的格式：用 Pillow 转 PNG（GIF 取第一帧）
        if convert_on and ext in _UNSUPPORTED_EXTS:
            converted = self._convert_to_png(image_path)
            if converted:
                with open(converted, "rb") as f:
                    b64 = base64.b64encode(f.read()).decode("ascii")
                return f"data:image/png;base64,{b64}"
            # 转换失败退回原样，让调用方自行处理错误
            logger.warning(f"[vision] 图片格式转换失败，按原格式发送: {image_path}")
        with open(image_path, "rb") as f:
            b64 = base64.b64encode(f.read()).decode("ascii")
        return f"data:image/{ext};base64,{b64}"

    @staticmethod
    def _detect_format(image_path: str) -> Optional[str]:
        """按文件头检测真实图片格式，返回小写扩展名（不含点）。

        检测失败返回 None。支持 gif/png/jpeg/webp/bmp 等常见格式。
        """
        try:
            with open(image_path, "rb") as f:
                head = f.read(16)
            if head[:6] in (b"GIF87a", b"GIF89a"):
                return "gif"
            if head[:8] == b"\x89PNG\r\n\x1a\n":
                return "png"
            if head[:3] == b"\xff\xd8\xff":
                return "jpeg"
            if head[:4] == b"RIFF" and head[8:12] == b"WEBP":
                return "webp"
            if head[:2] == b"BM":
                return "bmp"
            return None
        except Exception:
            return None

    @classmethod
    def ensure_supported(cls, image_path: str) -> str:
        """确保图片是模型支持的格式（PNG/JPEG）。

        若检测到 GIF/WebP/BMP 等不支持格式，转成 PNG 并返回新路径；
        已支持或转换失败时返回原路径。供 auto 链路（AstrBot LLM 直传
        文件路径）在调用前预处理使用。
        """
        real_ext = cls._detect_format(image_path)
        if real_ext in _UNSUPPORTED_EXTS:
            converted = cls._convert_to_png(image_path)
            if converted:
                return converted
        return image_path

    @staticmethod
    def _convert_to_png(image_path: str) -> Optional[str]:
        """把不支持的图片格式转成 PNG（GIF 取第一帧），返回新文件路径。

        转换失败返回 None。转换结果写入同目录 cache 下。
        """
        try:
            from PIL import Image, ImageSequence
        except ImportError:
            logger.warning("[vision] 未安装 Pillow，无法转换图片格式")
            return None
        try:
            with Image.open(image_path) as im:
                if getattr(im, "is_animated", False):
                    # 动态图取第一帧
                    frame = next(ImageSequence.Iterator(im))
                    frame = frame.convert("RGB")
                else:
                    frame = im.convert("RGB")
                buf = io.BytesIO()
                frame.save(buf, format="PNG")
            out = os.path.join(
                os.path.dirname(image_path) or ".",
                f"{os.path.splitext(os.path.basename(image_path))[0]}_conv.png",
            )
            with open(out, "wb") as f:
                f.write(buf.getvalue())
            return out
        except Exception as exc:
            logger.warning(f"[vision] 图片转 PNG 失败: {exc}")
            return None

    def analyze(self, image_path: str, title: str = "", max_tokens: int = 300) -> str:
        """同步识别图片内容，返回文字描述（失败返回空串）。"""
        if not image_path or not os.path.exists(image_path):
            logger.warning("[vision] 图片不存在，跳过识别")
            return ""
        p = self._provider()
        if p in ("openai", "siliconflow"):
            return self._analyze_openai(image_path, title, max_tokens)
        logger.info("[vision] provider=auto，由主流程走 AstrBot LLM")
        return ""

    def _analyze_openai(self, image_path: str, title: str, max_tokens: int) -> str:
        """OpenAI 兼容链路（硅基流动同构）。"""
        base = self._base_url().rstrip("/")
        endpoint = base + "/chat/completions"
        key = self._api_key()
        model = self._model() or (SILICONFLOW_DEFAULT_MODEL if self._provider() == "siliconflow" else "")
        if not key or not model:
            logger.warning("[vision] 独立视觉模型缺少 api_key 或 model")
            return ""

        system = (
            "你是视频内容分析助手。根据视频封面画面，用一两句话概括视频内容："
            "画面里有什么、什么主题、什么氛围。不要猜测没有依据的信息，"
            "封面信息不足时如实说看不到更多细节。"
        )
        user_text = f"视频标题：{title or '（未知）'}\n请分析这个视频封面的画面内容："

        payload = {
            "model": model,
            "max_tokens": max_tokens,
            "messages": [
                {"role": "system", "content": system},
                {
                    "role": "user",
                    "content": [
                        {"type": "text", "text": user_text},
                        {"type": "image_url", "image_url": {"url": self._encode_image(image_path)}},
                    ],
                },
            ],
        }
        req = urllib.request.Request(
            endpoint,
            data=json.dumps(payload).encode("utf-8"),
            headers={
                "Content-Type": "application/json",
                "Authorization": f"Bearer {key}",
            },
            method="POST",
        )
        try:
            with urllib.request.urlopen(req, timeout=60) as resp:
                data = json.loads(resp.read().decode("utf-8"))
            text = (data.get("choices") or [{}])[0].get("message", {}).get("content", "")
            return str(text).strip()[:max_tokens]
        except urllib.error.HTTPError as exc:
            body = ""
            try:
                body = exc.read().decode("utf-8")[:300]
            except Exception:
                pass
            logger.error(f"[vision] HTTP {exc.code}: {body}")
            return ""
        except Exception as exc:
            logger.error(f"[vision] 视觉识别失败: {exc}")
            return ""
