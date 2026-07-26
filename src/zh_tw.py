# -*- coding: utf-8 -*-
"""簡體 → 繁體（台灣用語）輸出轉換。

這個 fork 只服務台股使用者，報告要全繁中。但專案有近千處寫死的簡體模板字串
（決策儀表盤、輿情情緒、一句話決策、空倉者…），逐一手改會跟上游更新不斷衝突。

所以改成在**輸出邊界**做一次轉換：只在「推播送出」與「報告落檔」兩個收口呼叫，
其餘程式碼一行都不用動，上游怎麼更新都不受影響。

因為只做簡→繁，已經是繁體的內容（例如 LLM 依 prompt 產出的分析文字、
FinMind 回傳的股票名稱）不會被改動。

設 CONVERT_TO_TRADITIONAL=false 可關閉。
"""

from __future__ import annotations

import logging
import os
from typing import Optional

logger = logging.getLogger(__name__)

_TRUTHY = {"1", "true", "yes", "on"}

# zhconv 的 zh-tw 會做幾個「過度轉換」，在股市報告的語境裡是錯的，轉完再修回來：
#   台 → 臺：臺是公文體，但公司與 ETF 的正式名稱寫「台」（台積電、元大台灣50）
#   表 → 錶：錶只用於手錶，儀表板／報表都該是「表」
# 另外統一 LLM 偶爾寫出的異體字，避免同一份報告裡兩種寫法並存。
_FIXUPS = (
    ("臺", "台"),
    ("錶", "表"),
    ("震蕩", "震盪"),
)

_checked = False
_convert = None


def _enabled() -> bool:
    raw = os.getenv("CONVERT_TO_TRADITIONAL")
    if raw is None:
        return True  # 本 fork 預設輸出繁中
    return raw.strip().lower() in _TRUTHY


def _get_converter():
    """Lazily resolve zhconv; missing dependency degrades to no-op."""
    global _checked, _convert
    if _checked:
        return _convert
    _checked = True
    try:
        from zhconv import convert
    except ImportError:
        logger.warning("zhconv 未安裝，輸出維持原樣（pip install zhconv 可啟用繁體轉換）")
        _convert = None
    else:
        _convert = convert
    return _convert


def to_traditional(text: Optional[str]) -> Optional[str]:
    """把簡體轉成台灣繁體；已是繁體的部分原樣保留。

    轉換失敗時回傳原文——寧可推出簡體，也不能讓推播整批掉。
    """
    if not text or not _enabled():
        return text

    convert = _get_converter()
    if convert is None:
        return text

    try:
        result = convert(text, "zh-tw")
    except Exception as exc:
        logger.warning("繁體轉換失敗，輸出原文: %s", exc)
        return text

    for wrong, right in _FIXUPS:
        result = result.replace(wrong, right)
    return result
