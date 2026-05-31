# -*- coding: utf-8 -*-
"""
===================================
FinMindFetcher - 台股数据源 (Priority 2)
===================================

数据来源：FinMind API (https://finmindtrade.com)
特点：
- 台湾证交所(TWSE) + 柜买中心(TPEx) 全市场覆盖
- 行情、K线、三大法人、融资融券、主力进出
- 免费 tier：600 次/小时

定位：daily_stock_analysis 的台股(Taiwan Stock Exchange)主数据源

支持的股票代码格式（输入）：
- 4 位裸代码：2330（不推荐，与港股/陆股可能混淆）
- 带前缀：tw2330 / TW2330
- 带后缀：2330.TW / 2330.TWO（上柜）

关键约定：FinMind 实际 API 接受的 data_id 只要 4 位数字（如 "2330"），
        前后缀只是本系统的路由识别符号。

文档参考：https://finmindtrade.com/analysis/#/data/api
"""

import logging
import os
import re
from typing import Optional

import pandas as pd
import requests
from tenacity import (
    before_sleep_log,
    retry,
    retry_if_exception_type,
    stop_after_attempt,
    wait_exponential,
)

from .base import BaseFetcher, DataFetchError, STANDARD_COLUMNS

logger = logging.getLogger(__name__)


# FinMind v4 API endpoint
_FINMIND_API_URL = "https://api.finmindtrade.com/api/v4/data"

# FinMind 欄位 → STANDARD_COLUMNS 映射（注意 max/min 不是 high/low）
_FINMIND_COLUMN_MAP = {
    "date": "date",
    "open": "open",
    "max": "high",
    "min": "low",
    "close": "close",
    "Trading_Volume": "volume",
    "Trading_money": "amount",
    "spread": "_spread",  # FinMind 已给当日点差 = close - prev_close，用于算 pct_chg
}


def _is_tw_code(code: str) -> bool:
    """
    辨識台股代碼。

    支援格式：
      - tw2330 / TW2330（推薦）
      - 2330.TW / 2330.TWO
      - 4 位純數字（但會與其他市場衝突，僅作 fallback）

    Args:
        code: 原始股票代碼

    Returns:
        是否為台股代碼

    Examples:
        >>> _is_tw_code("tw2330")
        True
        >>> _is_tw_code("2330.TW")
        True
        >>> _is_tw_code("00878.TW")
        True
        >>> _is_tw_code("AAPL")
        False
    """
    if not code:
        return False
    c = str(code).strip().upper()
    # 帶前綴
    if c.startswith("TW") and c[2:].isdigit() and 4 <= len(c[2:]) <= 6:
        return True
    # 帶後綴
    if c.endswith(".TW") or c.endswith(".TWO"):
        base = c.split(".")[0]
        return base.isdigit() and 4 <= len(base) <= 6
    return False


def _extract_tw_data_id(code: str) -> str:
    """
    把外部代碼轉成 FinMind data_id（純數字字串）。

    Examples:
        >>> _extract_tw_data_id("tw2330")
        '2330'
        >>> _extract_tw_data_id("2330.TW")
        '2330'
        >>> _extract_tw_data_id("00878.TW")
        '00878'
    """
    c = str(code).strip().upper()
    if c.startswith("TW"):
        c = c[2:]
    if "." in c:
        c = c.split(".")[0]
    # 去掉非數字字元保險
    return re.sub(r"\D", "", c)


class FinMindFetcher(BaseFetcher):
    """
    FinMind 台股數據源實現

    優先級：2（台股主數據源，低於本地 cache 但高於兜底）
    數據來源：FinMind API v4

    關鍵策略：
    - 4 位數字 data_id 直接呼叫 FinMind HTTP API
    - 用 spread 欄位回推 pct_chg
    - 失敗後指數退避重試
    - 內建 random_sleep 避免免費 tier 限流

    注意事項：
    - 免費版每小時 600 次，每日跑 10 檔股票完全夠
    - 沒設 FINMIND_TOKEN 也能跑，但會被嚴格限流
    - 上柜股（00878 等 ETF）也用同一個 dataset
    """

    name = "FinMindFetcher"
    priority = int(os.getenv("FINMIND_PRIORITY", "2"))

    def __init__(self):
        """初始化 FinMindFetcher，從環境變數讀 token"""
        self.token = os.getenv("FINMIND_TOKEN", "").strip()
        if not self.token:
            logger.warning(
                "未設定 FINMIND_TOKEN，將以匿名額度呼叫 FinMind API（嚴格限流）"
            )

    def _convert_stock_code(self, stock_code: str) -> str:
        """
        把任意台股代碼格式轉成 FinMind 接受的 data_id（純 4 位數字）。

        Examples:
            >>> fetcher._convert_stock_code('tw2330')
            '2330'
            >>> fetcher._convert_stock_code('2330.TW')
            '2330'
            >>> fetcher._convert_stock_code('00878.TW')
            '00878'
        """
        data_id = _extract_tw_data_id(stock_code)
        if not data_id:
            raise DataFetchError(f"無法從 {stock_code} 解析出台股代碼")
        return data_id

    @retry(
        stop=stop_after_attempt(3),
        wait=wait_exponential(multiplier=1, min=2, max=30),
        retry=retry_if_exception_type((ConnectionError, TimeoutError, requests.RequestException)),
        before_sleep=before_sleep_log(logger, logging.WARNING),
    )
    def _fetch_raw_data(self, stock_code: str, start_date: str, end_date: str) -> pd.DataFrame:
        """
        從 FinMind API 抓 TaiwanStockPrice 日 K 線

        Args:
            stock_code: 原始代碼（tw2330 / 2330.TW / 2330）
            start_date: 起始日期 YYYY-MM-DD
            end_date: 結束日期 YYYY-MM-DD

        Returns:
            FinMind raw DataFrame，欄位：
            date, stock_id, Trading_Volume, Trading_money, open, max, min, close, spread, Trading_turnover

        Raises:
            DataFetchError: API 回應錯誤或無資料
        """
        data_id = self._convert_stock_code(stock_code)

        params = {
            "dataset": "TaiwanStockPrice",
            "data_id": data_id,
            "start_date": start_date,
            "end_date": end_date,
        }
        if self.token:
            params["token"] = self.token

        logger.debug(f"呼叫 FinMind API: data_id={data_id} {start_date}~{end_date}")

        # 免費 tier 流控：每次呼叫前隨機 sleep
        self.random_sleep(min_seconds=0.3, max_seconds=0.8)

        try:
            resp = requests.get(_FINMIND_API_URL, params=params, timeout=30)
            resp.raise_for_status()
            payload = resp.json()
        except requests.RequestException as e:
            raise DataFetchError(f"FinMind API 呼叫失敗 ({stock_code}): {e}") from e
        except ValueError as e:
            raise DataFetchError(f"FinMind 回應非 JSON ({stock_code}): {e}") from e

        # FinMind 回應格式：{"msg": "success", "status": 200, "data": [...]}
        status = payload.get("status")
        if status != 200:
            msg = payload.get("msg", "unknown error")
            # 402 通常是超出免費額度
            if status == 402:
                raise DataFetchError(
                    f"FinMind 額度耗盡 ({stock_code}): {msg} — 請升級或等下個小時"
                )
            raise DataFetchError(f"FinMind 錯誤 ({stock_code}) status={status}: {msg}")

        data = payload.get("data", [])
        if not data:
            raise DataFetchError(f"FinMind 未查詢到 {stock_code} ({start_date}~{end_date}) 的資料")

        df = pd.DataFrame(data)
        return df

    def _normalize_data(self, df: pd.DataFrame, stock_code: str) -> pd.DataFrame:
        """
        把 FinMind 原始 DataFrame 標準化為 base 要求的格式

        FinMind 原始欄位：
            date, stock_id, Trading_Volume, Trading_money, open, max, min, close, spread, Trading_turnover

        標準欄位（STANDARD_COLUMNS）：
            date, open, high, low, close, volume, amount, pct_chg
        外加：code

        注意：
        - pct_chg 用 spread / prev_close 算（spread = close - prev_close）
        - 若 spread 不存在，用 close.pct_change() fallback
        """
        df = df.copy()

        # 欄位 rename
        df = df.rename(columns=_FINMIND_COLUMN_MAP)

        # date 轉 datetime
        if "date" in df.columns:
            df["date"] = pd.to_datetime(df["date"], errors="coerce")

        # 排序確保 pct_chg 算對
        df = df.sort_values("date").reset_index(drop=True)

        # 算漲跌幅
        if "close" in df.columns:
            if "_spread" in df.columns and df["_spread"].notna().any():
                # 用 FinMind 給的 spread 倒推 prev_close 再算百分比
                prev_close = df["close"] - df["_spread"]
                # 避免除以 0
                df["pct_chg"] = (df["_spread"] / prev_close.replace(0, pd.NA) * 100).round(2)
                df["pct_chg"] = df["pct_chg"].fillna(0)
            else:
                df["pct_chg"] = (df["close"].pct_change() * 100).fillna(0).round(2)

        # amount 缺值兜底
        if "amount" not in df.columns and "volume" in df.columns and "close" in df.columns:
            df["amount"] = df["volume"] * df["close"]
        elif "amount" not in df.columns:
            df["amount"] = 0

        # 加 code 欄（保留外部呼叫時用的格式，方便 LLM 識別）
        df["code"] = stock_code

        # 只保留標準欄位
        keep_cols = ["code"] + STANDARD_COLUMNS
        existing_cols = [c for c in keep_cols if c in df.columns]
        df = df[existing_cols]

        return df

    def get_stock_name(self, stock_code: str) -> Optional[str]:
        """
        從 FinMind TaiwanStockInfo dataset 拿股票中文名

        這是 optional 方法，base class 沒強制要求。實作這個可讓決策報告
        顯示「台積電(2330)」而不是只有代碼。
        """
        data_id = self._convert_stock_code(stock_code)
        params = {
            "dataset": "TaiwanStockInfo",
            "data_id": data_id,
        }
        if self.token:
            params["token"] = self.token

        try:
            self.random_sleep(min_seconds=0.2, max_seconds=0.5)
            resp = requests.get(_FINMIND_API_URL, params=params, timeout=15)
            resp.raise_for_status()
            payload = resp.json()
            if payload.get("status") != 200:
                return None
            data = payload.get("data", [])
            if not data:
                return None
            # 取第一筆的 stock_name
            return data[0].get("stock_name")
        except Exception as e:
            logger.debug(f"取得台股名稱失敗 {stock_code}: {e}")
            return None
