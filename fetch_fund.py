from __future__ import annotations

import argparse
import os
import random
import time
from datetime import datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import requests

# =============================================================================
# Config (ปรับค่าผ่าน Environment Variables ใน GitHub Actions ได้)
# =============================================================================
API_BASE = "https://www.finnomena.com/fn3/api/fund"
DATA_DIR = Path(os.environ.get("DATA_DIR", "data"))
NAV_DIR = DATA_DIR / "data_nav"

MIN_DELAY = float(os.environ.get("FINNOMENA_MIN_DELAY", "1.0"))
MAX_DELAY = float(os.environ.get("FINNOMENA_MAX_DELAY", "2.5"))
BATCH_SIZE = int(os.environ.get("FINNOMENA_BATCH_SIZE", "50"))
BATCH_PAUSE_MIN = float(os.environ.get("FINNOMENA_BATCH_PAUSE_MIN", "20"))
BATCH_PAUSE_MAX = float(os.environ.get("FINNOMENA_BATCH_PAUSE_MAX", "45"))
MAX_RETRIES = int(os.environ.get("FINNOMENA_MAX_RETRIES", "5"))
TIMEOUT = float(os.environ.get("FINNOMENA_TIMEOUT", "30"))
USER_AGENT = "finnomena-fund-pipeline/1.0 (+https://github.com)"


# =============================================================================
# Polite HTTP Client (Adapt จากแนวคิดของ Script B)
# =============================================================================
class PoliteClient:
    def __init__(self) -> None:
        self.session = requests.Session()
        self.session.headers.update({
            "User-Agent": USER_AGENT,
            "Accept": "application/json",
        })
        self.req_count = 0
        self.consecutive_429 = 0

    def _pace(self) -> None:
        if self.req_count > 0:
            if self.req_count % BATCH_SIZE == 0:
                pause = random.uniform(BATCH_PAUSE_MIN, BATCH_PAUSE_MAX)
                print(f"⏸️ พักรอบ {self.req_count} requests เป็นเวลา {pause:.1f}s...")
                time.sleep(pause)
            else:
                time.sleep(random.uniform(MIN_DELAY, MAX_DELAY))
        self.req_count += 1

    @staticmethod
    def _parse_retry_after(value: str | None) -> float | None:
        if not value:
            return None
        try:
            return max(0.0, float(value.strip()))
        except ValueError:
            try:
                dt = parsedate_to_datetime(value.strip())
                if dt.tzinfo is None:
                    dt = dt.replace(tzinfo=timezone.utc)
                return max(0.0, (dt - datetime.now(timezone.utc)).total_seconds())
            except Exception:
                return None

    def get_json(self, path: str, params: dict | None = None) -> Any | None:
        url = f"{API_BASE}/{path.lstrip('/')}"
        for attempt in range(MAX_RETRIES + 1):
            self._pace()
            try:
                resp = self.session.get(url, params=params, timeout=TIMEOUT)
            except (requests.ConnectionError, requests.Timeout) as e:
                wait = min(120.0, 5.0 * (2 ** attempt)) + random.uniform(0, 3)
                print(f"⚠️ Network error ({url}): {e} -> retry in {wait:.1f}s")
                time.sleep(wait)
                continue

            if resp.status_code == 429:
                self.consecutive_429 += 1
                if self.consecutive_429 >= 3:
                    raise RuntimeError(f"โดน 429 ติดกัน 3 ครั้ง หยุดรอบนี้เพื่อความปลอดภัย ({url})")
                ra = self._parse_retry_after(resp.headers.get("Retry-After"))
                wait = ra if ra is not None else min(180.0, 30.0 * (2 ** attempt))
                print(f"⚠️ HTTP 429 ({url}) -> รอ {wait:.1f}s")
                time.sleep(wait)
                continue

            self.consecutive_429 = 0
            if resp.status_code >= 500:
                wait = min(120.0, 5.0 * (2 ** attempt)) + random.uniform(0, 3)
                print(f"⚠️ HTTP {resp.status_code} ({url}) -> retry in {wait:.1f}s")
                time.sleep(wait)
                continue

            if resp.status_code >= 400:
                # 404 หรือ 4xx อื่น ๆ ข้ามกองนี้ไปเลย
                return None

            try:
                return resp.json()
            except ValueError:
                return None

        return None


# =============================================================================
# Indicators (คงสูตรเดิมจาก Notebook)
# =============================================================================
def compute_macd(df: pd.DataFrame, fast: int = 12, slow: int = 26, signal: int = 9) -> pd.DataFrame:
    ema_fast = df["value"].ewm(span=fast, adjust=False).mean()
    ema_slow = df["value"].ewm(span=slow, adjust=False).mean()
    df["MACD"] = ema_fast - ema_slow
    df["MACD_Signal"] = df["MACD"].ewm(span=signal, adjust=False).mean()
    df["MACD_Histogram"] = df["MACD"] - df["MACD_Signal"]
    return df


def compute_rsi(series: pd.Series, period: int = 14) -> pd.Series:
    delta = series.diff()
    gain = delta.where(delta > 0, 0.0)
    loss = -delta.where(delta < 0, 0.0)
    avg_gain = gain.ewm(alpha=1 / period, adjust=False).mean()
    avg_loss = loss.ewm(alpha=1 / period, adjust=False).mean()
    rs = avg_gain / avg_loss
    return 100 - (100 / (1 + rs))


def compute_stochastic(df: pd.DataFrame, k_period: int = 14, d_period: int = 3) -> pd.DataFrame:
    low_min = df["value"].rolling(window=k_period, min_periods=1).min()
    high_max = df["value"].rolling(window=k_period, min_periods=1).max()
    denom = high_max - low_min
    df["%K"] = np.where(denom == 0, np.nan, 100 * (df["value"] - low_min) / denom)
    df["%D"] = df["%K"].rolling(window=d_period, min_periods=1).mean()
    return df


def compute_bollinger_bands(df: pd.DataFrame, window: int = 20, num_std: int = 2) -> pd.DataFrame:
    rolling_mean = df["value"].rolling(window=window, min_periods=1).mean()
    rolling_std = df["value"].rolling(window=window, min_periods=1).std()
    df["Bollinger_Mid"] = rolling_mean
    df["Bollinger_Upper"] = rolling_mean + (rolling_std * num_std)
    df["Bollinger_Lower"] = rolling_mean - (rolling_std * num_std)
    return df


def compute_above_ema_streak(df: pd.DataFrame, ema_col: str = "EMA20", close_col: str = "value") -> pd.DataFrame:
    close_arr = df[close_col].to_numpy()
    ema_arr = df[ema_col].to_numpy()
    streak = np.zeros(len(close_arr), dtype=np.int32)
    count, in_streak = 0, None
    for i, (c, e) in enumerate(zip(close_arr, ema_arr)):
        if np.isnan(c) or np.isnan(e):
            count, in_streak = 0, None
        elif c > e:
            count = (count + 1) if in_streak is True else 1
            in_streak = True
        else:
            count = (count - 1) if in_streak is False else -1
            in_streak = False
        streak[i] = count
    df[f"Above_{ema_col}_Streak"] = streak
    return df


def add_all_indicators(df: pd.DataFrame) -> pd.DataFrame:
    df = df.sort_values("date").reset_index(drop=True)
    for span in (20, 50, 90, 200):
        df[f"EMA{span}"] = df["value"].ewm(span=span, adjust=False).mean()
        df = compute_above_ema_streak(df, ema_col=f"EMA{span}")
    df = compute_macd(df)
    df["RSI14"] = compute_rsi(df["value"], period=14)
    df = compute_stochastic(df)
    df = compute_bollinger_bands(df)
    return df


# =============================================================================
# Fetch Steps
# =============================================================================
def fetch_fund_list(client: PoliteClient) -> list[str]:
    data = client.get_json("public/list/")
    if not isinstance(data, list):
        raise ValueError(f"fund list ไม่ถูกต้อง: {type(data)}")
    df = pd.DataFrame(data)
    df.to_csv(DATA_DIR / "finnomena_fund_list.csv", index=False, encoding="utf-8-sig")
    print(f"✅ บันทึก finnomena_fund_list.csv ({len(df)} กอง)")
    return df["id"].dropna().tolist()


def fetch_endpoint_csv(client: PoliteClient, fund_ids: list[str], suffix: str, filename: str) -> None:
    start = time.time()
    records = []
    print(f"▶️ กำลังดึง {filename} ({len(fund_ids)} กอง)...")
    for idx, fid in enumerate(fund_ids, 1):
        res = client.get_json(f"v2/public/funds/{fid}{suffix}")
        if res is not None:
            records.append(res)
        if idx % 100 == 0:
            print(f"   ... {filename}: {idx}/{len(fund_ids)}")
    if records:
        df = pd.json_normalize(records)
        df.to_csv(DATA_DIR / filename, index=False, encoding="utf-8-sig")
        print(f"✅ บันทึก {filename} สำเร็จ ({len(df)} แถว, {time.time() - start:.1f}s)")


def fetch_nav_incremental(client: PoliteClient, fund_ids: list[str]) -> None:
    NAV_DIR.mkdir(parents=True, exist_ok=True)
    print(f"▶️ กำลังดึง NAV ({len(fund_ids)} กอง)...")
    for idx, fid in enumerate(fund_ids, 1):
        out_file = NAV_DIR / f"{fid}_nav.csv"
        # ถ้ามีไฟล์เดิมอยู่แล้ว ขอแค่ 1M เพื่อลด payload; ถ้ายังไม่มีขอ MAX
        range_param = "1M" if out_file.exists() else "MAX"
        payload = client.get_json(f"v2/public/funds/{fid}/nav/q", params={"range": range_param})
        navs = (payload or {}).get("data", {}).get("navs") if isinstance(payload, dict) else None
        if not navs:
            continue

        new_df = pd.DataFrame(navs)[["date", "value", "amount"]].copy()
        new_df["date"] = new_df["date"].astype(str).str[:10]
        new_df["value"] = pd.to_numeric(new_df["value"], errors="coerce")
        new_df = new_df.dropna(subset=["value"])

        if out_file.exists():
            old_df = pd.read_csv(out_file, usecols=["date", "value", "amount"], dtype={"date": str})
            merged = pd.concat([old_df, new_df], ignore_index=True)
            merged = merged.drop_duplicates(subset=["date"], keep="last")
        else:
            merged = new_df

        merged = add_all_indicators(merged)
        merged.to_csv(out_file, index=False, encoding="utf-8-sig")
        if idx % 100 == 0:
            print(f"   ... NAV: {idx}/{len(fund_ids)}")


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument("--limit", type=int, default=0, help="จำกัดจำนวนกองสำหรับทดสอบ (0 = ทั้งหมด)")
    parser.add_argument("--skip-nav", action="store_true", help="ข้ามการดึง NAV")
    args = parser.parse_args()

    DATA_DIR.mkdir(parents=True, exist_ok=True)
    client = PoliteClient()

    fund_ids = fetch_fund_list(client)
    if args.limit > 0:
        fund_ids = fund_ids[: args.limit]
        print(f"🧪 โหมดทดสอบ: จำกัด {len(fund_ids)} กอง")

    fetch_endpoint_csv(client, fund_ids, "", "overview.csv")
    fetch_endpoint_csv(client, fund_ids, "/performance", "performance.csv")
    fetch_endpoint_csv(client, fund_ids, "/portfolio", "portfolio.csv")
    fetch_endpoint_csv(client, fund_ids, "/fee", "fee.csv")

    if not args.skip_nav:
        fetch_nav_incremental(client, fund_ids)

    # TODO: ต่อโค้ดสร้าง all_nav.parquet / merged_fund_for_optimzed.csv จากส่วนท้ายของ Notebook ที่นี่


if __name__ == "__main__":
    main()
