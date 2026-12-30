from __future__ import annotations

import argparse
import concurrent.futures
import os
import random
import threading
import time
from datetime import date, datetime, timezone
from email.utils import parsedate_to_datetime
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
import pyarrow as pa
import pyarrow.parquet as pq
import requests
from requests.adapters import HTTPAdapter

# =============================================================================
# Config (ปรับได้ผ่าน Environment Variables ใน GitHub Actions)
# =============================================================================
API_BASE = "https://www.finnomena.com/fn3/api/fund"
DATA_DIR = Path(os.environ.get("DATA_DIR", "data"))
NAV_DIR = DATA_DIR / "data_nav"
BUILD_DIR = Path(os.environ.get("BUILD_DIR", "build"))

MAX_WORKERS = int(os.environ.get("FINNOMENA_WORKERS", "5"))
MIN_DELAY = float(os.environ.get("FINNOMENA_MIN_DELAY", "0.2"))
MAX_DELAY = float(os.environ.get("FINNOMENA_MAX_DELAY", "0.6"))
MAX_RETRIES = int(os.environ.get("FINNOMENA_MAX_RETRIES", "5"))
TIMEOUT = float(os.environ.get("FINNOMENA_TIMEOUT", "30"))
MAX_CONSECUTIVE_429 = int(os.environ.get("FINNOMENA_MAX_CONSECUTIVE_429", "5"))
USER_AGENT = "finnomena-fund-pipeline/2.0 (+https://github.com)"

NAV_RAW_COLS = ["date", "value", "amount"]
RANGES: list[tuple[str, int]] = [("1W", 6), ("1M", 27), ("3M", 85), ("1Y", 360)]

PARQUET_SCHEMA = pa.schema([
    ("fund_id", pa.string()),
    ("date", pa.string()),
    ("value", pa.float64()),
    ("amount", pa.float64()),
    ("EMA20", pa.float32()),
    ("EMA50", pa.float32()),
    ("EMA90", pa.float32()),
    ("EMA200", pa.float32()),
    ("Above_EMA20_Streak", pa.int32()),
    ("Above_EMA50_Streak", pa.int32()),
    ("Above_EMA90_Streak", pa.int32()),
    ("Above_EMA200_Streak", pa.int32()),
    ("MACD", pa.float32()),
    ("MACD_Signal", pa.float32()),
    ("MACD_Histogram", pa.float32()),
    ("MACD_Zero_Streak", pa.int32()),
    ("MACD_Hist_Streak", pa.int32()),
    ("MACD_with_EMA_Streak", pa.int32()),
    ("RSI14", pa.float32()),
    ("%K", pa.float32()),
    ("%D", pa.float32()),
    ("Bollinger_Mid", pa.float32()),
    ("Bollinger_Upper", pa.float32()),
    ("Bollinger_Lower", pa.float32()),
])


# =============================================================================
# Thread-safe Polite HTTP Client (Multithread + Global Pause on 429)
# =============================================================================
class PoliteClient:
    def __init__(self, max_workers: int = MAX_WORKERS) -> None:
        self._local = threading.local()
        self._lock = threading.Lock()
        self._pause_until = 0.0
        self._consecutive_429 = 0
        self._abort = False
        self._pool_size = max(10, max_workers * 2)
        self.stats = {"requests": 0, "http_429": 0, "http_5xx": 0, "errors": 0}

    def _get_session(self) -> requests.Session:
        if not hasattr(self._local, "session"):
            s = requests.Session()
            adapter = HTTPAdapter(pool_connections=self._pool_size, pool_maxsize=self._pool_size)
            s.mount("https://", adapter)
            s.headers.update({"User-Agent": USER_AGENT, "Accept": "application/json"})
            self._local.session = s
        return self._local.session

    def _wait_if_paused(self) -> None:
        while True:
            with self._lock:
                if self._abort:
                    raise RuntimeError("Aborted due to repeated HTTP 429")
                remain = self._pause_until - time.monotonic()
            if remain <= 0:
                break
            time.sleep(min(remain, 2.0))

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
        session = self._get_session()

        for attempt in range(MAX_RETRIES + 1):
            self._wait_if_paused()
            if MAX_DELAY > 0:
                time.sleep(random.uniform(MIN_DELAY, MAX_DELAY))

            with self._lock:
                self.stats["requests"] += 1

            try:
                resp = session.get(url, params=params, timeout=TIMEOUT)
            except (requests.ConnectionError, requests.Timeout):
                with self._lock:
                    self.stats["errors"] += 1
                time.sleep(min(60.0, 3.0 * (2 ** attempt)) + random.uniform(0, 2))
                continue

            if resp.status_code == 429:
                ra = self._parse_retry_after(resp.headers.get("Retry-After"))
                wait = ra if ra is not None else min(180.0, 30.0 * (2 ** attempt))
                with self._lock:
                    self.stats["http_429"] += 1
                    self._consecutive_429 += 1
                    self._pause_until = max(self._pause_until, time.monotonic() + wait)
                    if self._consecutive_429 >= MAX_CONSECUTIVE_429:
                        self._abort = True
                        raise RuntimeError(f"โดน 429 ติดกัน {self._consecutive_429} ครั้ง หยุดรอบนี้")
                print(f"⚠️ HTTP 429 ({path}) -> พักทุก worker {wait:.0f}s")
                continue

            with self._lock:
                self._consecutive_429 = 0

            if resp.status_code >= 500:
                with self._lock:
                    self.stats["http_5xx"] += 1
                time.sleep(min(60.0, 3.0 * (2 ** attempt)) + random.uniform(0, 2))
                continue

            if resp.status_code >= 400:
                return None

            try:
                return resp.json()
            except ValueError:
                return None

        return None


# =============================================================================
# Indicators (คงสูตรเดิมจาก Notebook)
# =============================================================================
def _compute_streak_binary(cond_pos: np.ndarray, valid: np.ndarray) -> np.ndarray:
    n = len(cond_pos)
    out = np.zeros(n, dtype=np.int32)
    count = 0
    in_pos: bool | None = None
    for i in range(n):
        if not valid[i]:
            count, in_pos = 0, None
        elif cond_pos[i]:
            count = (count + 1) if in_pos is True else 1
            in_pos = True
        else:
            count = (count - 1) if in_pos is False else -1
            in_pos = False
        out[i] = count
    return out


def compute_indicators(df: pd.DataFrame) -> pd.DataFrame:
    df = df.sort_values("date").reset_index(drop=True)
    val = df["value"].astype("float64")
    val_arr = val.to_numpy()

    # EMA 20 / 50 / 90 / 200 + Streaks
    for span in (20, 50, 90, 200):
        ema = val.ewm(span=span, adjust=False).mean()
        df[f"EMA{span}"] = ema.astype("float32")
        ema_arr = ema.to_numpy()
        valid = (~np.isnan(val_arr)) & (~np.isnan(ema_arr))
        df[f"Above_EMA{span}_Streak"] = _compute_streak_binary(val_arr > ema_arr, valid)

    # MACD (12, 26, 9) + Streaks
    ema12 = val.ewm(span=12, adjust=False).mean()
    ema26 = val.ewm(span=26, adjust=False).mean()
    macd = ema12 - ema26
    macd_sig = macd.ewm(span=9, adjust=False).mean()
    macd_hist = macd - macd_sig

    df["MACD"] = macd.astype("float32")
    df["MACD_Signal"] = macd_sig.astype("float32")
    df["MACD_Histogram"] = macd_hist.astype("float32")

    macd_arr = macd.to_numpy()
    hist_arr = macd_hist.to_numpy()
    df["MACD_Zero_Streak"] = _compute_streak_binary(macd_arr > 0, ~np.isnan(macd_arr))
    df["MACD_Hist_Streak"] = _compute_streak_binary(hist_arr > 0, ~np.isnan(hist_arr))

    # MACD_with_EMA_Streak (Bullish: value > EMA200 & hist > 0, Bearish: value < EMA200 & hist < 0)
    ema200_arr = df["EMA200"].to_numpy(dtype="float64")
    combo = np.zeros(len(val_arr), dtype=np.int32)
    c = 0
    for i in range(len(val_arr)):
        p, e, h = val_arr[i], ema200_arr[i], hist_arr[i]
        if np.isnan(p) or np.isnan(e) or np.isnan(h):
            c = 0
        elif p > e and h > 0:
            c = c + 1 if c > 0 else 1
        elif p < e and h < 0:
            c = c - 1 if c < 0 else -1
        else:
            c = 0
        combo[i] = c
    df["MACD_with_EMA_Streak"] = combo

    # RSI 14 (Wilder — คง NaN วันแรก, เลี่ยง inf, เริ่มแสดงเมื่อครบ 14 แท่ง)
    delta = val.diff()
    gain = delta.clip(lower=0.0)
    loss = -delta.clip(upper=0.0)
    avg_gain = gain.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    avg_loss = loss.ewm(alpha=1 / 14, adjust=False, min_periods=14).mean()
    denom_rsi = avg_gain + avg_loss
    rsi = np.where(denom_rsi == 0, np.nan, 100.0 * avg_gain / denom_rsi)
    df["RSI14"] = pd.Series(rsi, index=df.index, dtype="float32")

    # Slow Stochastic (14, 3, 3) — ลดสัญญาณหลอกและอาการติดขอบ 0/100
    low_min = val.rolling(window=14, min_periods=14).min()
    high_max = val.rolling(window=14, min_periods=14).max()
    denom_stoch = high_max - low_min
    fast_k = pd.Series(
        np.where(denom_stoch == 0, np.nan, 100.0 * (val - low_min) / denom_stoch),
        index=df.index,
    )
    slow_k = fast_k.rolling(window=3, min_periods=3).mean()
    slow_d = slow_k.rolling(window=3, min_periods=3).mean()
    df["%K"] = slow_k.astype("float32")
    df["%D"] = slow_d.astype("float32")

    # Bollinger Bands 20/2
    rmean = val.rolling(window=20, min_periods=1).mean()
    rstd = val.rolling(window=20, min_periods=1).std()
    df["Bollinger_Mid"] = rmean.astype("float32")
    df["Bollinger_Upper"] = (rmean + 2 * rstd).astype("float32")
    df["Bollinger_Lower"] = (rmean - 2 * rstd).astype("float32")

    return df


# =============================================================================
# Fetch & Merge Helpers
# =============================================================================
def fetch_fund_list(client: PoliteClient) -> list[str]:
    data = client.get_json("public/list/")
    if not isinstance(data, list):
        raise ValueError(f"fund list ไม่ถูกต้อง: {type(data)}")
    df = pd.DataFrame(data).sort_values("id").reset_index(drop=True)
    df.to_csv(DATA_DIR / "finnomena_fund_list.csv", index=False, encoding="utf-8-sig")
    print(f"✅ บันทึก finnomena_fund_list.csv ({len(df)} กอง)")
    return df["id"].dropna().astype(str).tolist()


def fetch_endpoint_csv(
    client: PoliteClient,
    fund_ids: list[str],
    suffix: str,
    filename: str,
    max_workers: int,
) -> dict[str, dict]:
    start = time.time()
    out_path = DATA_DIR / filename
    results_by_id: dict[str, dict] = {}

    print(f"▶️ กำลังดึง {filename} ({len(fund_ids)} กอง, workers={max_workers})...")

    def _one(fid: str) -> tuple[str, dict | None]:
        res = client.get_json(f"v2/public/funds/{fid}{suffix}")
        if not isinstance(res, dict):
            return fid, None
        # กันกรณี API คืน status=false หรือ data=null มาทับข้อมูลเดิม
        if res.get("status") is False or not isinstance(res.get("data"), dict):
            return fid, None
        return fid, res

    done = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as ex:
        futures = [ex.submit(_one, fid) for fid in fund_ids]
        for fut in concurrent.futures.as_completed(futures):
            fid, res = fut.result()
            if res is not None:
                results_by_id[fid] = res
            done += 1
            if done % 500 == 0 or done == len(fund_ids):
                print(f"   ... {filename}: {done}/{len(fund_ids)} (ok={len(results_by_id)}, {time.time() - start:.1f}s)")

    if results_by_id:
        new_df = pd.json_normalize(list(results_by_id.values()))
        key_col = "data.fund_id" if "data.fund_id" in new_df.columns else None
        if out_path.exists() and key_col:
            old_df = pd.read_csv(out_path, low_memory=False)
            if key_col in old_df.columns:
                merged = pd.concat([old_df, new_df], ignore_index=True)
                merged = merged.drop_duplicates(subset=[key_col], keep="last")
                merged = merged.sort_values(key_col).reset_index(drop=True)
            else:
                merged = new_df
        else:
            merged = new_df.sort_values(key_col).reset_index(drop=True) if key_col else new_df
        merged.to_csv(out_path, index=False, encoding="utf-8-sig")
        print(f"✅ บันทึก {filename} สำเร็จ ({len(merged)} แถว, {time.time() - start:.1f}s)")

    return results_by_id


def choose_range(last_date: str | None, today: date) -> str:
    if not last_date:
        return "MAX"
    try:
        gap = (today - date.fromisoformat(last_date[:10])).days
    except ValueError:
        return "MAX"
    for name, days in RANGES:
        if gap <= days:
            return name
    return "MAX"


def fetch_nav_incremental(
    client: PoliteClient,
    fund_ids: list[str],
    perf_by_id: dict[str, dict],
    max_workers: int,
) -> None:
    NAV_DIR.mkdir(parents=True, exist_ok=True)
    today = datetime.now(timezone.utc).date()
    start = time.time()
    print(f"▶️ กำลังอัปเดต NAV แบบ incremental ({len(fund_ids)} กอง, workers={max_workers})...")

    def _one(fid: str) -> str:
        path = NAV_DIR / f"{fid}_nav.csv"
        existing = pd.DataFrame(columns=NAV_RAW_COLS)
        last_date: str | None = None
        if path.exists():
            try:
                existing = pd.read_csv(path, usecols=NAV_RAW_COLS, dtype={"date": str})
                if not existing.empty:
                    last_date = str(existing["date"].max())[:10]
            except Exception:
                existing = pd.DataFrame(columns=NAV_RAW_COLS)

        # เช็กวันล่าสุดจาก performance เพื่อข้ามการยิง API ถ้าไฟล์เดิมอัปเดตแล้ว
        perf_data = (perf_by_id.get(fid) or {}).get("data") or {}
        avail_raw = perf_data.get("data_date") or perf_data.get("day_end_date")
        avail_date = str(avail_raw)[:10] if avail_raw else None
        if last_date and avail_date and avail_date <= last_date:
            return "skipped"

        range_param = choose_range(last_date, today)
        payload = client.get_json(f"v2/public/funds/{fid}/nav/q", params={"range": range_param})
        navs = (payload or {}).get("data", {}).get("navs") if isinstance(payload, dict) else None
        if not navs:
            return "empty"

        new_df = pd.DataFrame(navs)
        for col in NAV_RAW_COLS:
            if col not in new_df.columns:
                new_df[col] = np.nan
        new_df = new_df[NAV_RAW_COLS].copy()
        new_df["date"] = new_df["date"].astype(str).str[:10]
        new_df["value"] = pd.to_numeric(new_df["value"], errors="coerce")
        new_df["amount"] = pd.to_numeric(new_df["amount"], errors="coerce")
        new_df = new_df.dropna(subset=["value"])

        if existing.empty:
            merged = new_df.sort_values("date").drop_duplicates("date", keep="last")
            added = len(merged)
        else:
            have = set(existing["date"].astype(str))
            add = new_df[~new_df["date"].isin(have)]
            if add.empty:
                return "no_new"
            merged = pd.concat([existing, add], ignore_index=True)
            merged = merged.sort_values("date").drop_duplicates("date", keep="first")
            added = len(add)

        if added > 0:
            merged[NAV_RAW_COLS].to_csv(path, index=False, lineterminator="\n", float_format="%.10g")
            return "updated"
        return "no_new"

    counts = {"updated": 0, "skipped": 0, "no_new": 0, "empty": 0}
    done = 0
    with concurrent.futures.ThreadPoolExecutor(max_workers=max_workers) as ex:
        futures = [ex.submit(_one, fid) for fid in fund_ids]
        for fut in concurrent.futures.as_completed(futures):
            st = fut.result()
            counts[st] = counts.get(st, 0) + 1
            done += 1
            if done % 500 == 0 or done == len(fund_ids):
                print(f"   ... NAV: {done}/{len(fund_ids)} {counts} ({time.time() - start:.1f}s)")


# =============================================================================
# Build Streaming Parquet (26 cols) + Latest Snapshot CSV
# =============================================================================
def build_indicators_outputs() -> None:
    BUILD_DIR.mkdir(parents=True, exist_ok=True)
    parquet_path = BUILD_DIR / "all_nav_indicators.parquet"
    latest_csv_path = DATA_DIR / "nav_latest_indicators.csv"

    nav_files = sorted(NAV_DIR.glob("*_nav.csv"))
    if not nav_files:
        print("⚠️ ไม่พบไฟล์ใน data/data_nav ข้ามขั้นตอนสร้าง Parquet")
        return

    start = time.time()
    print(f"▶️ กำลังคำนวณ Indicator และสร้าง Parquet จาก {len(nav_files)} กอง...")

    latest_rows: list[dict] = []
    total_rows = 0
    cols = PARQUET_SCHEMA.names

    with pq.ParquetWriter(parquet_path, PARQUET_SCHEMA, compression="zstd") as writer:
        for idx, path in enumerate(nav_files, 1):
            fid = path.name.replace("_nav.csv", "")
            try:
                df = pd.read_csv(path, usecols=NAV_RAW_COLS, dtype={"date": str})
                df["value"] = pd.to_numeric(df["value"], errors="coerce")
                df["amount"] = pd.to_numeric(df["amount"], errors="coerce")
                df = df.dropna(subset=["value"])
                if df.empty:
                    continue

                ind = compute_indicators(df)
                ind["fund_id"] = fid
                ind = ind[cols]

                table = pa.Table.from_pandas(ind, schema=PARQUET_SCHEMA, preserve_index=False)
                writer.write_table(table)
                total_rows += len(ind)
                latest_rows.append(ind.iloc[-1].to_dict())
            except Exception as e:
                print(f"⚠️ คำนวณ {fid} ไม่สำเร็จ: {e}")

            if idx % 500 == 0 or idx == len(nav_files):
                print(f"   ... คำนวณแล้ว {idx}/{len(nav_files)} กอง ({total_rows:,} แถว)")

    if latest_rows:
        pd.DataFrame(latest_rows).sort_values("fund_id").to_csv(
            latest_csv_path, index=False, encoding="utf-8-sig"
        )

    size_mb = parquet_path.stat().st_size / (1024 * 1024)
    print(
        f"✅ สร้าง {parquet_path} สำเร็จ ({total_rows:,} แถว, {size_mb:.1f} MB) "
        f"และ {latest_csv_path} ({len(latest_rows)} กอง) ใน {time.time() - start:.1f}s"
    )

# =============================================================================
# New Fund Detection Helper
# =============================================================================
def get_existing_fund_ids(filename: str) -> set[str]:
    """อ่านชุด fund_id ที่มีอยู่แล้วในไฟล์ CSV เพื่อหากองทุนที่เพิ่งเปิดใหม่"""
    path = DATA_DIR / filename
    if not path.exists():
        return set()
    try:
        cols = pd.read_csv(path, nrows=0).columns.tolist()
        key_col = (
            "data.fund_id"
            if "data.fund_id" in cols
            else ("fund_id" if "fund_id" in cols else None)
        )
        if not key_col:
            return set()
        s = pd.read_csv(path, usecols=[key_col], dtype=str)[key_col]
        return set(s.dropna().str.strip())
    except Exception:
        return set()

# =============================================================================
# CLI Entrypoint
# =============================================================================
def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--mode",
        choices=["daily", "weekly", "all", "build-indicators"],
        default="daily",
    )
    parser.add_argument("--limit", type=int, default=0, help="จำกัดจำนวนกอง (0 = ทั้งหมด)")
    parser.add_argument("--workers", type=int, default=MAX_WORKERS, help="จำนวน thread พร้อมกัน")
    args = parser.parse_args()

    DATA_DIR.mkdir(parents=True, exist_ok=True)

    if args.mode == "build-indicators":
        build_indicators_outputs()
        return

    client = PoliteClient(max_workers=args.workers)
    fund_ids = fetch_fund_list(client)
    if args.limit > 0:
        fund_ids = fund_ids[: args.limit]
        print(f"🧪 โหมดทดสอบ: จำกัด {len(fund_ids)} กอง")

    if args.mode in ("weekly", "all"):
        fetch_endpoint_csv(client, fund_ids, "", "overview.csv", args.workers)
        fetch_endpoint_csv(client, fund_ids, "/portfolio", "portfolio.csv", args.workers)
        fetch_endpoint_csv(client, fund_ids, "/fee", "fee.csv", args.workers)

    if args.mode == "daily":
        known_ids = get_existing_fund_ids("overview.csv")
        new_ids = [fid for fid in fund_ids if fid not in known_ids]
        if new_ids:
            print(f"🆕 พบกองทุนใหม่ {len(new_ids)} กอง -> กำลังดึง overview, portfolio, fee เพิ่มเติม...")
            fetch_endpoint_csv(client, new_ids, "", "overview.csv", args.workers)
            fetch_endpoint_csv(client, new_ids, "/portfolio", "portfolio.csv", args.workers)
            fetch_endpoint_csv(client, new_ids, "/fee", "fee.csv", args.workers)

    if args.mode in ("daily", "all"):
        perf_by_id = fetch_endpoint_csv(client, fund_ids, "/performance", "performance.csv", args.workers)
        fetch_nav_incremental(client, fund_ids, perf_by_id, args.workers)
        build_indicators_outputs()

    print(f"📊 สรุปการยิง API: {client.stats}")


if __name__ == "__main__":
    main()
