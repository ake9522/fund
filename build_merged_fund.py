from __future__ import annotations

import argparse
import ast
import concurrent.futures
import json
import os
import re
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

DATA_DIR = Path(os.environ.get("DATA_DIR", "data"))
NAV_DIR = DATA_DIR / "data_nav"
OUT_FILE = DATA_DIR / "merged_fund_for_optimzed.csv"

NULL_STRINGS = frozenset({"", "-", "--", "n/a", "na", "nan", "none", "null", "ไม่มี"})

FEE_PATTERNS = [
    ("fee_total_expense", "ค่าใช้จ่ายรวมทั้งหมด"),
    ("fee_management", "ค่าธรรมเนียมการจัดการ"),
    ("fee_front_end", "front-end"),
    ("fee_back_end", "back-end"),
    ("fee_switch_in", "switching in"),
    ("fee_switch_out", "switching out"),
]


def _is_missing(val: Any) -> bool:
    if val is None or val is pd.NA or val is pd.NaT:
        return True
    if isinstance(val, float) and np.isnan(val):
        return True
    if isinstance(val, str) and val.strip().lower() in NULL_STRINGS:
        return True
    return False


def _to_float(val: Any) -> float | None:
    if _is_missing(val) or isinstance(val, bool):
        return None
    if isinstance(val, (int, float, np.integer, np.floating)):
        f = float(val)
        return None if np.isnan(f) or np.isinf(f) else f
    m = re.search(r"-?\d+(?:\.\d+)?", str(val).replace(",", ""))
    return float(m.group()) if m else None


def _strip_data_prefix(df: pd.DataFrame) -> pd.DataFrame:
    """ตัด prefix 'data.' จากคอลัมน์ที่ได้จาก pd.json_normalize()"""
    rename_map = {}
    for col in df.columns:
        clean_col = col[5:] if col.startswith("data.") else col
        rename_map[col] = clean_col
    df = df.rename(columns=rename_map)
    return df.loc[:, ~df.columns.duplicated()].copy()


def _load_raw_table(filename: str) -> pd.DataFrame:
    path = DATA_DIR / filename
    if not path.exists():
        print(f"⚠️ ไม่พบไฟล์ {path} (ข้ามตารางนี้)")
        return pd.DataFrame()
    df = pd.read_csv(path, low_memory=False)
    df = _strip_data_prefix(df)
    if "fund_id" not in df.columns and "id" in df.columns:
        df = df.rename(columns={"id": "fund_id"})
    if "fund_id" not in df.columns:
        return pd.DataFrame()
    df["fund_id"] = df["fund_id"].astype(str).str.strip()
    df = df[df["fund_id"].notna() & (df["fund_id"] != "") & (df["fund_id"] != "nan")]
    return df.drop_duplicates(subset=["fund_id"], keep="last").reset_index(drop=True)


def _parse_fee_cell(raw_fees: Any) -> dict[str, float | None]:
    out: dict[str, float | None] = {k: None for k, _ in FEE_PATTERNS}
    if _is_missing(raw_fees):
        return out

    items = None
    if isinstance(raw_fees, list):
        items = raw_fees
    elif isinstance(raw_fees, str):
        for parser in (json.loads, ast.literal_eval):
            try:
                items = parser(raw_fees)
                break
            except (ValueError, SyntaxError, TypeError):
                continue

    if not isinstance(items, list):
        return out

    for fee in items:
        if not isinstance(fee, dict):
            continue
        desc = str(fee.get("description") or "").lower()
        unit = str(fee.get("unit") or "")
        if "%" not in unit:
            continue
        for col_key, keyword in FEE_PATTERNS:
            if keyword in desc and out[col_key] is None:
                val = _to_float(fee.get("actual_value"))
                out[col_key] = val if val is not None else _to_float(fee.get("rate"))
                break
    return out


def build_fee_table(fee_df: pd.DataFrame) -> pd.DataFrame:
    if fee_df.empty or "fees" not in fee_df.columns:
        return pd.DataFrame(columns=["fund_id"] + [k for k, _ in FEE_PATTERNS])

    rows = []
    for fid, raw_fees in zip(fee_df["fund_id"], fee_df["fees"]):
        parsed = _parse_fee_cell(raw_fees)
        parsed["fund_id"] = fid
        rows.append(parsed)
    return pd.DataFrame(rows)


def _merge_tables(base: pd.DataFrame, right: pd.DataFrame, prefer_right: bool = False) -> pd.DataFrame:
    if right.empty:
        return base
    overlap = [c for c in right.columns if c != "fund_id" and c in base.columns]
    new_cols = ["fund_id"] + [c for c in right.columns if c != "fund_id" and c not in base.columns]

    if len(new_cols) > 1:
        base = base.merge(right[new_cols], on="fund_id", how="left")

    if prefer_right and overlap:
        right_idx = right.set_index("fund_id")
        for col in overlap:
            mapped = base["fund_id"].map(right_idx[col])
            base[col] = mapped.combine_first(base[col])
    return base


def _compute_nav_std_1y(fund_id: str) -> tuple[str, float | None]:
    """คำนวณ 1Y Annualized Volatility (%) จากไฟล์ NAV รายวันใน data/data_nav/"""
    path = NAV_DIR / f"{fund_id}_nav.csv"
    if not path.exists():
        return fund_id, None
    try:
        df = pd.read_csv(path, usecols=["date", "value"], dtype={"date": str})
        df["date"] = pd.to_datetime(df["date"], errors="coerce")
        df["value"] = pd.to_numeric(df["value"], errors="coerce")
        df = df.dropna(subset=["date", "value"]).sort_values("date").drop_duplicates("date", keep="last")
        if len(df) < 180:
            return fund_id, None

        cutoff = df["date"].iloc[-1] - pd.Timedelta(days=365)
        sub = df[df["date"] >= cutoff]
        if len(sub) < 180:
            return fund_id, None

        ret = sub["value"].pct_change().dropna()
        if len(ret) < 150:
            return fund_id, None

        std_1y = float(ret.std(ddof=1) * np.sqrt(252) * 100.0)
        if np.isnan(std_1y) or np.isinf(std_1y) or std_1y <= 0:
            return fund_id, None
        return fund_id, round(std_1y, 6)
    except Exception:
        return fund_id, None


def _fill_missing_risk_from_nav(base: pd.DataFrame) -> pd.DataFrame:
    """เติมค่า std_1y และ sharpe_ratio_1y จาก NAV กรณี API ส่งค่าว่างมา"""
    for col in ("total_return_1y", "std_1y", "sharpe_ratio_1y"):
        if col not in base.columns:
            base[col] = np.nan
        else:
            base[col] = base[col].map(_to_float)

    api_std_count = int(base["std_1y"].notna().sum())
    need_mask = base["std_1y"].isna() & base["total_return_1y"].notna()
    need_ids = base.loc[need_mask, "fund_id"].tolist()

    if need_ids and NAV_DIR.exists():
        print(f"🧮 std_1y จาก API มี {api_std_count} กอง -> กำลังคำนวณเสริมจาก data_nav สำหรับ {len(need_ids)} กอง...")
        computed: dict[str, float] = {}
        with concurrent.futures.ThreadPoolExecutor(max_workers=8) as ex:
            for fid, val in ex.map(_compute_nav_std_1y, need_ids):
                if val is not None:
                    computed[fid] = val

        if computed:
            base.loc[need_mask, "std_1y"] = base.loc[need_mask, "fund_id"].map(computed)
            print(f"✅ คำนวณ std_1y จาก data_nav เติมได้ {len(computed)} กอง (รวมมี std_1y ทั้งหมด {int(base['std_1y'].notna().sum())} กอง)")

    # เติม sharpe_ratio_1y หากว่างด้วย (ใช้จัดอันดับตอนทำ Correlation)
    need_sharpe = base["sharpe_ratio_1y"].isna() & base["total_return_1y"].notna() & (base["std_1y"] > 0)
    if need_sharpe.any():
        base.loc[need_sharpe, "sharpe_ratio_1y"] = (
            base.loc[need_sharpe, "total_return_1y"] / base.loc[need_sharpe, "std_1y"]
        )

    return base


def build_merged_fund(active_only: bool = True) -> pd.DataFrame:
    fund_list = _load_raw_table("finnomena_fund_list.csv")
    overview = _load_raw_table("overview.csv")
    performance = _load_raw_table("performance.csv")
    fee_raw = _load_raw_table("fee.csv")
    portfolio = _load_raw_table("portfolio.csv")
    nav_latest = _load_raw_table("nav_latest_indicators.csv")

    if overview.empty and fund_list.empty:
        raise FileNotFoundError("ไม่พบทั้ง overview.csv และ finnomena_fund_list.csv ในโฟลเดอร์ data/")

    if not performance.empty:
        risk_cols = [c for c in performance.columns if any(k in c.lower() for k in ("std", "sd", "sharpe"))]
        print(f"🔎 คอลัมน์ความเสี่ยงใน performance.csv: {risk_cols}")

    # ตั้งต้นจาก overview เป็นหลัก แล้วเติมข้อมูลที่ขาดจาก fund_list
    base = overview.copy() if not overview.empty else fund_list.copy()
    if not overview.empty and not fund_list.empty:
        base = _merge_tables(base, fund_list, prefer_right=False)

    # รวม performance (ให้ค่าจาก performance ทับค่าว่าง/ค่าเก่าใน overview ได้)
    base = _merge_tables(base, performance, prefer_right=True)
    base = _merge_tables(base, build_fee_table(fee_raw), prefer_right=True)
    base = _merge_tables(base, portfolio, prefer_right=False)

    if not nav_latest.empty:
        nav_latest = nav_latest.rename(columns={"date": "latest_nav_date", "value": "latest_nav"})
        base = _merge_tables(base, nav_latest, prefer_right=False)

    # Fallback ค่าธรรมเนียมจาก overview หาก /fee ไม่มีข้อมูล
    fee_fallbacks = [
        ("fee_front_end", "real_front_end_fee"),
        ("fee_back_end", "real_back_end_fee"),
        ("fee_management", "real_management_fee"),
        ("fee_total_expense", "net_expense_ratio"),
    ]
    for target_col, fallback_col in fee_fallbacks:
        if target_col in base.columns and fallback_col in base.columns:
            base[target_col] = base[target_col].combine_first(base[fallback_col].map(_to_float))

    # กรองเฉพาะกองที่ยังเปิดดำเนินการ (sec_is_active != False)
    if active_only and "sec_is_active" in base.columns:
        is_closed = base["sec_is_active"].astype(str).str.strip().str.lower().isin({"false", "0", "no"})
        base = base[~is_closed].copy()

    # เติม std_1y / sharpe_ratio_1y จาก NAV หาก API ส่งค่าว่างมา
    base = _fill_missing_risk_from_nav(base)

    # จัดเรียงคอลัมน์ให้ fund_id อยู่แรกสุด และเรียงแถวตาม fund_id
    other_cols = [c for c in base.columns if c != "fund_id"]
    base = base[["fund_id"] + other_cols].sort_values("fund_id").reset_index(drop=True)

    OUT_FILE.parent.mkdir(parents=True, exist_ok=True)
    base.to_csv(OUT_FILE, index=False, encoding="utf-8-sig")
    print(f"✅ สร้าง {OUT_FILE} สำเร็จ ({len(base)} กอง, {len(base.columns)} คอลัมน์)")
    return base


def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--include-inactive",
        action="store_true",
        help="รวมกองทุนที่ปิดไปแล้วด้วย (ค่าเริ่มต้นคือกรองเฉพาะกองที่ active)",
    )
    args = parser.parse_args()
    build_merged_fund(active_only=not args.include_inactive)


if __name__ == "__main__":
    main()
