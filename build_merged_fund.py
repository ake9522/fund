from __future__ import annotations

import argparse
import ast
import json
import os
import re
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd

DATA_DIR = Path(os.environ.get("DATA_DIR", "data"))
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
    # หากมีชื่อคอลัมน์ซ้ำหลังตัด prefix ให้เก็บคอลัมน์แรกไว้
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


def _merge_without_collision(base: pd.DataFrame, right: pd.DataFrame) -> pd.DataFrame:
    if right.empty:
        return base
    new_cols = ["fund_id"] + [c for c in right.columns if c != "fund_id" and c not in base.columns]
    if len(new_cols) == 1:
        return base
    return base.merge(right[new_cols], on="fund_id", how="left")


def build_merged_fund(active_only: bool = True) -> pd.DataFrame:
    fund_list = _load_raw_table("finnomena_fund_list.csv")
    overview = _load_raw_table("overview.csv")
    performance = _load_raw_table("performance.csv")
    fee_raw = _load_raw_table("fee.csv")
    portfolio = _load_raw_table("portfolio.csv")
    nav_latest = _load_raw_table("nav_latest_indicators.csv")

    if overview.empty and fund_list.empty:
        raise FileNotFoundError("ไม่พบทั้ง overview.csv และ finnomena_fund_list.csv ในโฟลเดอร์ data/")

    # ตั้งต้นจาก overview เป็นหลัก (ข้อมูลครบสุด) แล้วเติมข้อมูลที่ขาดจาก fund_list
    base = overview.copy() if not overview.empty else fund_list.copy()
    if not overview.empty and not fund_list.empty:
        base = _merge_without_collision(base, fund_list)

    # รวม performance, parsed fees, portfolio และ latest NAV indicators
    base = _merge_without_collision(base, performance)
    base = _merge_without_collision(base, build_fee_table(fee_raw))
    base = _merge_without_collision(base, portfolio)

    if not nav_latest.empty:
        nav_latest = nav_latest.rename(columns={"date": "latest_nav_date", "value": "latest_nav"})
        base = _merge_without_collision(base, nav_latest)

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
