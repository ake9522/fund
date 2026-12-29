from __future__ import annotations

import argparse
import ast
import json
import os
import re
import time
from pathlib import Path
from typing import Any

import numpy as np
import pandas as pd
from joblib import Parallel, delayed
from scipy.optimize import minimize

# =============================================================================
# Config & Paths
# =============================================================================
DATA_DIR = Path(os.environ.get("DATA_DIR", "data"))
MERGED_FILE = DATA_DIR / "merged_fund_for_optimzed.csv"
OPT_DIR = DATA_DIR / "data_opt"

NULL_STRINGS = frozenset({"", "-", "--", "n/a", "na", "nan", "none", "null", "ไม่มี"})

# ตรวจจับเฉพาะรหัส Share Class ท้ายชื่อกอง เช่น -A, -B, -D, -I, -L, -A(A), -A(D), -RA, (A), (E)
# เพื่อไม่ให้เผลอตัดชื่อกองคนละตัว เช่น K-OIL, K-ENERGY, KT-MINING
SHARE_CLASS_SUFFIX_RE = re.compile(
    r"(?:-[A-Z](?:\([A-Z0-9]+\))?|-(?:RA|RD|RU|IA|ID|EA|ED|PA|PD|UI)|\([A-Z]{1,3}\))$",
    re.IGNORECASE,
)

PLANS_CONFIG: list[tuple[str, str]] = [
    ("A", "KASSET"),
    ("B", "SCBAM"),
    ("C", "KTAM"),
    ("D", "KSAM"),
    ("E", "TISCOAM"),
    ("F", "EASTSPRING"),
    ("G", "MFC"),
    ("H", "LHFUND"),
    ("I", "UOBAM"),
    ("J", "KKPAM"),
    ("K", "BBLAM"),
    ("L", "PRINCIPAL"),
    ("M", "ASP"),
    ("N", "ONEAM"),
    ("O", "TALISAM"),
    ("P", "DAOL"),
]


# =============================================================================
# Helpers
# =============================================================================
def _atomic_to_csv(df: pd.DataFrame, path: Path, index: bool = False) -> None:
    """เขียนลงไฟล์ชั่วคราวก่อนแล้วค่อยสลับทับไฟล์จริง เพื่อไม่ให้ไฟล์เดิมหายหรือเสียกลางทาง"""
    path.parent.mkdir(parents=True, exist_ok=True)
    tmp_path = path.with_suffix(path.suffix + ".tmp")
    df.to_csv(tmp_path, index=index, encoding="utf-8-sig")
    os.replace(tmp_path, path)


def _is_no_tax_type(series: pd.Series) -> pd.Series:
    return series.isna() | series.astype(str).str.strip().str.lower().isin(NULL_STRINGS)


def _get_base_fund_code(short_code: Any) -> str:
    """ตัดรหัส Share Class ท้ายชื่อกองทุน เพื่อจัดกลุ่มกองทุนเดียวกัน"""
    code = str(short_code).strip().upper()
    return SHARE_CLASS_SUFFIX_RE.sub("", code).strip()


def _deduplicate_share_classes(df: pd.DataFrame) -> pd.DataFrame:
    """เลือกเพียง 1 Share Class ต่อกองทุน โดยคัดตัวที่ข้อมูลครบและ Sharpe Ratio 1Y สูงสุด"""
    if df.empty:
        return df

    work = df.copy()
    work["_base_fund"] = work["short_code"].map(_get_base_fund_code)
    work["_has_opt_data"] = work["total_return_1y"].notna() & work["std_1y"].notna()
    safe_std = work["std_1y"].clip(lower=1e-6)
    work["_calc_sharpe"] = np.where(
        work["_has_opt_data"],
        work["total_return_1y"] / safe_std,
        -np.inf,
    )

    work = work.sort_values(
        by=["_has_opt_data", "_calc_sharpe", "short_code"],
        ascending=[False, False, True],
        na_position="last",
    )
    deduped = work.drop_duplicates(subset=["_base_fund"], keep="first")
    return deduped.drop(columns=["_base_fund", "_has_opt_data", "_calc_sharpe"]).reset_index(drop=True)


# =============================================================================
# Optimization Worker (SLSQP)
# =============================================================================
def _opt_worker(args: tuple[np.ndarray, np.ndarray, np.ndarray, int, int]):
    returns_arr, risks_arr, codes_arr, seed, plan_num = args
    rng = np.random.default_rng(seed)

    idx = rng.choice(len(returns_arr), size=10, replace=False)
    sub_ret = returns_arr[idx]
    sub_rsk = risks_arr[idx]

    def neg_sharpe(w: np.ndarray) -> float:
        p_ret = float(np.dot(w, sub_ret))
        p_std = float(np.sqrt(np.dot(w**2, sub_rsk**2)))
        return -p_ret / p_std if p_std > 0 else 0.0

    w0 = np.full(10, 0.1)
    bounds = [(0.0, 0.3)] * 10
    constraints = ({"type": "eq", "fun": lambda w: np.sum(w) - 1.0},)

    res = minimize(neg_sharpe, w0, method="SLSQP", bounds=bounds, constraints=constraints)
    if res.success:
        return (codes_arr[idx], res.x, sub_ret, sub_rsk, plan_num)
    return None


def _extract_yearly_returns(raw_val: Any) -> dict[int, float] | None:
    if raw_val is None or (isinstance(raw_val, float) and np.isnan(raw_val)):
        return None
    items = None
    if isinstance(raw_val, list):
        items = raw_val
    elif isinstance(raw_val, str):
        for parser in (json.loads, ast.literal_eval):
            try:
                items = parser(raw_val)
                break
            except (ValueError, SyntaxError, TypeError):
                continue
    if not isinstance(items, list):
        return None

    by_year: dict[int, float] = {}
    for idx, item in enumerate(items):
        if not isinstance(item, dict):
            continue
        val = item.get("value")
        if val is None:
            continue
        try:
            fval = float(val)
        except (TypeError, ValueError):
            continue
        if np.isnan(fval):
            continue
        year_raw = item.get("year")
        try:
            key = int(year_raw) if year_raw is not None else idx
        except (TypeError, ValueError):
            key = idx
        by_year[key] = fval

    return by_year if by_year else None


# =============================================================================
# Run Single Plan
# =============================================================================
def run_single_plan(
    df_perf_all: pd.DataFrame,
    plan_letter: str,
    amc_name: str,
    n_iterations: int = 10000,
) -> bool:
    t_start = time.time()
    print(f"\n🚀 [Plan {plan_letter}] กำลังประมวลผล {amc_name}...")

    amc_series = df_perf_all["amc_name_en"].astype(str).str.strip()
    m_amc = amc_series == amc_name
    m_tax = _is_no_tax_type(df_perf_all["fund_tax_type"])
    m_name = (
        (~df_perf_all["short_code"].astype(str).str.contains("PVD", case=False, na=False))
        & (~df_perf_all["name_th"].astype(str).str.contains("สถาบัน", case=False, na=False))
        & (~df_perf_all["name_th"].astype(str).str.contains("ห้ามขายผู้ลงทุนรายย่อย", case=False, na=False))
        & (~df_perf_all["name_th"].astype(str).str.contains("เพื่อผู้ลงทุนนิติบุคคล", case=False, na=False))
        & (~df_perf_all["name_th"].astype(str).str.contains("อัตโน", case=False, na=False))
    )
    df_filtered = df_perf_all[m_amc & m_tax & m_name].copy()

    df_filtered["total_return_1y"] = pd.to_numeric(df_filtered["total_return_1y"], errors="coerce")
    df_filtered["std_1y"] = pd.to_numeric(df_filtered["std_1y"], errors="coerce")

    before_dedup = len(df_filtered)
    df_filtered = _deduplicate_share_classes(df_filtered)
    print(f"   🧹 คัด Share Class ซ้ำ: {before_dedup} -> เหลือ {len(df_filtered)} กอง")

    df_opt = df_filtered[["short_code", "total_return_1y", "std_1y"]].dropna().copy()
    df_opt["std_1y"] = df_opt["std_1y"].clip(lower=1e-6)

    if len(df_opt) < 10:
        print(
            f"⚠️ ข้าม {amc_name}: เข้าเกณฑ์ไม่ถึง 10 กอง ({len(df_opt)} กอง) — คงไฟล์เดิมไว้ "
            f"[รวม={len(df_perf_all)}, ตรงAMC={int(m_amc.sum())}, "
            f"หลังกรองภาษี+ชื่อ={before_dedup}, หลังตัดShareClass={len(df_filtered)}, "
            f"มีreturn_1y={int(df_filtered['total_return_1y'].notna().sum())}, "
            f"มีstd_1y={int(df_filtered['std_1y'].notna().sum())}]"
        )
        return False

    codes_arr = df_opt["short_code"].to_numpy()
    returns_arr = df_opt["total_return_1y"].to_numpy(dtype="float64")
    risks_arr = df_opt["std_1y"].to_numpy(dtype="float64")

    # 1. รัน Optimize ด้วย Joblib Multi-Core
    tasks = [(returns_arr, risks_arr, codes_arr, i, i + 1) for i in range(n_iterations)]
    results = Parallel(n_jobs=-1, batch_size=250)(delayed(_opt_worker)(t) for t in tasks)

    records = []
    for item in results:
        if item is not None:
            c, w, ret, rsk, p_num = item
            for i in range(10):
                records.append({
                    "fund_code": c[i],
                    "weight": w[i],
                    "expected_return": ret[i],
                    "risk_std": rsk[i],
                    "plan": f"Plan {p_num}",
                    "sharpe_ratio": ret[i] / rsk[i] if rsk[i] > 0 else 0.0,
                })

    if not records:
        print(f"❌ [Plan {plan_letter}] ไม่มีพอร์ตที่ optimize สำเร็จ — คงไฟล์เดิมไว้")
        return False

    final_df = pd.DataFrame(records)

    # ไฟล์ที่ 1: optimized_portfolios_plan_{X}.csv
    _atomic_to_csv(final_df, OPT_DIR / f"optimized_portfolios_plan_{plan_letter}.csv")

    # ไฟล์ที่ 2: top_frequency_ranking_{X}.csv
    plan_summary = (
        final_df.groupby("plan", sort=False)
        .agg({"sharpe_ratio": "mean", "expected_return": "sum"})
        .reset_index()
    )
    top_plans = plan_summary[
        plan_summary["sharpe_ratio"] >= plan_summary["sharpe_ratio"].quantile(0.99)
    ]["plan"]
    top_funds_analysis = final_df[final_df["plan"].isin(top_plans)]

    fund_stats = (
        top_funds_analysis.groupby("fund_code")
        .agg({
            "weight": ["count", "mean", "sum"],
            "expected_return": "first",
            "risk_std": "first",
        })
        .reset_index()
    )
    fund_stats.columns = [
        "fund_code",
        "appearances",
        "avg_weight",
        "total_weight_impact",
        "return",
        "risk",
    ]
    fund_stats = fund_stats.sort_values(by="appearances", ascending=False)
    _atomic_to_csv(fund_stats, OPT_DIR / f"top_frequency_ranking_{plan_letter}.csv")

    # ไฟล์ที่ 3: efficient_frontier_points_{X}.csv
    port_summary = []
    for plan, group in final_df.groupby("plan", sort=False):
        w = group["weight"].to_numpy()
        r = group["expected_return"].to_numpy()
        s = group["risk_std"].to_numpy()
        p_ret = float(np.dot(w, r))
        p_risk = float(np.sqrt(np.dot(w**2, s**2)))
        port_summary.append({
            "plan": plan,
            "return": p_ret,
            "risk": p_risk,
            "sharpe": p_ret / p_risk if p_risk > 0 else np.nan,
        })

    ef_df = pd.DataFrame(port_summary)
    ef_df = ef_df[(ef_df["risk"] > 0) & (ef_df["return"] > 0)].sort_values(by="risk")

    efficient_points = []
    max_return = -np.inf
    for _, row in ef_df.iterrows():
        if row["return"] > max_return:
            efficient_points.append(row)
            max_return = row["return"]
    _atomic_to_csv(
        pd.DataFrame(efficient_points),
        OPT_DIR / f"efficient_frontier_points_{plan_letter}.csv",
    )

    # ไฟล์ที่ 4: correlation_coefficient_{X}.csv
    if "sharpe_ratio_1y" in df_filtered.columns and "returns_year" in df_filtered.columns:
        df_filtered["sharpe_ratio_1y"] = pd.to_numeric(df_filtered["sharpe_ratio_1y"], errors="coerce")
        top_funds = (
            df_filtered.dropna(subset=["sharpe_ratio_1y"])
            .nlargest(500, "sharpe_ratio_1y")[["short_code", "returns_year"]]
            .drop_duplicates(subset=["short_code"])
        )
        returns_dict = {}
        for _, row in top_funds.iterrows():
            y_ret = _extract_yearly_returns(row["returns_year"])
            if y_ret:
                returns_dict[str(row["short_code"])] = y_ret
        if returns_dict:
            df_corr_input = pd.DataFrame(returns_dict).sort_index()
            _atomic_to_csv(
                df_corr_input.corr(),
                OPT_DIR / f"correlation_coefficient_{plan_letter}.csv",
                index=True,
            )

    print(f"✅ [Plan {plan_letter}] อัปเดตทับครบ 4 ไฟล์ (ใช้เวลา: {time.time() - t_start:.2f} วินาที)")
    return True


# =============================================================================
# CLI Entrypoint
# =============================================================================
def main() -> None:
    parser = argparse.ArgumentParser()
    parser.add_argument(
        "--iterations",
        type=int,
        default=10000,
        help="จำนวนพอร์ตที่สุ่มต่อแผน (ค่าเริ่มต้น 10000)",
    )
    parser.add_argument(
        "--plans",
        type=str,
        default="",
        help="ระบุแผนที่ต้องการรัน เช่น A,B,C (เว้นว่าง = รันครบ A-J)",
    )
    args = parser.parse_args()

    if not MERGED_FILE.exists():
        raise FileNotFoundError(f"ไม่พบไฟล์ {MERGED_FILE} กรุณารัน build_merged_fund.py ก่อน")

    selected = {p.strip().upper() for p in args.plans.split(",") if p.strip()}
    target_plans = [
        (letter, amc)
        for letter, amc in PLANS_CONFIG
        if not selected or letter in selected
    ]

    # ไม่ลบโฟลเดอร์ OPT_DIR เดิมทิ้ง จะเขียนทับเฉพาะแผนที่คำนวณใหม่สำเร็จเท่านั้น
    OPT_DIR.mkdir(parents=True, exist_ok=True)

    df_perf_all = pd.read_csv(MERGED_FILE, low_memory=False)

    print(
        f"📋 สรุป merged: {len(df_perf_all)} แถว | "
        f"total_return_1y(ไม่ว่าง)={pd.to_numeric(df_perf_all['total_return_1y'], errors='coerce').notna().sum()} | "
        f"std_1y(ไม่ว่าง)={pd.to_numeric(df_perf_all['std_1y'], errors='coerce').notna().sum()}"
    )
    print("📋 ตัวอย่าง amc_name_en:", df_perf_all["amc_name_en"].dropna().unique()[:15].tolist())

    total_start = time.time()

    succeeded = 0
    for letter, amc in target_plans:
        if run_single_plan(df_perf_all, letter, amc, n_iterations=args.iterations):
            succeeded += 1

    print(
        f"\n🎉 ประมวลผลเสร็จสิ้น: อัปเดตสำเร็จ {succeeded}/{len(target_plans)} Plans "
        f"(เวลารวม: {(time.time() - total_start) / 60:.2f} นาที)"
    )


if __name__ == "__main__":
    main()
