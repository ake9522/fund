from __future__ import annotations

import argparse
import ast
import json
import os
import shutil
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
]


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
) -> None:
    t_start = time.time()
    print(f"\n🚀 [Plan {plan_letter}] กำลังประมวลผล {amc_name}...")

    df_filtered = df_perf_all[
        (df_perf_all["amc_name_en"] == amc_name)
        & (df_perf_all["fund_tax_type"].isna())
        & (~df_perf_all["short_code"].astype(str).str.contains("PVD", case=False, na=False))
        & (~df_perf_all["name_th"].astype(str).str.contains("สถาบัน", case=False, na=False))
        & (~df_perf_all["name_th"].astype(str).str.contains("ห้ามขายผู้ลงทุนรายย่อย", case=False, na=False))
        & (~df_perf_all["name_th"].astype(str).str.contains("เพื่อผู้ลงทุนนิติบุคคล", case=False, na=False))
        & (~df_perf_all["name_th"].astype(str).str.contains("อัตโน", case=False, na=False))
    ].copy()

    df_opt = df_filtered[["short_code", "total_return_1y", "std_1y"]].dropna().copy()
    df_opt["std_1y"] = df_opt["std_1y"].clip(lower=1e-6)

    if len(df_opt) < 10:
        print(f"⚠️ ข้าม {amc_name}: มีกองทุนที่เข้าเกณฑ์ไม่ถึง 10 กอง ({len(df_opt)} กอง)")
        return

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
        print(f"❌ [Plan {plan_letter}] ไม่มีพอร์ตที่ optimize สำเร็จ")
        return

    final_df = pd.DataFrame(records)

    # ไฟล์ที่ 1: optimized_portfolios_plan_{X}.csv
    opt_file = OPT_DIR / f"optimized_portfolios_plan_{plan_letter}.csv"
    final_df.to_csv(opt_file, index=False, encoding="utf-8-sig")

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
    fund_stats.to_csv(
        OPT_DIR / f"top_frequency_ranking_{plan_letter}.csv",
        index=False,
        encoding="utf-8-sig",
    )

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
    pd.DataFrame(efficient_points).to_csv(
        OPT_DIR / f"efficient_frontier_points_{plan_letter}.csv",
        index=False,
        encoding="utf-8-sig",
    )

    # ไฟล์ที่ 4: correlation_coefficient_{X}.csv
    if "sharpe_ratio_1y" in df_filtered.columns and "returns_year" in df_filtered.columns:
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
            df_corr_input.corr().to_csv(
                OPT_DIR / f"correlation_coefficient_{plan_letter}.csv",
                encoding="utf-8-sig",
            )


    print(f"✅ [Plan {plan_letter}] สำเร็จครบ 4 ไฟล์ (ใช้เวลา: {time.time() - t_start:.2f} วินาที)")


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

    # ล้างโฟลเดอร์เก่าและสร้างใหม่เมื่อรันครบทุกแผน (เหมือนใน Notebook)
    if not selected and OPT_DIR.exists():
        shutil.rmtree(OPT_DIR)
    OPT_DIR.mkdir(parents=True, exist_ok=True)

    df_perf_all = pd.read_csv(MERGED_FILE, low_memory=False)
    total_start = time.time()

    for letter, amc in target_plans:
        run_single_plan(df_perf_all, letter, amc, n_iterations=args.iterations)

    print(
        f"\n🎉 ประมวลผลครบ {len(target_plans)} Plans เสร็จสมบูรณ์! "
        f"เวลารวมทั้งหมด: {(time.time() - total_start) / 60:.2f} นาที"
    )


if __name__ == "__main__":
    main()
