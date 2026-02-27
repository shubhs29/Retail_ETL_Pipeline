"""
PART 3 — Data Quality & Validation Layer
Runs validation checks before warehouse loading.
Logs invalid records to an error table with source, row_id, error reason, timestamp.
"""

import os
import logging
from datetime import datetime

import pandas as pd
import numpy as np
import yaml

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s"
)
logger = logging.getLogger("Validation")


def load_config(config_path: str = "config/config.yaml") -> dict:
    with open(config_path, "r") as f:
        return yaml.safe_load(f)


# ─────────────────────────────────────────────
# INDIVIDUAL CHECKS
# ─────────────────────────────────────────────

def check_null_threshold(df: pd.DataFrame, source: str, critical_cols: list, threshold_pct: float) -> list:
    """Fail rows where critical columns exceed null threshold."""
    errors = []
    for col in critical_cols:
        if col not in df.columns:
            continue
        null_mask = df[col].isna()
        null_pct = null_mask.mean() * 100
        if null_pct > threshold_pct:
            logger.warning(f"[{source}] Column '{col}' has {null_pct:.1f}% nulls (threshold: {threshold_pct}%)")
        for idx in df.index[null_mask]:
            errors.append({
                "source_file": source,
                "row_id": idx,
                "error_type": "NULL_CRITICAL_FIELD",
                "error_reason": f"Null value in critical column: {col}",
                "timestamp": datetime.now().isoformat()
            })
    return errors


def check_duplicate_primary_keys(df: pd.DataFrame, source: str, pk_col: str) -> list:
    """Detect duplicate primary keys."""
    errors = []
    if pk_col not in df.columns:
        return errors
    dupes = df[df.duplicated(subset=[pk_col], keep=False)]
    for idx in dupes.index:
        errors.append({
            "source_file": source,
            "row_id": idx,
            "error_type": "DUPLICATE_PRIMARY_KEY",
            "error_reason": f"Duplicate value '{df.loc[idx, pk_col]}' in primary key column: {pk_col}",
            "timestamp": datetime.now().isoformat()
        })
    logger.info(f"[{source}] Duplicate PK check: {len(dupes)} offending rows")
    return errors


def check_negative_price(df: pd.DataFrame, source: str, price_col: str = "price") -> list:
    """Detect negative or zero prices."""
    errors = []
    if price_col not in df.columns:
        return errors
    prices = pd.to_numeric(df[price_col], errors="coerce")
    bad_mask = prices < 0
    for idx in df.index[bad_mask]:
        errors.append({
            "source_file": source,
            "row_id": idx,
            "error_type": "NEGATIVE_PRICE",
            "error_reason": f"Price is negative: {df.loc[idx, price_col]}",
            "timestamp": datetime.now().isoformat()
        })
    logger.info(f"[{source}] Negative price check: {bad_mask.sum()} violations")
    return errors


def check_future_order_dates(df: pd.DataFrame, source: str, date_col: str = "order_date") -> list:
    """Flag order dates in the future (likely data errors)."""
    errors = []
    if date_col not in df.columns:
        return errors
    dates = pd.to_datetime(df[date_col], errors="coerce")
    now = pd.Timestamp.now()
    future_mask = dates > now
    for idx in df.index[future_mask]:
        errors.append({
            "source_file": source,
            "row_id": idx,
            "error_type": "FUTURE_ORDER_DATE",
            "error_reason": f"Order date is in the future: {df.loc[idx, date_col]}",
            "timestamp": datetime.now().isoformat()
        })
    logger.info(f"[{source}] Future date check: {future_mask.sum()} violations")
    return errors


def check_referential_integrity(
    df_child: pd.DataFrame, child_key: str,
    df_parent: pd.DataFrame, parent_key: str,
    child_source: str
) -> list:
    """Check all FK values exist in parent table."""
    errors = []
    if child_key not in df_child.columns or parent_key not in df_parent.columns:
        return errors
    valid_keys = set(df_parent[parent_key].dropna().astype(str))
    child_keys = df_child[child_key].astype(str)
    bad_mask = ~child_keys.isin(valid_keys) & child_keys.notna()
    for idx in df_child.index[bad_mask]:
        errors.append({
            "source_file": child_source,
            "row_id": idx,
            "error_type": "REFERENTIAL_INTEGRITY",
            "error_reason": (
                f"Foreign key '{df_child.loc[idx, child_key]}' in column '{child_key}' "
                f"not found in parent '{parent_key}'"
            ),
            "timestamp": datetime.now().isoformat()
        })
    logger.info(f"[{child_source}] Referential integrity check: {bad_mask.sum()} orphan rows")
    return errors


def check_invalid_quantity(df: pd.DataFrame, source: str, qty_col: str = "quantity") -> list:
    """Flag zero or negative quantities in transactions."""
    errors = []
    if qty_col not in df.columns:
        return errors
    qty = pd.to_numeric(df[qty_col], errors="coerce")
    bad_mask = qty <= 0
    for idx in df.index[bad_mask]:
        errors.append({
            "source_file": source,
            "row_id": idx,
            "error_type": "INVALID_QUANTITY",
            "error_reason": f"Quantity is zero or negative: {df.loc[idx, qty_col]}",
            "timestamp": datetime.now().isoformat()
        })
    logger.info(f"[{source}] Invalid quantity check: {bad_mask.sum()} violations")
    return errors


# ─────────────────────────────────────────────
# VALIDATION RUNNER
# ─────────────────────────────────────────────

def run_validation(
    curated: dict,
    raw_clean: dict,
    config_path: str = "config/config.yaml"
) -> dict:
    """
    Run all validation checks on curated tables.
    Returns validated DataFrames (bad rows removed) and an error table.
    """
    config = load_config(config_path)
    errors_dir = config["paths"]["errors"]
    threshold_pct = config["validation"]["null_threshold_pct"]
    os.makedirs(errors_dir, exist_ok=True)

    all_errors = []

    # ── Products validation ──
    df_prod = curated["dim_products"].copy()
    all_errors += check_null_threshold(df_prod, "flipkart.csv", ["product_id", "product_name", "price"], threshold_pct)
    all_errors += check_duplicate_primary_keys(df_prod, "flipkart.csv", "product_id")
    all_errors += check_negative_price(df_prod, "flipkart.csv", "price")

    # ── Transactions validation ──
    df_txn = raw_clean["transactions"].copy()
    all_errors += check_null_threshold(df_txn, "online_retail.csv", ["invoice_no", "product_id", "quantity", "unit_price"], threshold_pct)
    all_errors += check_future_order_dates(df_txn, "online_retail.csv", "order_date")
    all_errors += check_invalid_quantity(df_txn, "online_retail.csv", "quantity")
    all_errors += check_negative_price(df_txn, "online_retail.csv", "unit_price")
    all_errors += check_referential_integrity(df_txn, "product_id", df_prod, "product_id", "online_retail.csv")

    # ── Inventory validation ──
    df_inv = curated["dim_inventory"].copy()
    all_errors += check_null_threshold(df_inv, "inventory.json", ["product_id", "stock_qty"], threshold_pct)
    all_errors += check_duplicate_primary_keys(df_inv, "inventory.json", "product_id")
    all_errors += check_referential_integrity(df_inv, "product_id", df_prod, "product_id", "inventory.json")

    # ── Build error table ──
    error_df = pd.DataFrame(all_errors, columns=[
        "source_file", "row_id", "error_type", "error_reason", "timestamp"
    ])

    error_path = os.path.join(errors_dir, f"error_log_{datetime.now().strftime('%Y%m%d_%H%M%S')}.csv")
    error_df.to_csv(error_path, index=False)
    logger.info(f"Validation complete. Total errors logged: {len(error_df)}")
    logger.info(f"Error log saved: {error_path}")

    # ── Produce clean (valid-only) tables by removing bad rows ──
    bad_product_rows = error_df[
        (error_df["source_file"] == "flipkart.csv") &
        (error_df["error_type"].isin(["DUPLICATE_PRIMARY_KEY", "NEGATIVE_PRICE", "NULL_CRITICAL_FIELD"]))
    ]["row_id"].unique()

    bad_txn_rows = error_df[
        (error_df["source_file"] == "online_retail.csv") &
        (error_df["error_type"].isin(["FUTURE_ORDER_DATE", "INVALID_QUANTITY", "NEGATIVE_PRICE", "REFERENTIAL_INTEGRITY"]))
    ]["row_id"].unique()

    bad_inv_rows = error_df[
        (error_df["source_file"] == "inventory.json") &
        (error_df["error_type"].isin(["DUPLICATE_PRIMARY_KEY", "REFERENTIAL_INTEGRITY"]))
    ]["row_id"].unique()

    valid_products = curated["dim_products"].drop(index=bad_product_rows, errors="ignore")
    valid_txn = curated["fact_sales"].drop(index=bad_txn_rows, errors="ignore")
    valid_inventory = curated["dim_inventory"].drop(index=bad_inv_rows, errors="ignore")

    # Print validation summary
    print("\n" + "="*60)
    print("       DATA QUALITY VALIDATION SUMMARY")
    print("="*60)
    print(f"  Total errors found     : {len(error_df)}")
    error_summary = error_df.groupby("error_type").size().reset_index(name="count")
    for _, row in error_summary.iterrows():
        print(f"  {row['error_type']:<35}: {row['count']}")
    print(f"\n  Products valid rows    : {len(valid_products)}/{len(curated['dim_products'])}")
    print(f"  Sales fact valid rows  : {len(valid_txn)}/{len(curated['fact_sales'])}")
    print(f"  Inventory valid rows   : {len(valid_inventory)}/{len(curated['dim_inventory'])}")
    print(f"\n  Error log              : {error_path}")
    print("="*60 + "\n")

    return {
        "dim_products": valid_products,
        "dim_inventory": valid_inventory,
        "fact_sales": valid_txn,
        "error_table": error_df,
    }


if __name__ == "__main__":
    from src.ingestion.ingest import run_ingestion
    from src.transformation.transform import run_transformation

    raw = run_ingestion()
    curated = run_transformation(raw)
    run_validation(curated, curated["_clean"])
