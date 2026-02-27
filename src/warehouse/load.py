"""
PART 4 — ELT Warehouse Loading
Loads validated curated tables into SQLite warehouse using:
  - Surrogate keys
  - Merge / Upsert logic
  - Incremental load support
  - Pipeline run logging
"""

import os
import sqlite3
import logging
from datetime import datetime
from pathlib import Path

import pandas as pd
import yaml

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s"
)
logger = logging.getLogger("WarehouseLoad")


def load_config(config_path: str = "config/config.yaml") -> dict:
    with open(config_path, "r") as f:
        return yaml.safe_load(f)


def get_connection(db_path: str) -> sqlite3.Connection:
    os.makedirs(os.path.dirname(db_path), exist_ok=True)
    # timeout=30s prevents instant lock errors on WSL/Windows filesystems
    conn = sqlite3.connect(db_path, timeout=30, check_same_thread=False)
    try:
        # WAL mode fails on Windows NTFS paths accessed via WSL — skip it
        conn.execute("PRAGMA journal_mode=DELETE;")
    except sqlite3.OperationalError:
        pass
    conn.execute("PRAGMA foreign_keys=ON;")
    conn.execute("PRAGMA busy_timeout=30000;")
    return conn


def create_schema(conn: sqlite3.Connection, ddl_path: str = "src/warehouse/ddl.sql"):
    """Run DDL to create tables if they don't exist."""
    with open(ddl_path, "r") as f:
        ddl = f.read()
    conn.executescript(ddl)
    conn.commit()
    logger.info("Warehouse schema initialized.")


def log_pipeline_run(conn: sqlite3.Connection, stage: str, status: str,
                     rows_processed: int, rows_inserted: int, rows_updated: int = 0, notes: str = ""):
    conn.execute(
        """INSERT INTO pipeline_run_log
           (run_timestamp, stage, status, rows_processed, rows_inserted, rows_updated, notes)
           VALUES (?, ?, ?, ?, ?, ?, ?)""",
        (datetime.now().isoformat(), stage, status, rows_processed, rows_inserted, rows_updated, notes)
    )
    conn.commit()


def upsert_dim_products(conn: sqlite3.Connection, df: pd.DataFrame) -> tuple:
    """
    Merge/Upsert dim_products.
    Strategy: INSERT OR REPLACE (handles both inserts and updates by natural key).
    """
    cols = [
        "product_sk", "product_id", "product_name", "category", "brand",
        "price", "discount_pct", "discounted_price", "rating", "review_count",
        "description", "price_bucket", "rating_tier", "is_active", "load_timestamp"
    ]

    # Keep only available columns
    available_cols = [c for c in cols if c in df.columns]
    df_load = df[available_cols].copy()
    df_load["updated_at"] = datetime.now().isoformat()

    # Check existing rows
    existing = pd.read_sql("SELECT product_id FROM dim_products", conn)
    existing_ids = set(existing["product_id"].tolist())

    new_rows = df_load[~df_load["product_id"].isin(existing_ids)]
    update_rows = df_load[df_load["product_id"].isin(existing_ids)]

    # Insert new
    if len(new_rows) > 0:
        new_rows.to_sql("dim_products", conn, if_exists="append", index=False)

    # Update existing (re-insert with REPLACE)
    if len(update_rows) > 0:
        for _, row in update_rows.iterrows():
            cols_str = ", ".join(row.index)
            placeholders = ", ".join(["?"] * len(row))
            conn.execute(
                f"INSERT OR REPLACE INTO dim_products ({cols_str}) VALUES ({placeholders})",
                tuple(row.values)
            )
        conn.commit()

    inserted = len(new_rows)
    updated = len(update_rows)
    logger.info(f"dim_products: {inserted} inserted, {updated} updated")
    return inserted, updated


def upsert_dim_inventory(conn: sqlite3.Connection, df: pd.DataFrame) -> tuple:
    """Upsert dim_inventory using product_id as natural key."""
    cols = [
        "inventory_sk", "product_id", "warehouse_location", "stock_qty",
        "restock_date", "supplier_price", "availability_flag", "snapshot_date", "load_timestamp"
    ]
    available_cols = [c for c in cols if c in df.columns]
    df_load = df[available_cols].copy()

    # Convert dates to string
    for date_col in ["restock_date", "snapshot_date"]:
        if date_col in df_load.columns:
            df_load[date_col] = df_load[date_col].astype(str).replace("NaT", None).replace("nan", None)

    existing = pd.read_sql("SELECT product_id FROM dim_inventory", conn)
    existing_ids = set(existing["product_id"].tolist())

    new_rows = df_load[~df_load["product_id"].isin(existing_ids)]
    update_rows = df_load[df_load["product_id"].isin(existing_ids)]

    if len(new_rows) > 0:
        new_rows.to_sql("dim_inventory", conn, if_exists="append", index=False)

    if len(update_rows) > 0:
        for _, row in update_rows.iterrows():
            cols_str = ", ".join(row.index)
            placeholders = ", ".join(["?"] * len(row))
            conn.execute(
                f"INSERT OR REPLACE INTO dim_inventory ({cols_str}) VALUES ({placeholders})",
                tuple(row.values)
            )
        conn.commit()

    inserted, updated = len(new_rows), len(update_rows)
    logger.info(f"dim_inventory: {inserted} inserted, {updated} updated")
    return inserted, updated


def load_fact_sales(conn: sqlite3.Connection, df: pd.DataFrame) -> int:
    """
    Incremental load for fact_sales.
    Only inserts rows whose sale_sk doesn't already exist.
    """
    cols = [
        "sale_sk", "invoice_no", "product_id", "product_sk_fk", "inventory_sk_fk",
        "customer_id", "quantity", "unit_price", "sales_amount", "order_date",
        "order_year", "order_month", "order_week", "order_day_of_week", "country",
        "category", "brand", "price_bucket", "warehouse_location", "availability_flag",
        "load_timestamp"
    ]
    available_cols = [c for c in cols if c in df.columns]
    df_load = df[available_cols].copy()

    # Convert datetime to string
    if "order_date" in df_load.columns:
        df_load["order_date"] = df_load["order_date"].astype(str)

    # Check existing sale_sks
    existing = pd.read_sql("SELECT sale_sk FROM fact_sales", conn)
    existing_sks = set(existing["sale_sk"].tolist())
    new_rows = df_load[~df_load["sale_sk"].isin(existing_sks)]

    if len(new_rows) > 0:
        new_rows.to_sql("fact_sales", conn, if_exists="append", index=False)
        conn.commit()

    logger.info(f"fact_sales: {len(new_rows)} new rows inserted (skipped {len(df_load) - len(new_rows)} existing)")
    return len(new_rows)


def load_error_table(conn: sqlite3.Connection, error_df: pd.DataFrame):
    """Load validation errors into pipeline_errors table."""
    if error_df.empty:
        return
    error_df["row_id"] = error_df["row_id"].astype(str)
    error_df.to_sql("pipeline_errors", conn, if_exists="append", index=False)
    conn.commit()
    logger.info(f"Loaded {len(error_df)} errors into pipeline_errors table")


def run_warehouse_load(
    validated: dict,
    config_path: str = "config/config.yaml",
    ddl_path: str = "src/warehouse/ddl.sql"
):
    """Main warehouse loading orchestrator."""
    config = load_config(config_path)
    db_path = config["warehouse"]["db_file"]

    conn = get_connection(db_path)
    create_schema(conn, ddl_path)

    # ── Load dim_products ──
    try:
        ins, upd = upsert_dim_products(conn, validated["dim_products"])
        log_pipeline_run(conn, "dim_products", "SUCCESS",
                         len(validated["dim_products"]), ins, upd)
    except Exception as e:
        logger.error(f"dim_products load failed: {e}")
        log_pipeline_run(conn, "dim_products", "FAILED", 0, 0, 0, str(e))
        raise

    # ── Load dim_inventory ──
    try:
        ins, upd = upsert_dim_inventory(conn, validated["dim_inventory"])
        log_pipeline_run(conn, "dim_inventory", "SUCCESS",
                         len(validated["dim_inventory"]), ins, upd)
    except Exception as e:
        logger.error(f"dim_inventory load failed: {e}")
        log_pipeline_run(conn, "dim_inventory", "FAILED", 0, 0, 0, str(e))
        raise

    # ── Load fact_sales ──
    try:
        inserted = load_fact_sales(conn, validated["fact_sales"])
        log_pipeline_run(conn, "fact_sales", "SUCCESS",
                         len(validated["fact_sales"]), inserted)
    except Exception as e:
        logger.error(f"fact_sales load failed: {e}")
        log_pipeline_run(conn, "fact_sales", "FAILED", 0, 0, 0, str(e))
        raise

    # ── Load errors ──
    if "error_table" in validated and not validated["error_table"].empty:
        load_error_table(conn, validated["error_table"])

    conn.close()
    logger.info(f"Warehouse load complete. DB: {db_path}")
    print(f"\n✅ Warehouse loaded successfully: {db_path}\n")
