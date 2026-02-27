"""
PART 2 — Transformation Layer
Cleans, standardizes, enriches, and joins datasets into analytics-ready curated tables.
Uses Pandas (suitable for exp <= 2 years; swap with PySpark for large-scale).
"""

import os
import logging
from datetime import datetime
from pathlib import Path

import pandas as pd
import numpy as np
import yaml

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s"
)
logger = logging.getLogger("Transformation")


def load_config(config_path: str = "config/config.yaml") -> dict:
    with open(config_path, "r") as f:
        return yaml.safe_load(f)


def load_latest_staging(source_name: str, staging_dir: str) -> pd.DataFrame:
    """Load the most recently staged CSV file for a given source."""
    files = sorted(Path(staging_dir).glob(f"{source_name}_*.csv"), reverse=True)
    if not files:
        raise FileNotFoundError(f"No staged files found for: {source_name}")
    path = str(files[0])
    logger.info(f"Loading staged file: {path}")
    return pd.read_csv(path, dtype=str)


# ─────────────────────────────────────────────
# CLEANING HELPERS
# ─────────────────────────────────────────────

def clean_products(df: pd.DataFrame) -> pd.DataFrame:
    logger.info("Cleaning products dataset...")
    df = df.copy()

    # Type casting
    df["price"] = pd.to_numeric(df["price"], errors="coerce")
    df["discount"] = pd.to_numeric(df["discount"], errors="coerce")
    df["rating"] = pd.to_numeric(df["rating"], errors="coerce")
    df["review_count"] = pd.to_numeric(df["review_count"], errors="coerce")

    # Null handling — fill numeric nulls with sensible defaults
    df["discount"] = df["discount"].fillna(0)
    df["rating"] = df["rating"].fillna(df["rating"].median())
    df["review_count"] = df["review_count"].fillna(0)
    df["description"] = df["description"].fillna("No description available")

    # Standardize strings
    df["product_name"] = df["product_name"].str.strip()
    df["category"] = df["category"].str.strip().str.title()
    df["brand"] = df["brand"].str.strip().str.title()

    # Deduplication — keep first occurrence of each product_id
    before = len(df)
    df = df.drop_duplicates(subset=["product_id"], keep="first")
    logger.info(f"Deduplication: removed {before - len(df)} duplicate product rows")

    return df


def clean_transactions(df: pd.DataFrame) -> pd.DataFrame:
    logger.info("Cleaning transactions dataset...")
    df = df.copy()
    df.columns = df.columns.str.strip()

    # Rename to snake_case
    df.rename(columns={
        "InvoiceNo": "invoice_no",
        "StockCode": "product_id",
        "Description": "product_name_txn",
        "Quantity": "quantity",
        "InvoiceDate": "order_date",
        "UnitPrice": "unit_price",
        "CustomerID": "customer_id",
        "Country": "country"
    }, inplace=True)

    # Type casting
    df["quantity"] = pd.to_numeric(df["quantity"], errors="coerce")
    df["unit_price"] = pd.to_numeric(df["unit_price"], errors="coerce")
    df["customer_id"] = pd.to_numeric(df["customer_id"], errors="coerce")
    df["order_date"] = pd.to_datetime(df["order_date"], errors="coerce")

    # Null fill
    df["country"] = df["country"].fillna("Unknown")
    df["customer_id"] = df["customer_id"].fillna(-1).astype(int)

    # Deduplication
    before = len(df)
    df = df.drop_duplicates()
    logger.info(f"Deduplication: removed {before - len(df)} duplicate transaction rows")

    return df


def clean_inventory(df: pd.DataFrame) -> pd.DataFrame:
    logger.info("Cleaning inventory dataset...")
    df = df.copy()

    df["stock_qty"] = pd.to_numeric(df["stock_qty"], errors="coerce")
    df["supplier_price"] = pd.to_numeric(df["supplier_price"], errors="coerce")
    df["restock_date"] = pd.to_datetime(df["restock_date"], errors="coerce")

    # Fix invalid negatives
    df.loc[df["stock_qty"] < 0, "stock_qty"] = 0
    df["warehouse_location"] = df["warehouse_location"].str.strip()

    # Deduplication
    before = len(df)
    df = df.drop_duplicates(subset=["product_id"], keep="first")
    logger.info(f"Deduplication: removed {before - len(df)} duplicate inventory rows")

    return df


# ─────────────────────────────────────────────
# FEATURE ENGINEERING
# ─────────────────────────────────────────────

def add_product_features(df: pd.DataFrame) -> pd.DataFrame:
    logger.info("Engineering product features...")
    df = df.copy()

    # Discount percentage (already in source, but ensure it's a fraction)
    df["discount_pct"] = df["discount"].clip(0, 100)

    # Discounted price
    df["discounted_price"] = (df["price"] * (1 - df["discount_pct"] / 100)).round(2)

    # Price buckets
    df["price_bucket"] = pd.cut(
        df["price"],
        bins=[0, 1000, 5000, 15000, 50000, float("inf")],
        labels=["Budget (<1K)", "Economy (1K-5K)", "Mid-Range (5K-15K)", "Premium (15K-50K)", "Luxury (50K+)"],
        right=False
    ).astype(str)

    # Rating tier
    df["rating_tier"] = pd.cut(
        df["rating"],
        bins=[0, 3.0, 3.5, 4.0, 4.5, 5.01],
        labels=["Poor", "Below Avg", "Average", "Good", "Excellent"]
    ).astype(str)

    return df


def add_inventory_features(df_inv: pd.DataFrame, config: dict) -> pd.DataFrame:
    logger.info("Engineering inventory features...")
    df = df_inv.copy()
    threshold = config["validation"]["stockout_threshold"]

    # Availability flag
    df["availability_flag"] = df["stock_qty"].apply(
        lambda x: "Out of Stock" if x == 0 else ("Low Stock" if x <= threshold else "In Stock")
    )

    # Margin indicator (requires product price — added after join)
    return df


def add_sales_features(df_txn: pd.DataFrame) -> pd.DataFrame:
    logger.info("Engineering transaction features...")
    df = df_txn.copy()

    # Sales amount
    df["sales_amount"] = (df["quantity"] * df["unit_price"]).round(2)

    # Date parts
    df["order_year"] = df["order_date"].dt.year
    df["order_month"] = df["order_date"].dt.month
    df["order_week"] = df["order_date"].dt.isocalendar().week.astype(int)
    df["order_day_of_week"] = df["order_date"].dt.day_name()

    return df


# ─────────────────────────────────────────────
# SURROGATE KEY HELPER
# ─────────────────────────────────────────────

def add_surrogate_key(df: pd.DataFrame, prefix: str, col_name: str = "surrogate_key") -> pd.DataFrame:
    df = df.reset_index(drop=True)
    df.insert(0, col_name, [f"{prefix}_{i+1:05d}" for i in range(len(df))])
    return df


# ─────────────────────────────────────────────
# CURATED TABLE BUILDERS
# ─────────────────────────────────────────────

def build_dim_products(df_products: pd.DataFrame) -> pd.DataFrame:
    """Product dimension table with SCD columns."""
    df = add_product_features(df_products)
    df = add_surrogate_key(df, "PROD", "product_sk")
    df["load_timestamp"] = datetime.now().isoformat()
    df["is_active"] = True
    logger.info(f"dim_products built: {len(df)} rows")
    return df


def build_dim_inventory(df_inventory: pd.DataFrame, config: dict) -> pd.DataFrame:
    """Inventory dimension / snapshot table."""
    df = add_inventory_features(df_inventory, config)
    df = add_surrogate_key(df, "INV", "inventory_sk")
    df["snapshot_date"] = datetime.now().date().isoformat()
    df["load_timestamp"] = datetime.now().isoformat()
    logger.info(f"dim_inventory built: {len(df)} rows")
    return df


def build_fact_sales(df_txn: pd.DataFrame, df_products: pd.DataFrame, df_inventory: pd.DataFrame) -> pd.DataFrame:
    """
    Sales fact table = transactions enriched with product & inventory keys.
    Joins:
      - Transactions × Products (product_id)
      - Transactions × Inventory (product_id)
    """
    logger.info("Building fact_sales...")
    df = add_sales_features(df_txn)

    # Join with product dim
    prod_keys = df_products[["product_id", "product_sk", "category", "brand", "price_bucket"]].rename(
        columns={"product_sk": "product_sk_fk"}
    )
    df = df.merge(prod_keys, on="product_id", how="left")

    # Join with inventory dim
    inv_keys = df_inventory[["product_id", "inventory_sk", "warehouse_location", "availability_flag"]].rename(
        columns={"inventory_sk": "inventory_sk_fk"}
    )
    df = df.merge(inv_keys, on="product_id", how="left")

    df = add_surrogate_key(df, "SALE", "sale_sk")
    df["load_timestamp"] = datetime.now().isoformat()
    logger.info(f"fact_sales built: {len(df)} rows")
    return df


# ─────────────────────────────────────────────
# SAVE CURATED OUTPUTS
# ─────────────────────────────────────────────

def save_curated(df: pd.DataFrame, name: str, curated_dir: str):
    os.makedirs(curated_dir, exist_ok=True)
    # parquet omitted (no pyarrow); CSV used below
    path = os.path.join(curated_dir, f"{name}.csv")
    logger.info(f"Saved curated table: {path}")
    # Also save CSV for easy inspection
    csv_path = os.path.join(curated_dir, f"{name}.csv")
    df.to_csv(csv_path, index=False)
    return path


def run_transformation(
    raw_dataframes: dict = None,
    config_path: str = "config/config.yaml"
) -> dict:
    """
    Main transformation orchestrator.
    raw_dataframes: dict from ingestion layer (optional — can reload from staging).
    """
    config = load_config(config_path)
    staging_dir = config["paths"]["staging"]
    curated_dir = config["paths"]["curated"]

    # Load from staging if not passed directly
    if raw_dataframes is None:
        raw_dataframes = {
            name: load_latest_staging(name, staging_dir)
            for name in config["sources"].keys()
        }

    # Clean each source
    df_products_clean = clean_products(raw_dataframes["products"])
    df_txn_clean = clean_transactions(raw_dataframes["transactions"])
    df_inv_clean = clean_inventory(raw_dataframes["inventory"])

    # Build curated tables
    dim_products = build_dim_products(df_products_clean)
    dim_inventory = build_dim_inventory(df_inv_clean, config)
    fact_sales = build_fact_sales(df_txn_clean, dim_products, dim_inventory)

    # Save
    save_curated(dim_products, "dim_products", curated_dir)
    save_curated(dim_inventory, "dim_inventory", curated_dir)
    save_curated(fact_sales, "fact_sales", curated_dir)

    logger.info("Transformation complete.")
    return {
        "dim_products": dim_products,
        "dim_inventory": dim_inventory,
        "fact_sales": fact_sales,
        "_clean": {
            "products": df_products_clean,
            "transactions": df_txn_clean,
            "inventory": df_inv_clean,
        }
    }


if __name__ == "__main__":
    run_transformation()
