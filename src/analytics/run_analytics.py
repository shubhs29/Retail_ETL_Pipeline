"""
PART 5 — SQL Analytics Runner
Runs all analytics queries against the SQLite warehouse and prints results.
"""

import sqlite3
import os
import yaml
import pandas as pd

pd.set_option("display.max_columns", 15)
pd.set_option("display.width", 160)
pd.set_option("display.float_format", "{:,.2f}".format)


def load_config(config_path: str = "config/config.yaml") -> dict:
    with open(config_path, "r") as f:
        return yaml.safe_load(f)


QUERIES = {
    "Top 10 Products by Revenue": """
        SELECT fs.product_id, dp.product_name, dp.category, dp.brand,
               COUNT(DISTINCT fs.invoice_no) AS total_orders,
               SUM(fs.quantity) AS total_units_sold,
               ROUND(SUM(fs.sales_amount), 2) AS total_revenue
        FROM fact_sales fs
        JOIN dim_products dp ON fs.product_sk_fk = dp.product_sk
        GROUP BY fs.product_id, dp.product_name, dp.category, dp.brand
        ORDER BY total_revenue DESC LIMIT 10
    """,
    "Revenue by Category": """
        WITH cat_rev AS (
            SELECT dp.category,
                   ROUND(SUM(fs.sales_amount), 2) AS revenue,
                   SUM(fs.quantity) AS units_sold
            FROM fact_sales fs
            JOIN dim_products dp ON fs.product_sk_fk = dp.product_sk
            GROUP BY dp.category
        ),
        total AS (SELECT SUM(revenue) AS grand_total FROM cat_rev)
        SELECT cat_rev.category, cat_rev.revenue, cat_rev.units_sold,
               ROUND(100.0 * cat_rev.revenue / total.grand_total, 2) AS revenue_pct
        FROM cat_rev, total
        ORDER BY revenue DESC
    """,
    "Monthly Revenue Trend": """
        SELECT order_year, order_month,
               COUNT(DISTINCT invoice_no) AS orders,
               ROUND(SUM(sales_amount), 2) AS revenue
        FROM fact_sales
        GROUP BY order_year, order_month
        ORDER BY order_year, order_month
    """,
    "Stockout Risk Products": """
        SELECT dp.product_id, dp.product_name, dp.category,
               di.stock_qty, di.availability_flag, di.warehouse_location,
               COALESCE(SUM(fs.quantity), 0) AS units_sold
        FROM dim_inventory di
        JOIN dim_products dp ON di.product_id = dp.product_id
        LEFT JOIN fact_sales fs ON fs.product_id = di.product_id
        WHERE di.availability_flag IN ('Out of Stock', 'Low Stock') OR di.stock_qty < 30
        GROUP BY dp.product_id, dp.product_name, dp.category,
                 di.stock_qty, di.availability_flag, di.warehouse_location
        ORDER BY di.stock_qty ASC
    """,
    "High Discount Low Margin Items": """
        SELECT dp.product_id, dp.product_name, dp.category, dp.brand,
               dp.price AS mrp, dp.discount_pct,
               dp.discounted_price,
               di.supplier_price,
               ROUND(dp.discounted_price - di.supplier_price, 2) AS gross_margin,
               ROUND(100.0 * (dp.discounted_price - di.supplier_price)
                     / NULLIF(dp.discounted_price, 0), 2) AS margin_pct
        FROM dim_products dp
        JOIN dim_inventory di ON dp.product_id = di.product_id
        WHERE dp.discount_pct >= 20
        ORDER BY margin_pct ASC
    """,
    "Data Quality Error Summary": """
        SELECT error_type, source_file, COUNT(*) AS error_count
        FROM pipeline_errors
        GROUP BY error_type, source_file
        ORDER BY error_count DESC
    """,
}


def run_analytics(config_path: str = "config/config.yaml"):
    config = load_config(config_path)
    db_path = config["warehouse"]["db_file"]

    if not os.path.exists(db_path):
        print(f"❌ Warehouse DB not found: {db_path}")
        print("   Please run the full pipeline first: python run_pipeline.py")
        return

    conn = sqlite3.connect(db_path)

    print("\n" + "="*70)
    print("          RETAIL PRODUCT DATA ANALYTICS — SQL LAYER")
    print("="*70)

    for title, query in QUERIES.items():
        print(f"\n{'─'*70}")
        print(f"  📊 {title}")
        print(f"{'─'*70}")
        try:
            df = pd.read_sql(query, conn)
            if df.empty:
                print("  (No results)")
            else:
                print(df.to_string(index=False))
        except Exception as e:
            print(f"  ❌ Query failed: {e}")

    conn.close()
    print("\n" + "="*70 + "\n")


if __name__ == "__main__":
    run_analytics()
