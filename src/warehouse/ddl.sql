-- ============================================================
-- PART 4 — ELT Warehouse Loading: DDL Scripts
-- Warehouse: SQLite (local simulation)
-- ============================================================

-- ────────────────────────────────────────────
-- DIMENSION TABLE: dim_products
-- ────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS dim_products (
    product_sk          TEXT PRIMARY KEY,         -- Surrogate key
    product_id          TEXT NOT NULL UNIQUE,     -- Natural key
    product_name        TEXT,
    category            TEXT,
    brand               TEXT,
    price               REAL,
    discount_pct        REAL DEFAULT 0,
    discounted_price    REAL,
    rating              REAL,
    review_count        INTEGER DEFAULT 0,
    description         TEXT,
    price_bucket        TEXT,
    rating_tier         TEXT,
    is_active           INTEGER DEFAULT 1,        -- SCD Type 1 flag
    load_timestamp      TEXT,
    updated_at          TEXT
);

CREATE INDEX IF NOT EXISTS idx_dim_products_category ON dim_products(category);
CREATE INDEX IF NOT EXISTS idx_dim_products_brand    ON dim_products(brand);
CREATE INDEX IF NOT EXISTS idx_dim_products_price    ON dim_products(price);


-- ────────────────────────────────────────────
-- DIMENSION TABLE: dim_inventory
-- ────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS dim_inventory (
    inventory_sk        TEXT PRIMARY KEY,         -- Surrogate key
    product_id          TEXT NOT NULL,
    warehouse_location  TEXT,
    stock_qty           INTEGER DEFAULT 0,
    restock_date        TEXT,
    supplier_price      REAL,
    availability_flag   TEXT,                     -- 'In Stock' | 'Low Stock' | 'Out of Stock'
    snapshot_date       TEXT,
    load_timestamp      TEXT,

    FOREIGN KEY (product_id) REFERENCES dim_products(product_id)
);

CREATE INDEX IF NOT EXISTS idx_dim_inventory_product    ON dim_inventory(product_id);
CREATE INDEX IF NOT EXISTS idx_dim_inventory_location   ON dim_inventory(warehouse_location);
CREATE INDEX IF NOT EXISTS idx_dim_inventory_avail      ON dim_inventory(availability_flag);


-- ────────────────────────────────────────────
-- FACT TABLE: fact_sales
-- ────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS fact_sales (
    sale_sk             TEXT PRIMARY KEY,         -- Surrogate key
    invoice_no          TEXT,
    product_id          TEXT,
    product_sk_fk       TEXT,                     -- FK to dim_products
    inventory_sk_fk     TEXT,                     -- FK to dim_inventory
    customer_id         INTEGER,
    quantity            REAL,
    unit_price          REAL,
    sales_amount        REAL,
    order_date          TEXT,
    order_year          INTEGER,
    order_month         INTEGER,
    order_week          INTEGER,
    order_day_of_week   TEXT,
    country             TEXT,
    category            TEXT,
    brand               TEXT,
    price_bucket        TEXT,
    warehouse_location  TEXT,
    availability_flag   TEXT,
    load_timestamp      TEXT,

    FOREIGN KEY (product_sk_fk)   REFERENCES dim_products(product_sk),
    FOREIGN KEY (inventory_sk_fk) REFERENCES dim_inventory(inventory_sk)
);

CREATE INDEX IF NOT EXISTS idx_fact_sales_product    ON fact_sales(product_id);
CREATE INDEX IF NOT EXISTS idx_fact_sales_date       ON fact_sales(order_date);
CREATE INDEX IF NOT EXISTS idx_fact_sales_customer   ON fact_sales(customer_id);
CREATE INDEX IF NOT EXISTS idx_fact_sales_category   ON fact_sales(category);
CREATE INDEX IF NOT EXISTS idx_fact_sales_month      ON fact_sales(order_year, order_month);


-- ────────────────────────────────────────────
-- ERROR / AUDIT TABLE: pipeline_errors
-- ────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS pipeline_errors (
    error_id        INTEGER PRIMARY KEY AUTOINCREMENT,
    source_file     TEXT,
    row_id          TEXT,
    error_type      TEXT,
    error_reason    TEXT,
    timestamp       TEXT
);

-- ────────────────────────────────────────────
-- PIPELINE RUN LOG TABLE
-- ────────────────────────────────────────────
CREATE TABLE IF NOT EXISTS pipeline_run_log (
    run_id          INTEGER PRIMARY KEY AUTOINCREMENT,
    run_timestamp   TEXT,
    stage           TEXT,
    status          TEXT,
    rows_processed  INTEGER,
    rows_inserted   INTEGER,
    rows_updated    INTEGER,
    notes           TEXT
);
