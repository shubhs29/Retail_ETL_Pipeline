"""
Main ELT Pipeline Orchestrator
Runs all 5 stages in sequence:
  1. Ingestion
  2. Transformation
  3. Validation
  4. Warehouse Load
  5. Analytics
"""

import sys
import os
import time
import logging
from datetime import datetime

os.makedirs("logs", exist_ok=True)

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s",
    handlers=[
        logging.StreamHandler(sys.stdout),
        logging.FileHandler(f"logs/pipeline_{datetime.now().strftime('%Y%m%d_%H%M%S')}.log")
    ]
)

logger = logging.getLogger("Pipeline")


def print_banner(text: str):
    width = 60
    print("\n" + "="*width)
    print(f"  {text}")
    print("="*width)


def run_stage(name: str, fn, *args, **kwargs):
    print_banner(f"STAGE: {name}")
    start = time.time()
    try:
        result = fn(*args, **kwargs)
        elapsed = time.time() - start
        print(f"\n✅ {name} completed in {elapsed:.2f}s\n")
        return result
    except Exception as e:
        logger.error(f"{name} FAILED: {e}", exc_info=True)
        print(f"\n❌ {name} FAILED: {e}\n")
        raise


def main():
    print("\n" + "█"*60)
    print("   RETAIL PRODUCT DATA ELT PIPELINE")
    print(f"   Started at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("█"*60)

    # ── Stage 1: Ingestion ──
    from src.ingestion.ingest import run_ingestion
    raw_data = run_stage("Data Ingestion", run_ingestion)

    # ── Stage 2: Transformation ──
    from src.transformation.transform import run_transformation
    curated = run_stage("Transformation", run_transformation, raw_data)

    # ── Stage 3: Validation ──
    from src.validation.validate import run_validation
    validated = run_stage("Data Quality Validation", run_validation, curated, curated["_clean"])

    # ── Stage 4: Warehouse Load ──
    from src.warehouse.load import run_warehouse_load
    run_stage("Warehouse Loading", run_warehouse_load, validated)

    # ── Stage 5: Analytics ──
    from src.analytics.run_analytics import run_analytics
    run_stage("SQL Analytics", run_analytics)

    print("\n" + "█"*60)
    print("   ✅ FULL PIPELINE COMPLETED SUCCESSFULLY")
    print(f"   Finished at: {datetime.now().strftime('%Y-%m-%d %H:%M:%S')}")
    print("█"*60 + "\n")


if __name__ == "__main__":
    main()
