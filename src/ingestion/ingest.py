"""
PART 1 — Data Ingestion Layer
Handles ingestion of CSV, JSON, and Parquet files into the staging zone.
Supports schema inference, encoding detection, and corrupt record handling.
"""

import os
import json
import logging
import hashlib
from datetime import datetime
from pathlib import Path

import pandas as pd
import yaml

logging.basicConfig(
    level=logging.INFO,
    format="%(asctime)s [%(levelname)s] %(name)s - %(message)s"
)
logger = logging.getLogger("Ingestion")


def load_config(config_path: str = "config/config.yaml") -> dict:
    with open(config_path, "r") as f:
        return yaml.safe_load(f)


def detect_encoding(file_path: str) -> str:
    """Detect file encoding using chardet if available, else default utf-8."""
    try:
        import chardet
        with open(file_path, "rb") as f:
            result = chardet.detect(f.read(50000))
        encoding = result.get("encoding", "utf-8") or "utf-8"
        logger.info(f"Detected encoding for {file_path}: {encoding}")
        return encoding
    except ImportError:
        logger.warning("chardet not installed. Defaulting to utf-8.")
        return "utf-8"


def compute_checksum(file_path: str) -> str:
    """Compute MD5 checksum for audit trail."""
    md5 = hashlib.md5()
    with open(file_path, "rb") as f:
        for chunk in iter(lambda: f.read(8192), b""):
            md5.update(chunk)
    return md5.hexdigest()


def ingest_csv(file_path: str, staging_dir: str) -> pd.DataFrame:
    """Ingest a CSV file with encoding detection and corrupt record handling."""
    logger.info(f"Ingesting CSV: {file_path}")
    encoding = detect_encoding(file_path)

    # Try reading; on failure try alternative encodings
    for enc in [encoding, "utf-8", "latin-1", "cp1252"]:
        try:
            df = pd.read_csv(
                file_path,
                encoding=enc,
                on_bad_lines="warn",   # Skip corrupt rows, warn instead of fail
                dtype=str              # Read everything as string first (schema inferred later)
            )
            logger.info(f"Successfully read CSV with encoding={enc}, rows={len(df)}")
            break
        except Exception as e:
            logger.warning(f"Failed with encoding {enc}: {e}")
            df = None

    if df is None or df.empty:
        raise ValueError(f"Could not read CSV file: {file_path}")

    return df


def ingest_json(file_path: str, staging_dir: str) -> pd.DataFrame:
    """Ingest a JSON file (array or newline-delimited)."""
    logger.info(f"Ingesting JSON: {file_path}")
    try:
        with open(file_path, "r", encoding="utf-8") as f:
            content = f.read().strip()

        if content.startswith("["):
            # JSON array
            data = json.loads(content)
            df = pd.DataFrame(data)
        else:
            # Newline-delimited JSON (NDJSON)
            df = pd.read_json(file_path, lines=True)

        logger.info(f"Successfully read JSON, rows={len(df)}")
        return df.astype(str).replace("None", pd.NA).replace("nan", pd.NA)

    except Exception as e:
        logger.error(f"JSON ingestion failed: {e}")
        raise


def ingest_parquet(file_path: str, staging_dir: str) -> pd.DataFrame:
    """Ingest a Parquet file."""
    logger.info(f"Ingesting Parquet: {file_path}")
    try:
        df = pd.read_parquet(file_path)
        logger.info(f"Successfully read Parquet, rows={len(df)}")
        return df.astype(str)
    except Exception as e:
        logger.error(f"Parquet ingestion failed: {e}")
        raise


def save_to_staging(df: pd.DataFrame, source_name: str, staging_dir: str) -> str:
    """Save ingested DataFrame to the staging zone as CSV (Parquet requires pyarrow)."""
    os.makedirs(staging_dir, exist_ok=True)
    timestamp = datetime.now().strftime("%Y%m%d_%H%M%S")
    out_path = os.path.join(staging_dir, f"{source_name}_{timestamp}.csv")
    df.to_csv(out_path, index=False)
    logger.info(f"Saved staging file: {out_path} ({len(df)} rows)")
    return out_path


def write_ingestion_manifest(manifest: dict, logs_dir: str):
    """Write ingestion audit manifest to logs."""
    os.makedirs(logs_dir, exist_ok=True)
    manifest_path = os.path.join(
        logs_dir,
        f"ingestion_manifest_{datetime.now().strftime('%Y%m%d_%H%M%S')}.json"
    )
    with open(manifest_path, "w") as f:
        json.dump(manifest, f, indent=2, default=str)
    logger.info(f"Manifest written: {manifest_path}")


def run_ingestion(config_path: str = "config/config.yaml"):
    """Main ingestion orchestrator — runs all three sources."""
    config = load_config(config_path)
    raw_dir = config["paths"]["raw_data"]
    staging_dir = config["paths"]["staging"]
    logs_dir = config["paths"]["logs"]

    ingested = {}
    manifest = {
        "pipeline_run": datetime.now().isoformat(),
        "sources": []
    }

    ingestor_map = {
        "csv": ingest_csv,
        "json": ingest_json,
        "parquet": ingest_parquet,
    }

    for source_name, source_cfg in config["sources"].items():
        file_path = os.path.join(raw_dir, source_cfg["file"])
        fmt = source_cfg["format"]

        if not os.path.exists(file_path):
            logger.error(f"Source file not found: {file_path}")
            continue

        checksum = compute_checksum(file_path)
        file_size = os.path.getsize(file_path)

        try:
            ingestor = ingestor_map.get(fmt)
            if not ingestor:
                raise ValueError(f"Unsupported format: {fmt}")

            df = ingestor(file_path, staging_dir)
            staging_path = save_to_staging(df, source_name, staging_dir)

            ingested[source_name] = df
            manifest["sources"].append({
                "source": source_name,
                "file": file_path,
                "format": fmt,
                "checksum_md5": checksum,
                "file_size_bytes": file_size,
                "rows_ingested": len(df),
                "columns": list(df.columns),
                "staging_path": staging_path,
                "status": "SUCCESS",
            })

        except Exception as e:
            logger.error(f"Ingestion failed for {source_name}: {e}")
            manifest["sources"].append({
                "source": source_name,
                "file": file_path,
                "status": "FAILED",
                "error": str(e),
            })

    write_ingestion_manifest(manifest, logs_dir)
    logger.info(f"Ingestion complete. {len(ingested)}/{len(config['sources'])} sources loaded.")
    return ingested


if __name__ == "__main__":
    run_ingestion()
