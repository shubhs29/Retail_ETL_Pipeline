#!/bin/bash
# ============================================================
# Setup Script — Retail ELT Pipeline
# Run: chmod +x setup.sh && ./setup.sh
# ============================================================

set -e

echo ""
echo "=============================================="
echo "   Retail ELT Pipeline — Environment Setup"
echo "=============================================="
echo ""

# Check Python version
PYTHON_VERSION=$(python3 --version 2>&1 | awk '{print $2}')
echo "✅ Python: $PYTHON_VERSION"

# Create virtual environment
if [ ! -d "venv" ]; then
    echo "Creating virtual environment..."
    python3 -m venv venv
fi

# Activate venv
source venv/bin/activate
echo "✅ Virtual environment activated"

# Upgrade pip
pip install --upgrade pip --quiet

# Install dependencies
echo "Installing dependencies..."
pip install -r requirements.txt --quiet
echo "✅ Dependencies installed"

# Create directory structure
mkdir -p data/{raw,staging,curated,errors,warehouse}
mkdir -p logs
mkdir -p src/{ingestion,transformation,validation,warehouse,analytics}

# Create __init__.py files for imports
touch src/__init__.py
touch src/ingestion/__init__.py
touch src/transformation/__init__.py
touch src/validation/__init__.py
touch src/warehouse/__init__.py
touch src/analytics/__init__.py

echo "✅ Directory structure ready"

# Check if user data files exist
echo ""
echo "----------------------------------------------"
echo "  Checking data files in data/raw/"
echo "----------------------------------------------"
for f in flipkart.csv online_retail.csv inventory.json; do
    if [ -f "data/raw/$f" ]; then
        echo "  ✅ Found: data/raw/$f"
    else
        echo "  ⚠️  Not found: data/raw/$f (sample data will be used)"
    fi
done
echo ""

echo "=============================================="
echo "  Setup complete! Run the pipeline with:"
echo "  source venv/bin/activate"
echo "  python run_pipeline.py"
echo ""
echo "  To run analytics only:"
echo "  python -m src.analytics.run_analytics"
echo "=============================================="
echo ""
