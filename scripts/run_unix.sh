#!/bin/bash
echo "============================================================"
echo " PySpark Optimization Project - macOS/Linux Setup"
echo "============================================================"

echo ""
echo "[1/3] Creating virtual environment..."
python3 -m venv venv

echo "[2/3] Activating venv and installing dependencies..."
source venv/bin/activate
pip install -r requirements.txt

echo ""
echo "[3/3] Running the project..."
python src/pipeline.py
