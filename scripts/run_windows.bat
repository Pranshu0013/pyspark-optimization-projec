@echo off
echo ============================================================
echo  PySpark Optimization Project - Windows Setup
echo ============================================================

echo.
echo [1/3] Creating virtual environment...
python -m venv venv
if errorlevel 1 (
    echo ERROR: Python not found. Install from https://python.org
    pause
    exit /b 1
)

echo [2/3] Activating venv and installing dependencies...
call venv\Scripts\activate
pip install -r requirements.txt

echo.
echo [3/3] Running the project...
python src\pipeline.py

pause
