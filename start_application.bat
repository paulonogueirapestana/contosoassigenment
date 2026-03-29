@echo off
title Contoso PoC - Ingestion Framework
echo ============================================================
echo   Contoso PoC - Metadata-Driven Ingestion Framework
echo ============================================================
echo.

:: Set required environment variables
set JAVA_HOME=C:\Program Files\Microsoft\jdk-17.0.18.8-hotspot
set HADOOP_HOME=C:\hadoop
set PATH=%JAVA_HOME%\bin;%HADOOP_HOME%\bin;%PATH%

:: Check Java
java -version >nul 2>&1
if errorlevel 1 (
    echo ERROR: Java not found. Install OpenJDK 17 and update JAVA_HOME in this file.
    pause
    exit /b 1
)

:: Check Python
python --version >nul 2>&1
if errorlevel 1 (
    echo ERROR: Python not found. Install Python 3.10+ and add to PATH.
    pause
    exit /b 1
)

:: Navigate to project folder
cd /d %~dp0

:: Install dependencies if needed
if not exist "src\.deps_installed" (
    echo Installing Python dependencies...
    pip install flask pandas deltalake pyarrow pyspark delta-spark
    echo. > src\.deps_installed
)

echo.
echo Starting server (Spark initialization takes ~20 seconds)...
echo Once you see "Ready!", open http://localhost:5000 in your browser.
echo.
echo Press Ctrl+C to stop the server.
echo ============================================================
echo.

python src\app.py

pause
