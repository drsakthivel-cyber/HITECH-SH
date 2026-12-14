@echo off
setlocal EnableDelayedExpansion
cd /d "%~dp0"

set "APP_PORT=5000"
if not "%PORT%"=="" set "APP_PORT=%PORT%"

:: Automatically configure Windows Firewall the first time on any PC
netsh advfirewall firewall show rule name="HIT Attendance Server (TCP-In %APP_PORT%)" >nul 2>&1
if %errorlevel% neq 0 (
    echo Configuring Windows Firewall for LAN access ^(Port %APP_PORT%^)...
    powershell -NoProfile -ExecutionPolicy Bypass -Command "Start-Process -FilePath '%~dp0fix_network_access.bat' -ArgumentList '--auto','%APP_PORT%' -WorkingDirectory '%~dp0' -Verb RunAs -Wait" >nul 2>&1
    netsh advfirewall firewall show rule name="HIT Attendance Server (TCP-In %APP_PORT%)" >nul 2>&1
    if !errorlevel! neq 0 (
        echo.
        echo [WARNING] Windows Firewall rule for Port %APP_PORT% could not be added automatically.
        echo           Other PCs on the same network may NOT be able to connect.
        echo           Fix: Right-click fix_network_access.bat -^> Run as administrator.
        echo.
    )
)

echo ======================================================
echo   HIT Attendance and Marks System - Starting...
echo ======================================================
if "%DATABASE_URL%"=="" (
  echo   Database    : Local SQLite ^(local_data.db^)
) else (
  echo   Database    : PostgreSQL ^(DATABASE_URL^)
)
echo.
echo   On this computer, open : http://localhost:%APP_PORT%
echo   On other LAN computers : ^(see exact LAN URL printed below^)
echo.
echo   Admin login : admin / admin123
echo   Staff login : staff1 / staff123
echo ======================================================

:: Use .venv only if it is valid on THIS machine and has Flask installed;
:: otherwise fall back to system Python (fixes .venv copied from another PC)
set "PY_CMD=python"
if exist ".venv\Scripts\python.exe" (
  ".venv\Scripts\python.exe" -c "import flask" >nul 2>&1
  if !errorlevel! equ 0 (
    set "PY_CMD=.venv\Scripts\python.exe"
  ) else (
    echo [Note] .venv belongs to another PC or is missing Flask; using system Python instead.
  )
)

"%PY_CMD%" server.py
pause
