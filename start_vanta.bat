@echo off
chcp 65001 >nul
cd /d "%~dp0"
echo ==========================================
echo   Vanta A-Share Terminal - Local Launcher
echo ==========================================
echo Working directory: %CD%
echo.

set "PY_CMD="
python --version >nul 2>nul
if %errorlevel% equ 0 set "PY_CMD=python"
if "%PY_CMD%"=="" (
    py -3 --version >nul 2>nul
    if %errorlevel% equ 0 set "PY_CMD=py -3"
)

if "%PY_CMD%"=="" (
    echo [Error] Python 3.10+ is not installed yet.
    pause
    exit /b 1
)

if not exist ".venv\Scripts\python.exe" (
    echo [1/3] Creating virtual environment .venv ...
    %PY_CMD% -m venv .venv
    if errorlevel 1 goto :fail
)

".venv\Scripts\python.exe" -c "import fastapi, uvicorn, httpx, akshare, pandas" >nul 2>nul
if %errorlevel% equ 0 goto :skip_pip

echo [2/3] Installing requirements, showing live progress...
".venv\Scripts\python.exe" -m pip install --prefer-binary -r requirements.txt
if errorlevel 1 goto :fail
goto :start_server

:skip_pip
echo [2/3] Dependencies already installed, skipping pip.

:start_server
echo.
echo [3/3] Starting Vanta server on port 8000...
echo PC Browser: localhost:8000
echo Android Phone: enter 192.168.x.x:8000 in Vanta Settings:
for /f "tokens=2 delims=:" %%a in ('ipconfig ^| findstr /i "IPv4"') do echo   %%a:8000
echo.
".venv\Scripts\python.exe" -m uvicorn backend.main:app --host 0.0.0.0 --port 8000
goto :end

:fail
echo.
echo [Error] Startup failed. Please check the error message above.

:end
pause
