@echo off
setlocal
cd /d "%~dp0"
if not exist .build-venv\Scripts\python.exe py -3 -m venv .build-venv
call .build-venv\Scripts\python.exe -m pip install --upgrade pip
call .build-venv\Scripts\python.exe -m pip install -r requirements.txt pyinstaller
call .build-venv\Scripts\python.exe -m PyInstaller --noconfirm --clean --windowed --name BrokerExplorer --onedir --add-data "plugins;plugins" --add-data "portable.mode;." app.py
if errorlevel 1 exit /b 1
copy /y portable.mode dist\BrokerExplorer\portable.mode >nul
if not exist dist\BrokerExplorer\plugins mkdir dist\BrokerExplorer\plugins
xcopy /e /i /y plugins dist\BrokerExplorer\plugins >nul
if not exist dist\BrokerExplorer\data mkdir dist\BrokerExplorer\data
echo Build complete: dist\BrokerExplorer\BrokerExplorer.exe
endlocal
