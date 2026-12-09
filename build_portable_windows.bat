@echo off
setlocal
cd /d "%~dp0"
if not exist .build-venv\Scripts\python.exe py -3.12 -m venv .build-venv
call .build-venv\Scripts\python.exe -m pip install --upgrade pip
call .build-venv\Scripts\python.exe -m pip install -r requirements.txt -r requirements-build.txt
if errorlevel 1 exit /b 1
if not exist build mkdir build
if not exist dist mkdir dist
call .build-venv\Scripts\python.exe -m PyInstaller --noconfirm --clean --onefile --windowed --name broker_explorer --distpath dist --workpath build\gui --specpath build app.py
if errorlevel 1 exit /b 1
call .build-venv\Scripts\python.exe -m PyInstaller --noconfirm --clean --onefile --console --name broker_explorer_cli --distpath dist --workpath build\cli --specpath build broker_explorer_cli.py
if errorlevel 1 exit /b 1
copy /y portable.mode dist\portable.mode >nul
if not exist dist\plugins mkdir dist\plugins
xcopy /e /i /y plugins dist\plugins >nul
if not exist dist\data mkdir dist\data
echo Build complete:
echo   dist\broker_explorer.exe  -logenable
echo   dist\broker_explorer_cli.exe -logenable profiles
endlocal
