 python -m pip install pyinstaller
@REM  pyinstaller --onefile --noconsole --clean --name="broker_explorer" main.py
@REM pyinstaller --onefile --noconsole --clean `
@REM   --name="broker_explorer" `
@REM   --icon="assets\logo.ico" `
@REM   --add-data="assets\logo.png;assets" `
@REM   --version-file="version_info.txt" `
@REM   app.py
pyinstaller --onefile --noconsole --clean `
  --name="broker_explorer" `
  --icon="assets\logo.ico" `
  --version-file="version_info.txt" `
  app.py