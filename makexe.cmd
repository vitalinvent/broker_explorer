 python -m pip install pyinstaller
@REM  pyinstaller --onefile --noconsole --clean --name="broker_explorer" main.py
@REM pyinstaller --onefile --noconsole --clean `   --name="broker_explorer" `   --icon="assets\logo.ico" `  --add-data="assets\logo.png;assets" `   app.py
pyinstaller --onefile --noconsole --clean `   --name="broker_explorer" `   --icon="assets\logo.ico" `   app.py
