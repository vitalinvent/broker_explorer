#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
python3 -m venv .build-venv
.build-venv/bin/python -m pip install --upgrade pip
.build-venv/bin/python -m pip install -r requirements.txt -r requirements-build.txt
mkdir -p build/gui build/cli dist
.build-venv/bin/python -m PyInstaller --noconfirm --clean --onefile --windowed --name broker_explorer --distpath dist --workpath build/gui --specpath build app.py
.build-venv/bin/python -m PyInstaller --noconfirm --clean --onefile --console --name broker_explorer_cli --distpath dist --workpath build/cli --specpath build broker_explorer_cli.py
cp portable.mode dist/portable.mode
mkdir -p dist/plugins dist/data
cp -a plugins/. dist/plugins/
echo "Build complete: dist/broker_explorer and dist/broker_explorer_cli"
