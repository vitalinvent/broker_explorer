#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")"
if [[ ! -x .build-venv/bin/python ]]; then
  python3 -m venv .build-venv
fi
.build-venv/bin/python -m pip install --upgrade pip
.build-venv/bin/python -m pip install -r requirements.txt pyinstaller
.build-venv/bin/python -m PyInstaller --noconfirm --clean --windowed --name BrokerExplorer --onedir --add-data 'plugins:plugins' --add-data 'portable.mode:.' app.py
cp portable.mode dist/BrokerExplorer/portable.mode
mkdir -p dist/BrokerExplorer/plugins dist/BrokerExplorer/data
cp -a plugins/. dist/BrokerExplorer/plugins/
echo "Build complete: dist/BrokerExplorer/"
