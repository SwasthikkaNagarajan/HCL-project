#!/usr/bin/env bash
# Run once: creates the Python environment and prepares the data folders.
set -e
cd "$(dirname "$0")/.."
python3 -m venv venv
./venv/bin/pip install -r requirements.txt
mkdir -p data/raw data/processed data/reports
# The Airflow container runs as a different user, so it needs write access here.
# Open permissions are acceptable only for a local learning project.
chmod 755 data data/raw
chmod 777 data/processed data/reports
echo "Setup complete."
