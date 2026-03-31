#!/usr/bin/env bash
set -euo pipefail

BASE_DIR="$( cd "$( dirname "${BASH_SOURCE[0]}" )/.." && pwd )"

cd "$BASE_DIR"

# Activate venv
if [ ! -d "venv" ]; then
  echo "Virtualenv 'venv' not found. Did you run 'python3 -m venv venv' and 'pip install -r requirements.txt'?"
  exit 1
fi

source venv/bin/activate

export PYTHONUNBUFFERED=1

python -m app.pm2_5-producer