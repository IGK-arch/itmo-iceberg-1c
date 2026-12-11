#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
runtime=${LAKEHOUSE_RUNTIME:?Set LAKEHOUSE_RUNTIME or run lakehouse.py in your virtual environment}
export JAVA_HOME="$runtime/java"
export PATH="$JAVA_HOME/bin:$PATH"
export PYTHONPATH="$runtime/packages"
export TMPDIR="$runtime/work"
set -a
source tmp/s3.env
set +a
python3 -u lakehouse.py --work "$runtime/work" "$@"
