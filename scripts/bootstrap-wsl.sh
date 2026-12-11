#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
runtime=${LAKEHOUSE_RUNTIME:?Set LAKEHOUSE_RUNTIME to a directory with at least 3 GB free}
mkdir -p "$runtime"/{packages,downloads,java,work}
export TMPDIR="$runtime/downloads"
export PYTHONPATH="$runtime/packages"
if ! test -x "$runtime/java/bin/java"; then
    curl --fail --silent --show-error --location --retry 2 -o "$runtime/downloads/jre.tar.gz" \
        'https://cdn.azul.com/zulu/bin/zulu17.70.201-ca-jre17.0.21.1-linux_x64.tar.gz'
    tar -xzf "$runtime/downloads/jre.tar.gz" -C "$runtime/java" --strip-components=1
fi
if ! python3 -m pip --version >/dev/null 2>&1; then
    curl --fail --location --retry 2 https://bootstrap.pypa.io/get-pip.py -o "$runtime/downloads/get-pip.py"
    python3 "$runtime/downloads/get-pip.py" --no-cache-dir --target "$runtime/packages"
fi
python3 -m pip install --no-cache-dir --target "$runtime/packages" -r requirements.txt
