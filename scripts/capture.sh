#!/usr/bin/env bash
set -euo pipefail
cd "$(dirname "$0")/.."
mkdir -p tmp/terminal evidence/screenshots
export DISPLAY=:96
if [[ -n "${X11_BUNDLE:-}" ]]; then
    export PATH="$X11_BUNDLE/usr/bin:$PATH"
    export LD_LIBRARY_PATH="$X11_BUNDLE/usr/lib/x86_64-linux-gnu${LD_LIBRARY_PATH:+:$LD_LIBRARY_PATH}"
fi
Xvfb "$DISPLAY" -screen 0 1450x650x24 -nolisten tcp -noreset >tmp/terminal/xvfb.log 2>&1 &
display_pid=$!
trap 'kill "$display_pid" 2>/dev/null || true' EXIT
for attempt in {1..30}; do xdpyinfo >/dev/null 2>&1 && break; sleep .2; done

capture() {
    local name=$1 columns=$2 rows=$3
    [[ "${target:-all}" == all || "$target" == "$name" ]] || return 0
    local marker="tmp/terminal/$name.done"
    rm -f -- "$marker"
    xterm -title "$name" -fa 'DejaVu Sans Mono' -fs 12 -geometry "${columns}x${rows}+0+0" \
        -bg '#18212c' -fg '#f2f5f7' -b 12 -xrm 'XTerm.vt100.cursorBlink:false' \
        -e bash -c 'printf "\033[1;36m$\033[0m python3 scripts/show_evidence.py %s\n" "$1"
            python3 scripts/show_evidence.py "$1" && printf ok > "$2"; sleep 30' _ "$name" "$marker" &
    local terminal_pid=$!
    for attempt in {1..50}; do test -f "$marker" && break; sleep .2; done
    test -f "$marker"
    sleep .4
    xwd -name "$name" -silent -out "tmp/terminal/$name.xwd"
    kill "$terminal_pid" 2>/dev/null || true
    wait "$terminal_pid" 2>/dev/null || true
    env -u LD_LIBRARY_PATH ffmpeg -nostdin -hide_banner -loglevel error -y \
        -i "tmp/terminal/$name.xwd" -pix_fmt rgb24 -frames:v 1 "evidence/screenshots/$name.png"
    rm -f -- "$marker"
}

target=${1:-all}
capture layers 94 18
capture quality 78 17
capture compare 73 12
capture snapshots 95 14
capture objects 99 18
