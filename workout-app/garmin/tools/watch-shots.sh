#!/usr/bin/env bash
# Photographs the screenshot gallery (source/Gallery.mc) in the Connect IQ simulator, for
# .github/workflows/watch-shots.yml. Needs the SDK's bin directory on PATH (simulator, monkeydo),
# Xvfb, ImageMagick (import, convert, montage), xwininfo and script (util-linux).
#
#   watch-shots.sh <out-dir> <device> <lang>=<gallery.prg> [<lang>=<gallery.prg> ...]
#
# Starts Xvfb and the simulator, then runs each gallery with monkeydo. The gallery prints
# "SHOT <name> <ms>" when a screen is up and keeps it a little over 2 s; the X screen is grabbed
# on that line. "00-cal" (the display filled with magenta) gives the display's place on the
# screen, and every shot is cropped to it (and, on a round display, blacked out around the
# circle). Writes <out-dir>/<lang>-<name>.png, <out-dir>/contact-<lang>.png, and the logs and
# raw screens under <out-dir>/debug. Each call starts its own simulator, so a call per language
# can change the device's simulator files in between (the Hebrew fonts: sim-hebrew-fonts.py).
# Exit code 1 when a gallery did not reach its end. Without the simulator: tools/watch-render.mjs
# draws the same gallery in headless Chromium (estimated fonts), in seconds.
set -uo pipefail

OUT=${1:?out-dir}
DEVICE=${2:?device}
shift 2
mkdir -p "$OUT/debug"
DBG=$OUT/debug
TAG=$(for spec in "$@"; do printf '%s' "${spec%%=*}"; done)
SIM_JSON=$HOME/.Garmin/ConnectIQ/Devices/$DEVICE/simulator.json
ROUND=0
grep -Eq '"shape"[[:space:]]*:[[:space:]]*"round"' "$SIM_JSON" 2> /dev/null && ROUND=1

export DISPLAY=:99
# webkit2gtk under Xvfb: no GPU, no compositing.
export WEBKIT_DISABLE_COMPOSITING_MODE=1 LIBGL_ALWAYS_SOFTWARE=1 GDK_BACKEND=x11 NO_AT_BRIDGE=1

log() { echo "[watch-shots $(date +%H:%M:%S)] $*"; }

Xvfb "$DISPLAY" -screen 0 1920x1440x24 -nolisten tcp > "$DBG/xvfb-$TAG.log" 2>&1 &
XVFB=$!
for _ in $(seq 1 50); do xwininfo -root > /dev/null 2>&1 && break; sleep 0.2; done

SIM_BIN=$(command -v simulator || true)
if [ -z "$SIM_BIN" ]; then
  echo "::error::No simulator on PATH"
  exit 1
fi
log "starting $SIM_BIN"
"$SIM_BIN" > "$DBG/simulator-$TAG.log" 2>&1 &
SIM=$!
cleanup() {
  kill $(jobs -p) 2> /dev/null || true
  wait 2> /dev/null || true # Xvfb gone, so the next call can have the display
}
trap cleanup EXIT

# The simulator's window, then a few seconds for it to listen.
for i in $(seq 1 90); do
  if xwininfo -root -tree 2> /dev/null | grep -qi 'simulator'; then
    log "simulator window after ${i}s"
    break
  fi
  if ! kill -0 "$SIM" 2> /dev/null; then
    echo "::error::The simulator exited"
    cat "$DBG/simulator-$TAG.log"
    exit 1
  fi
  sleep 1
done
sleep 5
xwininfo -root -tree > "$DBG/windows-$TAG.txt" 2>&1 || true
import -window root "$DBG/screen-start-$TAG.png" 2> /dev/null || true

status=0
for spec in "$@"; do
  lang=${spec%%=*}
  prg=${spec#*=}
  raw=$DBG/raw-$lang
  mlog=$DBG/monkeydo-$lang.log
  mkdir -p "$raw"
  : > "$mlog"
  log "$lang: monkeydo $prg $DEVICE"
  # A pseudo-terminal, so the output comes line by line; a stdin that stays open, so script
  # does not end with it.
  sleep 1200 2> /dev/null | timeout 900 script -qefc "monkeydo '$prg' '$DEVICE'" /dev/null > "$mlog" 2>&1 &
  MD=$!
  seen=0
  last=$SECONDS
  ended=0
  while :; do
    mapfile -t shots < <(tr -d '\r' < "$mlog" | sed -n 's/.*SHOT \([A-Za-z0-9_-]*\).*/\1/p')
    while [ "$seen" -lt "${#shots[@]}" ]; do
      name=${shots[$seen]}
      import -window root "$raw/$name.png" 2> /dev/null || log "$lang: no grab for $name"
      echo "$(date +%s.%N) $name" >> "$DBG/grabs-$lang.txt"
      seen=$((seen + 1))
      last=$SECONDS
    done
    if grep -q 'GALLERY END' "$mlog"; then ended=1; break; fi
    if ! kill -0 "$MD" 2> /dev/null; then log "$lang: monkeydo exited"; break; fi
    if [ $((SECONDS - last)) -gt 60 ]; then log "$lang: no shot for 60 s"; break; fi
    sleep 0.1
  done
  sleep 2
  kill "$MD" 2> /dev/null || true
  pkill -f '^sleep 1200$' 2> /dev/null || true
  log "$lang: $seen shots, end reached: $ended"
  [ "$ended" = 1 ] || status=1

  cal=$raw/00-cal.png
  if [ ! -f "$cal" ]; then
    echo "::error::$lang: no calibration shot"
    status=1
    continue
  fi
  geo=$(convert "$cal" -alpha off -fuzz 15% -fill black +opaque '#FF00FF' -trim -format '%wx%h%X%Y' info: 2> /dev/null || true)
  log "$lang: display at $geo"
  if ! [[ "$geo" =~ ^[0-9]+x[0-9]+\+[0-9]+\+[0-9]+$ ]]; then
    echo "::error::$lang: the display was not found in the calibration shot"
    status=1
    continue
  fi
  w=${geo%%x*}
  rest=${geo#*x}
  h=${rest%%+*}
  mask=()
  if [ "$ROUND" = 1 ]; then
    cx=$(awk -v n="$w" 'BEGIN { printf "%.1f", (n - 1) / 2 }')
    cy=$(awk -v n="$h" 'BEGIN { printf "%.1f", (n - 1) / 2 }')
    mask=(\( +clone -fill black -colorize 100 -fill white -draw "circle $cx,$cy $cx,-0.5" \)
      -compose multiply -composite)
  fi
  for f in "$raw"/*.png; do
    name=$(basename "$f" .png)
    [ "$name" = 00-cal ] && continue
    convert "$f" -crop "$geo" +repage "${mask[@]}" -depth 8 "$OUT/$lang-$name.png"
  done
  # A contact sheet: every shot at half size, with its name.
  if ls "$OUT/$lang-"*.png > /dev/null 2>&1; then
    montage -label '%t' "$OUT/$lang-"*.png -tile 6x -geometry '227x227+6+6' \
      -background '#303030' -fill '#e0e0e0' -pointsize 13 -depth 8 "$OUT/contact-$lang.png" 2> "$DBG/montage-$lang.log" \
      || montage "$OUT/$lang-"*.png -tile 6x -geometry '227x227+6+6' -background '#303030' "$OUT/contact-$lang.png" \
      || log "$lang: no contact sheet"
  fi
done
exit $status
