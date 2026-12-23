#!/usr/bin/env bash
# Supervisor for the wa daemon. Single instance via flock; restarts on crash with backoff.
# Also probes /status over the unix socket; after consecutive failures (past a startup/
# reconnect grace period) it terminates a live-but-wedged daemon so it can restart.
# Stop: `wa daemon stop` (writes stop sentinel + SIGTERM).
set -u
CFG=/home/YOUR_USER/.config/whatsapp
LOCK=$CFG/watchdog.lock
PIDF=$CFG/watchdog.pid
STOP=$CFG/daemon.stop
SOCK=$CFG/daemon.sock
LOG=/home/YOUR_USER/tools/whatsapp/daemon.log
BIN=${WA_BIN:-/home/YOUR_USER/tools/whatsapp/bin/wa}

# Health-check tunables (override via env).
HEALTH_INTERVAL=${WA_WATCHDOG_HEALTH_INTERVAL:-30}       # seconds between /status probes
HEALTH_TIMEOUT=${WA_WATCHDOG_HEALTH_TIMEOUT:-3}         # probe timeout seconds
HEALTH_MAX_FAILS=${WA_WATCHDOG_HEALTH_MAX_FAILS:-3}     # consecutive failures before kill
STARTUP_GRACE=${WA_WATCHDOG_STARTUP_GRACE:-90}          # grace after start / reconnect

umask 077
mkdir -p "$CFG"; chmod 700 "$CFG"

exec 9>"$LOCK"
if ! flock -n 9; then
  echo "$(date '+%F %T %Z') watchdog: another instance holds the lock; exiting" >>"$LOG"
  exit 0
fi
echo $$ >"$PIDF"
rm -f "$STOP"

child=0
term() {
  echo "$(date '+%F %T %Z') watchdog: stopping (pid $$)" >>"$LOG"
  touch "$STOP"
  [ "$child" -gt 0 ] && kill -TERM "$child" 2>/dev/null && wait "$child" 2>/dev/null
  rm -f "$PIDF"
  exit 0
}
trap term TERM INT HUP

rotate() {
  local sz
  sz=$(stat -c %s "$LOG" 2>/dev/null || echo 0)
  if [ "$sz" -gt 5242880 ]; then mv -f "$LOG" "$LOG.1"; fi
}

# Probe daemon /status over the unix socket with a short timeout.
# Returns 0 on HTTP 200, non-zero on connection failure / timeout / bad response.
probe_status() {
  python3 - "$SOCK" "$HEALTH_TIMEOUT" <<'PY' 2>/dev/null
import socket, sys
sock_path, timeout = sys.argv[1], float(sys.argv[2])
s = socket.socket(socket.AF_UNIX)
s.settimeout(timeout)
try:
    s.connect(sock_path)
    s.sendall(b"GET /status HTTP/1.1\r\nHost: wa\r\nConnection: close\r\n\r\n")
    data = b""
    while True:
        try:
            chunk = s.recv(4096)
        except socket.timeout:
            break
        if not chunk:
            break
        data += chunk
        if b"\r\n\r\n" in data:
            break
    status_line = data.split(b"\r\n", 1)[0] if data else b""
    sys.exit(0 if b" 200" in status_line else 1)
except Exception:
    sys.exit(1)
finally:
    try:
        s.close()
    except Exception:
        pass
PY
}

backoff=2
while :; do
  [ -e "$STOP" ] && break
  rotate
  echo "$(date '+%F %T %Z') watchdog: starting daemon" >>"$LOG"
  start=$(date +%s)
  "$BIN" daemon run >>"$LOG" 2>&1 9>&- &
  child=$!

  fails=0
  # Sleep in short slices so an early daemon exit is noticed within ~1s, not only
  # after a full HEALTH_INTERVAL wait.
  slice=1
  if [ "$HEALTH_INTERVAL" -lt 1 ]; then slice=1; fi
  elapsed=0
  while kill -0 "$child" 2>/dev/null; do
    [ -e "$STOP" ] && break
    sleep "$slice" &
    wait $! 2>/dev/null || true
    [ -e "$STOP" ] && break
    if ! kill -0 "$child" 2>/dev/null; then
      break
    fi
    elapsed=$(( elapsed + slice ))
    if [ "$elapsed" -lt "$HEALTH_INTERVAL" ]; then
      continue
    fi
    elapsed=0
    now=$(date +%s)
    age=$(( now - start ))
    if [ "$age" -lt "$STARTUP_GRACE" ]; then
      continue
    fi
    if probe_status; then
      fails=0
      continue
    fi
    fails=$(( fails + 1 ))
    echo "$(date '+%F %T %Z') watchdog: /status probe failed (${fails}/${HEALTH_MAX_FAILS})" >>"$LOG"
    if [ "$fails" -ge "$HEALTH_MAX_FAILS" ]; then
      echo "$(date '+%F %T %Z') watchdog: daemon unresponsive; sending SIGTERM to pid $child" >>"$LOG"
      kill -TERM "$child" 2>/dev/null || true
      sleep 5
      if kill -0 "$child" 2>/dev/null; then
        echo "$(date '+%F %T %Z') watchdog: daemon still alive; sending SIGKILL to pid $child" >>"$LOG"
        kill -KILL "$child" 2>/dev/null || true
      fi
      break
    fi
  done

  wait "$child" 2>/dev/null
  rc=$?
  child=0
  [ -e "$STOP" ] && break
  ran=$(( $(date +%s) - start ))
  if [ "$ran" -gt 120 ]; then backoff=2; fi
  echo "$(date '+%F %T %Z') watchdog: daemon exited rc=$rc after ${ran}s; restart in ${backoff}s" >>"$LOG"
  sleep "$backoff" & wait $!
  backoff=$(( backoff * 2 )); [ "$backoff" -gt 60 ] && backoff=60
done
rm -f "$PIDF"
echo "$(date '+%F %T %Z') watchdog: exited" >>"$LOG"
