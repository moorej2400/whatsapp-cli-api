#!/usr/bin/env bash
# Supervisor for the wa daemon. Single instance via flock; restarts on crash with backoff.
# Stop: `wa daemon stop` (writes stop sentinel + SIGTERM).
set -u
CFG=/home/YOUR_USER/.config/whatsapp
LOCK=$CFG/watchdog.lock
PIDF=$CFG/watchdog.pid
STOP=$CFG/daemon.stop
LOG=/home/YOUR_USER/tools/whatsapp/daemon.log
BIN=${WA_BIN:-/home/YOUR_USER/tools/whatsapp/bin/wa}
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

backoff=2
while :; do
  [ -e "$STOP" ] && break
  rotate
  echo "$(date '+%F %T %Z') watchdog: starting daemon" >>"$LOG"
  start=$(date +%s)
  "$BIN" daemon run >>"$LOG" 2>&1 9>&- &
  child=$!
  wait "$child"; rc=$?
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
