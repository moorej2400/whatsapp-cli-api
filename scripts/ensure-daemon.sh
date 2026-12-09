#!/usr/bin/env bash
# Idempotent: start the wa watchdog if not running (flock in watchdog.sh prevents duplicates).
P=/home/YOUR_USER/.config/whatsapp/watchdog.pid
[ -e /home/YOUR_USER/.config/whatsapp/daemon.stop ] && exit 0
if [ -f "$P" ] && kill -0 "$(cat "$P" 2>/dev/null)" 2>/dev/null; then exit 0; fi
setsid nohup /bin/bash /home/YOUR_USER/tools/whatsapp/scripts/watchdog.sh >>/home/YOUR_USER/tools/whatsapp/daemon.log 2>&1 </dev/null &
