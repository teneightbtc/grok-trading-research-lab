#!/usr/bin/env bash
# Restarts recorder.py whenever it exits. Started by ctl.sh.
cd "$(dirname "$0")"
echo $$ > supervisor.pid
trap 'kill $(cat recorder.pid 2>/dev/null) 2>/dev/null; rm -f supervisor.pid; exit 0' TERM INT
while true; do
  # keep the log small: rotate at 20MB, keep one old copy
  [ -f recorder.log ] && [ $(stat -c %s recorder.log) -gt 20000000 ] && mv -f recorder.log recorder.log.1
  if [ ! -x .venv/bin/python ]; then
    echo "$(date -u +%FT%TZ) venv missing, recreating" >> recorder.log
    python3 -m venv .venv && .venv/bin/pip install -q aiohttp websockets
  fi
  .venv/bin/python -u recorder.py >> recorder.log 2>&1 &
  echo $! > recorder.pid
  wait $!
  echo "$(date -u +%FT%TZ) recorder exited ($?), restarting in 5s" >> recorder.log
  sleep 5
done
