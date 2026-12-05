#!/usr/bin/env bash
# Keeps bot.py alive: restarts it if it exits, or kills+restarts it if heartbeat.json goes stale (>180s).
cd "$(dirname "$0")"
echo $$ > supervisor.pid
backoff=5
ensure_venv() {
  if [ -x ./venv/bin/python ]; then return 0; fi
  echo "$(date -Is) supervisor: venv missing, recreating" >> logs/supervisor.log
  python3 -m venv ./venv && ./venv/bin/pip install -q requests websocket-client
}
start_bot() {
  ensure_venv
  ./venv/bin/python bot.py >> logs/stdout.log 2>&1 &
  BOT=$!; echo "$(date -Is) supervisor: started bot pid $BOT" >> logs/supervisor.log
  STARTED=$(date +%s)
}
trap 'kill $BOT 2>/dev/null; wait $BOT 2>/dev/null; echo "$(date -Is) supervisor: stopped" >> logs/supervisor.log; rm -f supervisor.pid; exit 0' TERM INT
start_bot
while true; do
  sleep 20 & wait $!
  if ! kill -0 "$BOT" 2>/dev/null; then
    wait "$BOT" 2>/dev/null; rc=$?
    echo "$(date -Is) supervisor: bot exited rc=$rc, restarting in ${backoff}s" >> logs/supervisor.log
    sleep $backoff; [ $(( $(date +%s) - STARTED )) -gt 600 ] && backoff=5 || backoff=$(( backoff*2 > 300 ? 300 : backoff*2 ))
    start_bot; continue
  fi
  now=$(date +%s); age=$(( now - $(stat -c %Y heartbeat.json 2>/dev/null || echo 0) ))
  if [ $(( now - STARTED )) -gt 240 ] && [ $age -gt 180 ]; then
    echo "$(date -Is) supervisor: heartbeat stale (${age}s), killing bot $BOT" >> logs/supervisor.log
    kill "$BOT"; sleep 10; kill -9 "$BOT" 2>/dev/null
  fi
  # keep stdout log bounded
  [ $(stat -c %s logs/stdout.log 2>/dev/null || echo 0) -gt 20000000 ] && : > logs/stdout.log
done
