#!/usr/bin/env bash
# ctl.sh start|stop|restart|status|ensure  -- 'ensure' is idempotent (safe to call from a scheduler/routine)
cd "$(dirname "$0")"
alive() { [ -f supervisor.pid ] && kill -0 "$(cat supervisor.pid)" 2>/dev/null && grep -q supervisor.sh /proc/$(cat supervisor.pid)/cmdline 2>/dev/null; }
case "$1" in
  start|ensure)
    if alive; then
      age=$(( $(date +%s) - $(stat -c %Y heartbeat.json 2>/dev/null || echo 0) ))
      if [ "$age" -gt 300 ] && [ -f recorder.pid ]; then
        rpid=$(cat recorder.pid)
        uptime=$(ps -o etimes= -p "$rpid" 2>/dev/null | tr -d ' ')
        # First heartbeat can lag up to 30s on older code; never kill a just-started process.
        if [ -n "$uptime" ] && [ "$uptime" -lt 90 ]; then
          echo "running (supervisor pid $(cat supervisor.pid), recorder pid $rpid, heartbeat age ${age}s, process age ${uptime}s — waiting for first heartbeat)"; exit 0
        fi
        kill "$rpid" 2>/dev/null
        echo "heartbeat stale (${age}s): recorder restarted by supervisor"; exit 0
      fi
      echo "running (supervisor pid $(cat supervisor.pid), recorder pid $(cat recorder.pid 2>/dev/null), heartbeat age ${age}s)"; exit 0
    fi
    setsid nohup bash ./supervisor.sh > /dev/null 2>&1 < /dev/null &
    sleep 2; alive && echo "started (supervisor pid $(cat supervisor.pid))" || { echo "failed to start"; exit 1; } ;;
  stop)
    if alive; then kill "$(cat supervisor.pid)"; for _ in $(seq 30); do alive || break; sleep 1; done; alive && echo "still running" || echo stopped; else echo "not running"; fi ;;
  restart) "$0" stop; "$0" start ;;
  status)
    if alive; then
      echo "supervisor pid $(cat supervisor.pid) | recorder pid $(cat recorder.pid 2>/dev/null) | heartbeat age $(( $(date +%s) - $(stat -c %Y heartbeat.json 2>/dev/null || echo 0) ))s | data $(du -sh data 2>/dev/null | cut -f1) | disk free $(df -h --output=avail . | tail -1 | tr -d ' ')"
      python3 -c "import json;h=json.load(open('heartbeat.json'));print('paused_heavy',h['paused_heavy']);[print(f'  {k:22s} msgs={v[\"msgs\"]:>9} age={v[\"age_s\"]:>4}s gz={v[\"gz_mb_this_run\"]}MB') for k,v in h['channels'].items()]" 2>/dev/null
    else echo "NOT running"; exit 1; fi ;;
  *) echo "usage: $0 start|stop|restart|status|ensure"; exit 2 ;;
esac
