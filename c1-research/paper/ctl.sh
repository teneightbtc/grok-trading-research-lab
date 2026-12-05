#!/usr/bin/env bash
# ctl.sh start|stop|restart|status|ensure  -- 'ensure' is idempotent (safe to call from a scheduler/routine)
cd "$(dirname "$0")"
alive() { [ -f supervisor.pid ] && kill -0 "$(cat supervisor.pid)" 2>/dev/null && grep -q supervisor.sh /proc/$(cat supervisor.pid)/cmdline 2>/dev/null; }
case "$1" in
  start|ensure)
    if alive; then echo "running (supervisor pid $(cat supervisor.pid), bot pid $(cat bot.pid 2>/dev/null))"; exit 0; fi
    setsid nohup bash ./supervisor.sh > /dev/null 2>&1 < /dev/null &
    sleep 2; alive && echo "started (supervisor pid $(cat supervisor.pid))" || { echo "failed to start"; exit 1; } ;;
  stop)
    if alive; then kill "$(cat supervisor.pid)"; for _ in $(seq 30); do alive || break; sleep 1; done; alive && echo "still running" || echo stopped; else echo "not running"; fi ;;
  restart) "$0" stop; "$0" start ;;
  status)
    if alive; then echo "supervisor pid $(cat supervisor.pid) | bot pid $(cat bot.pid 2>/dev/null) | heartbeat age $(( $(date +%s) - $(stat -c %Y heartbeat.json) ))s"; else echo "NOT running"; exit 1; fi ;;
  *) echo "usage: $0 start|stop|restart|status|ensure"; exit 2 ;;
esac
