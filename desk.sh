#!/bin/zsh
# Start, stop or check the Research Desk in the background.
#   ./desk.sh            start (if needed) and open http://localhost:8770
#   ./desk.sh stop | restart | status
#   ./desk.sh remote | remote off   connect to / disconnect from the server running on Delta (tools/remote.py)
#   Once the desk has moved to Delta (tools/migrate.py writes local/remote_active), ./desk.sh connects instead of
#   starting a Mac server: only one server may run the agents.
#   From the app or an agent, restart with: curl -s -X POST localhost:8770/api/restart
#   (waits until no agent turn is running, so no reply is cut off)
#   ./desk.sh lid on     keep the Mac awake with the lid closed, so workers keep running (asks for your password)
#   ./desk.sh lid off
# While the server runs, caffeinate stops idle sleep. Output: local/server.log

APP="${0:A:h}"
QUIET="${2:-}"   # "quiet": do not open the browser (restart requested from the app)
PORT="${DESK_PORT:-8770}"
URL="http://localhost:$PORT"
LOG="$APP/local/server.log"

running() { lsof -nP -iTCP:"$PORT" -sTCP:LISTEN -t >/dev/null 2>&1 }
pid() { lsof -nP -iTCP:"$PORT" -sTCP:LISTEN -t 2>/dev/null | head -n 1 }

start() {
  if [[ -f "$APP/local/remote_active" ]]; then
    python3 "$APP/tools/remote.py" up $QUIET; return
  fi
  if running; then echo "Research Desk is already running: $URL"; else
    mkdir -p "$APP/local"
    cd "$APP" && DESK_PORT="$PORT" nohup python3 server/serve.py >"$LOG" 2>&1 &
    for i in {1..20}; do running && break; sleep 0.25; done
    running || { echo "It didn't start. Last lines of $LOG:" >&2; tail -n 20 "$LOG" >&2; exit 1 }
    caffeinate -i -w "$(pid)" &
    echo "Research Desk running: $URL"
  fi
  [[ "$QUIET" == quiet ]] || open "$URL"
}
stop() { running && kill "$(pid)" && echo "Stopped." || echo "Not running." }
clusters() {
  for h in delta dtai babel; do
    if ssh -O check "$h" 2>/dev/null; then echo "  $h: connected"; else echo "  $h: not connected (run: ssh $h)"; fi
  done
}

case "${1:-start}" in
  start) start ;;
  stop) stop ;;
  restart) stop; sleep 0.5; start ;;
  status) running && echo "Running: $URL (pid $(pid))" || echo "Not running."
          [[ -f "$APP/local/remote_active" ]] && echo "Remote mode: $(python3 "$APP/tools/remote.py" status)"; clusters ;;
  remote) [[ "${2:-}" == off ]] && python3 "$APP/tools/remote.py" down || python3 "$APP/tools/remote.py" up ;;
  lid)
    case "$2" in
      on) sudo pmset -a disablesleep 1 && echo "The Mac stays awake with the lid closed. Undo: ./desk.sh lid off" ;;
      off) sudo pmset -a disablesleep 0 && echo "Lid close sleeps the Mac again." ;;
      *) echo "usage: ./desk.sh lid on|off" ;;
    esac ;;
  *) echo "usage: ./desk.sh [start|stop|restart|status|remote [off]|lid on|lid off]" ;;
esac
