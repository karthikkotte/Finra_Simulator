#!/bin/bash
# Graceful stop of the SECONDARY simulator (failover / down-up testing).
# Sends SIGTERM so the JVM shutdown hook runs: Logout to gateway, quiesce for
# in-flight MsgSeqNum persistence, clean JDBC pool close. Use this instead of
# 'kill -9' so sequence numbers are always persisted correctly for the next start.
#
# Usage (from app dir on 192.168.1.14):
#   ./stop_secondary.sh          # graceful (recommended)
#   ./stop_secondary.sh --crash  # simulate an abrupt crash (kill -9, no shutdown hook)

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

# macOS -> stop on the Linux host (same as start_secondary.sh).
if [ "$(uname -s)" = "Darwin" ] && [ "${FIX_SIM_FORCE_LOCAL:-}" != "1" ]; then
  REMOTE_HOST="${FIX_SIM_REMOTE_HOST:-192.168.1.14}"
  REMOTE_USER="${FIX_SIM_REMOTE_USER:-wizcom}"
  REMOTE_DIR="${FIX_SIM_REMOTE_DIR:-/home/wizcom/Documents/Python_programs/jpm/fix_Simulator}"
  SSH_KEY="${FIX_SIM_SSH_KEY:-$HOME/.ssh/id_ed25519}"
  SSH_OPTS=(-o BatchMode=yes -o IdentitiesOnly=yes -o ConnectTimeout=10)
  if [ -f "$SSH_KEY" ]; then
    SSH_OPTS+=(-i "$SSH_KEY")
  fi
  echo "Detected macOS — stopping SECONDARY on ${REMOTE_USER}@${REMOTE_HOST}"
  exec ssh "${SSH_OPTS[@]}" "${REMOTE_USER}@${REMOTE_HOST}" \
    "cd '$REMOTE_DIR' && exec ./stop_secondary.sh${1:+ $1}"
fi

cd "$SCRIPT_DIR"

APP_NAME="WizFixSim_Praditha_secondary"
GRACE_SECS=25
MODE="graceful"
[ "$1" = "--crash" ] && MODE="crash"

PIDS=$(ps -eafw | grep "Dname=${APP_NAME} " | grep -v grep | awk '{print $2}' | xargs)
if [ -z "$PIDS" ]; then
  PIDS=$(ps -eafw | grep "$APP_NAME" | grep -v grep | awk '{print $2}' | xargs)
fi

if [ -z "$PIDS" ]; then
  echo "No SECONDARY process running."
  exit 0
fi

if [ "$MODE" = "crash" ]; then
  echo "CRASH TEST: kill -9 SECONDARY [ $PIDS ] (no graceful shutdown; recovery relies on per-message DB persistence + gap recovery on next Logon)."
  kill -9 $PIDS 2>/dev/null
  exit 0
fi

echo "Stopping SECONDARY [ $PIDS ] gracefully (SIGTERM) ..."
kill $PIDS 2>/dev/null
CSV=$(echo "$PIDS" | tr ' ' ',')
for i in $(seq 1 $GRACE_SECS); do
  alive=$(ps -p "$CSV" -o pid= 2>/dev/null | tr -d ' ')
  if [ -z "$alive" ]; then
    echo "SECONDARY stopped cleanly after ${i}s."
    exit 0
  fi
  sleep 1
done
echo "WARNING: SECONDARY still alive after ${GRACE_SECS}s; forcing kill -9."
kill -9 $PIDS 2>/dev/null
