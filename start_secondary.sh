#!/bin/bash
# Start TRACE FIX SIMULATOR (SECONDARY) from this script's directory.
# On Linux (192.168.1.14):
#   cd /home/wizcom/Documents/Python_programs/jpm/fix_Simulator && ./start_secondary.sh
# On macOS: this script SSHs to 192.168.1.14 and starts there (local Apple /usr/bin/java
# stub hangs forever; SMB jar/config IO is also unreliable for a local JVM).

set -u

SCRIPT_DIR="$(cd "$(dirname "$0")" && pwd)"

# macOS -> remote start (avoids Apple java stub hang + SMB).
if [ "$(uname -s)" = "Darwin" ] && [ "${FIX_SIM_FORCE_LOCAL:-}" != "1" ]; then
  REMOTE_HOST="${FIX_SIM_REMOTE_HOST:-192.168.1.14}"
  REMOTE_USER="${FIX_SIM_REMOTE_USER:-wizcom}"
  REMOTE_DIR="${FIX_SIM_REMOTE_DIR:-/home/wizcom/Documents/Python_programs/jpm/fix_Simulator}"
  SSH_KEY="${FIX_SIM_SSH_KEY:-$HOME/.ssh/id_ed25519}"
  SSH_OPTS=(-o BatchMode=yes -o IdentitiesOnly=yes -o ConnectTimeout=10)
  if [ -f "$SSH_KEY" ]; then
    SSH_OPTS+=(-i "$SSH_KEY")
  fi
  echo "Detected macOS — starting SECONDARY on ${REMOTE_USER}@${REMOTE_HOST}:${REMOTE_DIR}"
  echo "(Set FIX_SIM_FORCE_LOCAL=1 to attempt a local start instead.)"
  exec ssh "${SSH_OPTS[@]}" "${REMOTE_USER}@${REMOTE_HOST}" \
    "cd '$REMOTE_DIR' && exec ./start_secondary.sh"
fi

echo "#####################################################################"
echo
echo "This script is used to start  TRACE FIX SIMULATOR (SECONDARY)"
echo
echo "Title 			:	WIZCOM_FIX_SIMULATOR"
echo "Copyright		:	Copyright (C) 2019 Wizcom Corporation"
echo "Company			:	Wizcom Corporation , U.S.A"
echo "Modification History "
echo "Date			:	FEB 24, 2019"
echo "Author			:	K. KARTHIK"
echo
echo
echo "****************************************"
echo " Starting TRACE FIX SIMULATOR.........."
echo "****************************************"

cd "$SCRIPT_DIR"
pwd

# Prefer the server JDK used in UAT; then Homebrew OpenJDK on Mac; never Apple /usr/bin/java stub.
JAVA_BIN=""
if [ -x /opt/softwares/java/jdk-17.0.15/bin/java ]; then
  export JAVA_HOME=/opt/softwares/java/jdk-17.0.15
  JAVA_BIN="$JAVA_HOME/bin/java"
elif [ -x /opt/homebrew/opt/openjdk@17/bin/java ]; then
  export JAVA_HOME=/opt/homebrew/opt/openjdk@17/libexec/openjdk.jdk/Contents/Home
  [ -x "$JAVA_HOME/bin/java" ] || export JAVA_HOME=/opt/homebrew/opt/openjdk@17
  JAVA_BIN=/opt/homebrew/opt/openjdk@17/bin/java
elif [ -x /opt/homebrew/opt/openjdk/bin/java ]; then
  JAVA_BIN=/opt/homebrew/opt/openjdk/bin/java
  export JAVA_HOME="$(cd "$(dirname "$JAVA_BIN")/.." && pwd)"
elif [ -n "${JAVA_HOME:-}" ] && [ -x "${JAVA_HOME}/bin/java" ]; then
  JAVA_BIN="${JAVA_HOME}/bin/java"
else
  CAND="$(command -v java 2>/dev/null || true)"
  # Reject macOS stub that blocks on "install JDK" dialog.
  if [ -n "$CAND" ] && [ "$CAND" != "/usr/bin/java" ]; then
    JAVA_BIN="$CAND"
    export JAVA_HOME="$(cd "$(dirname "$JAVA_BIN")/.." && pwd)"
  fi
fi
export PATH="${JAVA_HOME:+$JAVA_HOME/bin:}$PATH"

APP_NAME="WizFixSim_Praditha_secondary"
CONFIG="quickfixj-server-secondary.cfg"
JAR="fix-simulator.jar"
GRACE_SECS=25
REQUIRED_PORTS="45010 45011 45012 45013 45014 45015"

fail() {
  echo "ERROR: $*" >&2
  exit 1
}

if [ -z "$JAVA_BIN" ] || { [ ! -x "$JAVA_BIN" ] && ! command -v "$JAVA_BIN" >/dev/null 2>&1; }; then
  fail "Java not found. Expected /opt/softwares/java/jdk-17.0.15/bin/java or Homebrew openjdk@17 (not /usr/bin/java)."
fi
echo "Using Java: $("$JAVA_BIN" -version 2>&1 | head -1)"

# Keep root config in sync with the source-of-truth secondary cfg when present.
# Use a short timeout-friendly copy; SMB can hang on a plain cp.
SRC_CFG="src/main/resources/com/wizcom/fix/simulator/quickfixj-server-secondary.cfg"
if [ -f "$SRC_CFG" ]; then
  if command -v timeout >/dev/null 2>&1; then
    timeout 15 cp -f "$SRC_CFG" "./$CONFIG" || echo "WARNING: timed out syncing $CONFIG from $SRC_CFG (using existing file if present)."
  else
    cp -f "$SRC_CFG" "./$CONFIG" || true
  fi
fi

[ -f "./$CONFIG" ] || fail "Missing $CONFIG in $SCRIPT_DIR"
[ -f "./$JAR" ] || fail "Missing $JAR in $SCRIPT_DIR (fat jar with dependencies required)"
[ -f "./FIX44.xml" ] || fail "Missing FIX44.xml in $SCRIPT_DIR (DataDictionary)"

mkdir -p logs-secondary data-secondary

# Soft reminder if ephemeral port reservation is missing (k3s/ephemeral steal of 45014).
if [ -r /proc/sys/net/ipv4/ip_local_reserved_ports ]; then
  RESERVED="$(cat /proc/sys/net/ipv4/ip_local_reserved_ports 2>/dev/null || true)"
  case " $RESERVED " in
    *"45010"*|*"45014"*) ;;
    *)
      echo "WARNING: ports 45010-45015 are not in ip_local_reserved_ports (current: '${RESERVED:-empty}')."
      echo "         If start fails with 'Address already in use', reserve them as root:"
      echo "         sudo sysctl -w net.ipv4.ip_local_reserved_ports=45010-45015"
      ;;
  esac
fi

# Fail fast if any required accept port cannot be bound.
python3 - "$REQUIRED_PORTS" <<'PY' || fail "One or more secondary ports are busy (see above)."
import socket, sys
ports = [int(p) for p in sys.argv[1].split()]
busy = []
for p in ports:
    s = socket.socket()
    try:
        s.bind(("0.0.0.0", p))
    except OSError:
        busy.append(str(p))
    finally:
        s.close()
if busy:
    print("BUSY ports: " + ", ".join(busy), flush=True)
    sys.exit(1)
print("Ports free: " + ", ".join(str(p) for p in ports), flush=True)
PY

# ---------------------------------------------------------------------------
# GRACEFUL STOP FIRST (SIGTERM, not kill -9). SIGTERM runs the JVM shutdown hook
# (send Logout, quiesce for in-flight MsgSeqNum writes, close JDBC pool cleanly).
# kill -9 bypasses that and can leave sequences unpersisted -> gaps on next Logon.
# SIGKILL is used ONLY as a last resort if the process will not exit.
# ---------------------------------------------------------------------------
PIDS=$(ps -eafw | grep "Dname=${APP_NAME} " | grep -v grep | awk '{print $2}' | xargs)
if [ -z "$PIDS" ]; then
  PIDS=$(ps -eafw | grep "$APP_NAME" | grep -v grep | awk '{print $2}' | xargs)
fi

if [ -n "$PIDS" ]; then
  echo "Stopping existing SECONDARY [ $PIDS ] gracefully (SIGTERM) ..."
  kill $PIDS 2>/dev/null
  CSV=$(echo "$PIDS" | tr ' ' ',')
  for i in $(seq 1 $GRACE_SECS); do
    alive=$(ps -p "$CSV" -o pid= 2>/dev/null | tr -d ' ')
    if [ -z "$alive" ]; then
      echo "SECONDARY stopped cleanly after ${i}s."
      break
    fi
    sleep 1
  done
  alive=$(ps -p "$CSV" -o pid= 2>/dev/null | tr -d ' ')
  if [ -n "$alive" ]; then
    echo "WARNING: SECONDARY still alive after ${GRACE_SECS}s; forcing kill -9 (sequence persistence may be incomplete)."
    kill -9 $PIDS 2>/dev/null
    sleep 2
  fi
else
  echo "No existing SECONDARY process found."
fi

nohup "$JAVA_BIN" -Dname=${APP_NAME} -Dquickfixj.config=file:./${CONFIG} -jar "./${JAR}" "${CONFIG}" \
  > logs-secondary/startup.out 2>&1 &

MyPID=$!
echo
echo " PID is [ $MyPID ]"
echo " Log: $SCRIPT_DIR/logs-secondary/startup.out"

# Verify the JVM stayed up and accept ports opened.
sleep 5
if ! ps -p "$MyPID" >/dev/null 2>&1; then
  echo "ERROR: SECONDARY exited during startup. Last log lines:" >&2
  tail -40 logs-secondary/startup.out >&2 || true
  exit 1
fi

python3 - "$REQUIRED_PORTS" <<'PY' || true
import socket, sys
ports = [int(p) for p in sys.argv[1].split()]
ok = True
for p in ports:
    s = socket.socket(); s.settimeout(1)
    listening = s.connect_ex(("127.0.0.1", p)) == 0
    s.close()
    print(f"  port {p}: {'LISTENING' if listening else 'NOT LISTENING'}", flush=True)
    ok = ok and listening
sys.exit(0 if ok else 1)
PY
if [ $? -ne 0 ]; then
  echo "WARNING: process is up but not all ports 45010-45015 are listening yet; check logs-secondary/startup.out"
else
  echo "SECONDARY started OK (listening on 45010-45015)."
fi
