#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR="$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)"
SYNC_DIR="$HOME/.gemini/agy-sync"
PLUGIN_DIR="$HOME/.gemini/config/plugins/agy-sync"
LABEL="com.agy-sync.daemon"
WITH_PLUGIN=0
UNINSTALL=0

usage() {
  cat <<'EOF'
Usage: ./install.sh [OPTIONS]

Options:
  --label <label>   LaunchAgent label on macOS (default: com.agy-sync.daemon)
  --with-plugin     Also install the Antigravity Plugin (~/.gemini/config/plugins/agy-sync)
  --uninstall       Stop and remove the background service (keeps conversation data)
  -h, --help        Show this help message
EOF
}

while [[ $# -gt 0 ]]; do
  case "$1" in
    --label)
      LABEL="${2:-}"
      shift 2
      ;;
    --with-plugin)
      WITH_PLUGIN=1
      shift
      ;;
    --uninstall)
      UNINSTALL=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "Unknown option: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

OS_NAME="$(uname -s)"
PY_BIN="$(command -v python3 || true)"
if [[ -z "$PY_BIN" ]]; then
  echo "ERROR: python3 >= 3.9 is required." >&2
  exit 1
fi

if [[ "$UNINSTALL" -eq 1 ]]; then
  if [[ "$OS_NAME" == "Darwin" ]]; then
    PLIST_PATH="$HOME/Library/LaunchAgents/${LABEL}.plist"
    launchctl bootout "gui/$(id -u)/${LABEL}" >/dev/null 2>&1 || true
    rm -f "$PLIST_PATH"
    echo "Removed macOS LaunchAgent: $PLIST_PATH"
  elif [[ "$OS_NAME" == "Linux" ]]; then
    systemctl --user disable --now agy-sync.service >/dev/null 2>&1 || true
    rm -f "$HOME/.config/systemd/user/agy-sync.service"
    systemctl --user daemon-reload >/dev/null 2>&1 || true
    echo "Removed Linux systemd user service: agy-sync.service"
  fi
  echo "User configuration and Antigravity data under ~/.gemini/ were preserved."
  exit 0
fi

mkdir -p "$SYNC_DIR"
cp "$SCRIPT_DIR/agy_sync.py" "$SYNC_DIR/agy_sync.py"
chmod +x "$SYNC_DIR/agy_sync.py"

if [[ ! -f "$SYNC_DIR/config.json" ]]; then
  cp "$SCRIPT_DIR/config.example.json" "$SYNC_DIR/config.json"
  echo "Created starter config: $SYNC_DIR/config.json"
  echo "IMPORTANT: Edit $SYNC_DIR/config.json or run '$PY_BIN $SYNC_DIR/agy_sync.py --init' before starting sync."
else
  echo "Keeping existing config: $SYNC_DIR/config.json"
fi

if [[ "$WITH_PLUGIN" -eq 1 ]]; then
  mkdir -p "$PLUGIN_DIR/skills/agy-sync" "$PLUGIN_DIR/skills/sync" "$PLUGIN_DIR/skills/sync-apply" "$PLUGIN_DIR/scripts"
  cp "$SCRIPT_DIR/plugin.json" "$PLUGIN_DIR/plugin.json"
  cp "$SCRIPT_DIR/hooks.json" "$PLUGIN_DIR/hooks.json"
  cp "$SCRIPT_DIR/scripts/pre_invocation_hook.py" "$PLUGIN_DIR/scripts/pre_invocation_hook.py"
  chmod +x "$PLUGIN_DIR/scripts/pre_invocation_hook.py"
  cp "$SCRIPT_DIR/skills/agy-sync/SKILL.md" "$PLUGIN_DIR/skills/agy-sync/SKILL.md"
  cp "$SCRIPT_DIR/skills/sync/SKILL.md" "$PLUGIN_DIR/skills/sync/SKILL.md"
  cp "$SCRIPT_DIR/skills/sync-apply/SKILL.md" "$PLUGIN_DIR/skills/sync-apply/SKILL.md"
  echo "Installed Antigravity Plugin (with /sync, /sync-apply, /agy-sync & PreInvocation guard hook) to $PLUGIN_DIR"
fi

if [[ "$OS_NAME" == "Darwin" ]]; then
  PLIST_DIR="$HOME/Library/LaunchAgents"
  PLIST_PATH="${PLIST_DIR}/${LABEL}.plist"
  mkdir -p "$PLIST_DIR"
  cat > "$PLIST_PATH" <<EOF
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>${LABEL}</string>
  <key>ProgramArguments</key>
  <array>
    <string>${PY_BIN}</string>
    <string>${SYNC_DIR}/agy_sync.py</string>
    <string>--daemon</string>
  </array>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
  <key>ThrottleInterval</key>
  <integer>60</integer>
  <key>ProcessType</key>
  <string>Background</string>
  <key>EnvironmentVariables</key>
  <dict>
    <key>PATH</key>
    <string>/opt/homebrew/bin:/usr/local/bin:/usr/bin:/bin:/usr/sbin:/sbin</string>
  </dict>
  <key>StandardOutPath</key>
  <string>${SYNC_DIR}/sync.log</string>
  <key>StandardErrorPath</key>
  <string>${SYNC_DIR}/sync.log</string>
</dict>
</plist>
EOF
  launchctl bootout "gui/$(id -u)/${LABEL}" >/dev/null 2>&1 || true
  launchctl bootstrap "gui/$(id -u)" "$PLIST_PATH"
  launchctl kickstart -k "gui/$(id -u)/${LABEL}" >/dev/null 2>&1 || true
  echo "Installed and started macOS LaunchAgent: $PLIST_PATH"
elif [[ "$OS_NAME" == "Linux" ]]; then
  UNIT_DIR="$HOME/.config/systemd/user"
  UNIT_PATH="${UNIT_DIR}/agy-sync.service"
  mkdir -p "$UNIT_DIR"
  cat > "$UNIT_PATH" <<EOF
[Unit]
Description=agy-sync Antigravity Multi-Device Sync Daemon
After=network-online.target

[Service]
Type=simple
ExecStart=${PY_BIN} ${SYNC_DIR}/agy_sync.py --daemon
Restart=always
RestartSec=60

[Install]
WantedBy=default.target
EOF
  systemctl --user daemon-reload
  systemctl --user enable --now agy-sync.service
  echo "Installed and started systemd user service: $UNIT_PATH"
else
  echo "Installed script to $SYNC_DIR/agy_sync.py. Start manually with: $PY_BIN $SYNC_DIR/agy_sync.py --daemon"
fi

echo "Done! Check live status with: $PY_BIN $SYNC_DIR/agy_sync.py --status"
