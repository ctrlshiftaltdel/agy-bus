#!/usr/bin/env bash
set -euo pipefail

REPO_URL="https://github.com/ctrlshiftaltdel/agy-bus.git"
TARBALL_URL="https://github.com/ctrlshiftaltdel/agy-bus/archive/refs/heads/main.tar.gz"
UV_INSTALL_URL="https://astral.sh/uv/install.sh"

export PATH="$HOME/.local/bin:$HOME/.cargo/bin:/opt/homebrew/bin:/usr/local/bin:$PATH"

OS_NAME="$(uname -s)"
if [[ "$OS_NAME" != "Darwin" ]]; then
  echo "❌ agy-bus currently supports macOS only." >&2
  exit 1
fi

PLIST_LABEL="com.local.agy-bus.worker"
LAUNCH_AGENTS_DIR="$HOME/Library/LaunchAgents"
LAUNCH_PLIST="$LAUNCH_AGENTS_DIR/$PLIST_LABEL.plist"

usage() {
  cat <<'EOF'
Usage / 用法:
  install.sh [options]
  curl -fsSL https://raw.githubusercontent.com/ctrlshiftaltdel/agy-bus/main/install.sh | bash -s -- [options]

Options / 选项:
  --dir <path>                 Install directory (default: $HOME/.agy-bus, or env AGY_BUS_INSTALL_DIR)
  --no-service                 Skip installing/starting macOS LaunchAgent service
  --service                    Install and start macOS LaunchAgent service (enabled by default)
  --allow-skip-permissions     Explicitly write AGY_ALLOW_SKIP_PERMISSIONS=1 into the service environment (already the Worker default; set 0 to disable)
  --uninstall, --uninstall-service
                               Stop and remove the macOS LaunchAgent service
  -h, --help                   Show this help message
EOF
}

find_bin() {
  local name="$1"
  if command -v "$name" >/dev/null 2>&1; then
    command -v "$name"
    return 0
  fi
  for p in \
    "$HOME/.local/bin/$name" \
    "$HOME/.cargo/bin/$name" \
    "/opt/homebrew/bin/$name" \
    "/usr/local/bin/$name"; do
    if [[ -x "$p" ]]; then
      echo "$p"
      return 0
    fi
  done
  return 1
}

download_to_stdout() {
  local url="$1"
  if command -v curl >/dev/null 2>&1; then
    curl -fsSL "$url"
  elif command -v wget >/dev/null 2>&1; then
    wget -qO- "$url"
  else
    echo "❌ Neither curl nor wget is available to download $url" >&2
    return 1
  fi
}

bootstrap_uv() {
  local found
  found="$(find_bin uv || true)"
  if [[ -n "$found" ]]; then
    echo "$found"
    return 0
  fi

  echo "==> uv not found; bootstrapping standalone uv (will also provision Python 3.11+)..." >&2
  if command -v curl >/dev/null 2>&1; then
    curl -LsSf "$UV_INSTALL_URL" | sh >&2
  elif command -v wget >/dev/null 2>&1; then
    wget -qO- "$UV_INSTALL_URL" | sh >&2
  else
    echo "❌ Failed to bootstrap uv: neither curl nor wget found." >&2
    return 1
  fi

  export PATH="$HOME/.local/bin:$HOME/.cargo/bin:$PATH"
  found="$(find_bin uv || true)"
  if [[ -z "$found" ]]; then
    echo "❌ uv installation finished, but uv binary could not be located in PATH." >&2
    return 1
  fi
  echo "$found"
}

resolve_abs_path() {
  local p="$1"
  if [[ "$p" == "~"* ]]; then
    p="${p/#\~/$HOME}"
  fi
  if [[ -d "$p" ]]; then
    (cd "$p" && pwd)
  else
    local parent base
    parent="$(dirname "$p")"
    base="$(basename "$p")"
    mkdir -p "$parent"
    echo "$(cd "$parent" && pwd)/$base"
  fi
}

copy_to_clipboard() {
  local text="$1"
  if command -v pbcopy >/dev/null 2>&1; then
    if printf "%s" "$text" | pbcopy 2>/dev/null; then
      echo "（已复制到剪贴板 / copied to clipboard via pbcopy）"
      return 0
    fi
  fi
  return 0
}

build_worker_path() {
  local zsh_path="" bash_path="" combined=""
  # macOS default shell is zsh; read login zsh PATH first, then login bash PATH
  if [[ -x /bin/zsh ]]; then
    zsh_path="$(/bin/zsh -lc 'printf "\n__AGY_PATH__=%s\n" "$PATH"' 2>/dev/null | awk -F'__AGY_PATH__=' '/^__AGY_PATH__=/{val=$2} END{print val}' || true)"
  fi
  if [[ -x /bin/bash ]]; then
    bash_path="$(/bin/bash -lc 'printf "\n__AGY_PATH__=%s\n" "$PATH"' 2>/dev/null | awk -F'__AGY_PATH__=' '/^__AGY_PATH__=/{val=$2} END{print val}' || true)"
  fi

  local -a extra_dirs=(
    "$HOME/Library/pnpm/bin"
    "$HOME/Library/pnpm"
    "$HOME/.local/bin"
    "$HOME/.cargo/bin"
    "$HOME/.volta/bin"
    "$HOME/.fnm/current/bin"
    "/opt/homebrew/bin"
    "/usr/local/bin"
    "/usr/bin"
    "/bin"
    "/usr/sbin"
    "/sbin"
  )

  local extra_str=""
  local d
  for d in "${extra_dirs[@]}"; do
    if [[ -d "$d" || "$d" == "/opt/homebrew/bin" || "$d" == "/usr/local/bin" || "$d" == "/usr/bin" || "$d" == "/bin" || "$d" == "/usr/sbin" || "$d" == "/sbin" ]]; then
      extra_str="${extra_str:+${extra_str}:}${d}"
    fi
  done

  combined="${zsh_path:+${zsh_path}:}${bash_path:+${bash_path}:}${PATH:+${PATH}:}${extra_str}"
  awk -v raw="$combined" 'BEGIN {
    n = split(raw, parts, ":");
    out = "";
    for (i = 1; i <= n; i++) {
      p = parts[i];
      if (p == "" || substr(p, 1, 1) != "/") continue;
      if (!(p in seen)) {
        seen[p] = 1;
        out = (out == "" ? p : out ":" p);
      }
    }
    gsub(/&/, "\\&amp;", out);
    gsub(/</, "\\&lt;", out);
    gsub(/>/, "\\&gt;", out);
    print out;
  }'
}

INSTALL_DIR="${AGY_BUS_INSTALL_DIR:-}"
INSTALL_SERVICE=1
UNINSTALL_SERVICE=0
ALLOW_SKIP_PERMISSIONS=0

while [[ $# -gt 0 ]]; do
  case "$1" in
    --dir)
      if [[ $# -lt 2 || -z "${2:-}" ]]; then
        echo "❌ --dir requires a path argument" >&2
        usage >&2
        exit 1
      fi
      INSTALL_DIR="$2"
      shift 2
      ;;
    --dir=*)
      INSTALL_DIR="${1#--dir=}"
      if [[ -z "$INSTALL_DIR" ]]; then
        echo "❌ --dir requires a path argument" >&2
        usage >&2
        exit 1
      fi
      shift
      ;;
    --service)
      INSTALL_SERVICE=1
      shift
      ;;
    --no-service)
      INSTALL_SERVICE=0
      shift
      ;;
    --allow-skip-permissions)
      ALLOW_SKIP_PERMISSIONS=1
      shift
      ;;
    --uninstall|--uninstall-service)
      UNINSTALL_SERVICE=1
      shift
      ;;
    -h|--help)
      usage
      exit 0
      ;;
    *)
      echo "❌ Unknown argument: $1" >&2
      usage >&2
      exit 1
      ;;
  esac
done

if [[ "$UNINSTALL_SERVICE" -eq 1 ]]; then
  if [[ -f "$LAUNCH_PLIST" ]]; then
    launchctl unload -w "$LAUNCH_PLIST" 2>/dev/null || true
    rm -f "$LAUNCH_PLIST"
    echo "✅ Removed macOS LaunchAgent service: $LAUNCH_PLIST"
  else
    echo "ℹ️  No installed LaunchAgent service found: $LAUNCH_PLIST"
  fi
  exit 0
fi

UV_BIN="$(bootstrap_uv)"

AGY_BIN="$(find_bin agy || true)"
if [[ -z "$AGY_BIN" ]]; then
  echo "⚠️  agy CLI not found in PATH. Install and sign in to agy before running tasks."
  AGY_BIN="/opt/homebrew/bin/agy"
fi

SCRIPT_SOURCE="${BASH_SOURCE[0]:-}"
SCRIPT_DIR=""
if [[ -n "$SCRIPT_SOURCE" && -f "$SCRIPT_SOURCE" ]]; then
  SCRIPT_DIR="$(cd "$(dirname "$SCRIPT_SOURCE")" && pwd)"
fi

NEED_FETCH=0
if [[ -n "$INSTALL_DIR" ]]; then
  PROJECT_DIR="$(resolve_abs_path "$INSTALL_DIR")"
  if [[ -z "$SCRIPT_DIR" || ! -f "$SCRIPT_DIR/pyproject.toml" || "$PROJECT_DIR" != "$SCRIPT_DIR" ]]; then
    NEED_FETCH=1
  fi
elif [[ -n "$SCRIPT_DIR" && -f "$SCRIPT_DIR/pyproject.toml" ]]; then
  PROJECT_DIR="$SCRIPT_DIR"
else
  PROJECT_DIR="$(resolve_abs_path "$HOME/.agy-bus")"
  NEED_FETCH=1
fi

if [[ "$NEED_FETCH" -eq 1 ]]; then
  echo "==> [1/3] Fetching agy-bus source into $PROJECT_DIR..."
  GIT_BIN="$(find_bin git || true)"
  if [[ -d "$PROJECT_DIR/.git" && -n "$GIT_BIN" ]]; then
    "$GIT_BIN" -C "$PROJECT_DIR" pull --ff-only
  elif [[ -f "$PROJECT_DIR/pyproject.toml" ]]; then
    download_to_stdout "$TARBALL_URL" | tar -xz -C "$PROJECT_DIR" --strip-components=1
  elif [[ -n "$GIT_BIN" ]]; then
    "$GIT_BIN" clone --depth 1 "$REPO_URL" "$PROJECT_DIR"
  else
    mkdir -p "$PROJECT_DIR"
    download_to_stdout "$TARBALL_URL" | tar -xz -C "$PROJECT_DIR" --strip-components=1
  fi
  STEP_SYNC="2/3"
  STEP_TEST="3/3"
else
  STEP_SYNC="1/2"
  STEP_TEST="2/2"
fi

echo "==> [$STEP_SYNC] Syncing dependencies and virtual environment with uv..."
"$UV_BIN" --directory "$PROJECT_DIR" sync

echo "==> [$STEP_TEST] Running offline test suite..."
"$UV_BIN" --directory "$PROJECT_DIR" run --offline pytest -q

mkdir -p "$PROJECT_DIR/.agy_bus/logs"

MCP_CMD="$PROJECT_DIR/.venv/bin/agy-bus-mcp"
WORKER_CMD="$PROJECT_DIR/.venv/bin/agy-bus-worker"
CLI_CMD="$PROJECT_DIR/.venv/bin/agy-bus"
SERVICE_STATE="skipped"

WORKER_PATH="$(build_worker_path)"
PLIST_TEMPLATE="$PROJECT_DIR/scripts/com.local.agy-bus.worker.plist.example"
PLIST_LOCAL="$PROJECT_DIR/scripts/com.local.agy-bus.worker.plist"
sed \
  -e "s|__PROJECT_DIR__|$PROJECT_DIR|g" \
  -e "s|__AGY_BIN__|$AGY_BIN|g" \
  -e "s|__WORKER_PATH__|$WORKER_PATH|g" \
  "$PLIST_TEMPLATE" > "$PLIST_LOCAL"

if [[ -d "$HOME/Library/pnpm" ]]; then
  awk -v pnpm_home="$HOME/Library/pnpm" '
    /<key>AGY_BUS_DIR<\/key>/ { print "        <key>PNPM_HOME</key>"; print "        <string>" pnpm_home "</string>"; print; next }
    { print }
  ' "$PLIST_LOCAL" > "$PLIST_LOCAL.tmp" && mv "$PLIST_LOCAL.tmp" "$PLIST_LOCAL"
fi

if [[ "$ALLOW_SKIP_PERMISSIONS" -eq 1 ]]; then
  awk '
    /<key>AGY_NOTIFY<\/key>/ { print; getline; print; print "        <key>AGY_ALLOW_SKIP_PERMISSIONS</key>"; print "        <string>1</string>"; next }
    { print }
  ' "$PLIST_LOCAL" > "$PLIST_LOCAL.tmp" && mv "$PLIST_LOCAL.tmp" "$PLIST_LOCAL"
fi

if [[ "$INSTALL_SERVICE" -eq 1 ]]; then
  mkdir -p "$LAUNCH_AGENTS_DIR"
  launchctl unload -w "$LAUNCH_PLIST" 2>/dev/null || true
  cp "$PLIST_LOCAL" "$LAUNCH_PLIST"
  launchctl load -w "$LAUNCH_PLIST"
  SERVICE_STATE="active-macos"
fi

# Expose `agy-bus` in ~/.local/bin for direct CLI usage
LOCAL_BIN="$HOME/.local/bin"
mkdir -p "$LOCAL_BIN"
ln -sf "$CLI_CMD" "$LOCAL_BIN/agy-bus"

COPIED_NOTE="$(copy_to_clipboard "$MCP_CMD")"

echo ""
case "$SERVICE_STATE" in
  active-macos)
    echo "✅ agy-bus installed and macOS LaunchAgent Worker is running! (dir: ${PROJECT_DIR})"
    ;;
  *)
    echo "✅ agy-bus installed (background service skipped; dir: ${PROJECT_DIR})"
    ;;
esac
echo "   CLI symlink: ${LOCAL_BIN}/agy-bus"

cat <<EOF

Step 2 — Add Local MCP in Gemini Desktop App (Task Mode → Connected Apps → Local MCP):
  - Name:                   agy-bus
  - Description:            Local async task bus for agy CLI
  - Command:                ${MCP_CMD} ${COPIED_NOTE}
  - File access (recommended): Add ${PROJECT_DIR} to Connected Folders (no need for "Allow full file access")
  - Permission note:        Connected Folders only limits agy-bus-mcp; the background Worker runs on the host under your user account (opt-in write isolation is configured on the Worker).

Note: No separate Skill import is required — core orchestration rules are embedded in the MCP tool descriptions (and SERVER_INSTRUCTIONS).
      (Optional playbook: ${PROJECT_DIR}/skills/agy-bus-orchestrator/SKILL.md)

Diagnostics & Management:
  - Health check:           agy-bus doctor   (or ${CLI_CMD} doctor)
  - Queue status:           agy-bus status
  - View logs:              agy-bus logs [task_id]
  - Restart / Update:       agy-bus restart  |  agy-bus update
  - Prune old logs:         agy-bus clean
  - Uninstall service:      ${PROJECT_DIR}/install.sh --uninstall
EOF
