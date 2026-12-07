#!/usr/bin/env bash
# Runs ON THE VM after every GitHub push (called by the workflow). Safe to re-run.
set -euo pipefail
cd "$(dirname "$0")"
APP="$(pwd)"
ME="$(whoami)"

# --- one-time system bits -------------------------------------------------
# NEEDRESTART_MODE=l = never auto-restart other services (CWR, redis) during apt installs
APT="sudo env DEBIAN_FRONTEND=noninteractive NEEDRESTART_MODE=l apt-get"
if ! command -v ffmpeg >/dev/null || ! python3 -c "import venv, ensurepip" 2>/dev/null; then
  $APT update -y
  $APT install -y ffmpeg python3-venv python3-pip
fi
if ! command -v crontab >/dev/null; then
  $APT install -y cron
  sudo systemctl enable --now cron
fi
if ! swapon --show | grep -q .; then   # VM OOM'd before — add swap if there is none
  sudo fallocate -l 2G /swapfile && sudo chmod 600 /swapfile && sudo mkswap /swapfile && sudo swapon /swapfile
  grep -q '^/swapfile' /etc/fstab || echo '/swapfile none swap sw 0 0' | sudo tee -a /etc/fstab >/dev/null
fi

# --- python deps ----------------------------------------------------------
[ -d venv ] || python3 -m venv venv
venv/bin/pip install -q -U pip
venv/bin/pip install -q -r requirements.txt
venv/bin/pip install -q -U yt-dlp
mkdir -p cookies

# --- .env (created once, never overwritten) --------------------------------
if [ ! -f .env ]; then
cat > .env <<'EOF'
REDIS_URL=redis://localhost:6379
DL_REDIS_DB=5
BOT_TOKEN_YOUTUBE=
BOT_TOKEN_INSTAGRAM=
BOT_TOKEN_TIKTOK=
BOT_TOKEN_FACEBOOK=
BOT_TOKEN_TWITTER=
BOT_TOKEN_PINTEREST=
BOT_TOKEN_VK=
BOT_TOKEN_REDGIFS=
ADMIN_BOT_TOKEN=
ADMIN_IDS=
MAX_CONCURRENT=2
MAX_FILE_MB=49
MAX_HEIGHT=720
EOF
chmod 600 .env
echo "Created $APP/.env — fill in your tokens, then re-run the deploy."
fi

# --- systemd template (one unit, one instance per bot file) ------------------
sudo tee /etc/systemd/system/dlbot@.service >/dev/null <<EOF
[Unit]
Description=Downloader bot %i
After=network-online.target
Wants=network-online.target

[Service]
User=$ME
WorkingDirectory=$APP
EnvironmentFile=$APP/.env
ExecStart=$APP/venv/bin/python $APP/main.py %i
Restart=always
RestartSec=5
MemoryHigh=380M
MemoryMax=500M
Nice=10
PrivateTmp=true

[Install]
WantedBy=multi-user.target
EOF
sudo systemctl daemon-reload

# --- start every bot that has a token, stop the rest ---------------------------
set -a; . ./.env; set +a
declare -A TOKENS=(
  [youtube]="${BOT_TOKEN_YOUTUBE:-}"     [instagram]="${BOT_TOKEN_INSTAGRAM:-}"
  [tiktok]="${BOT_TOKEN_TIKTOK:-}"       [facebook]="${BOT_TOKEN_FACEBOOK:-}"
  [twitter]="${BOT_TOKEN_TWITTER:-}"     [pinterest]="${BOT_TOKEN_PINTEREST:-}"
  [vk]="${BOT_TOKEN_VK:-}"           [redgifs]="${BOT_TOKEN_REDGIFS:-}"
  [admin]="${ADMIN_BOT_TOKEN:-}"
)
for name in "${!TOKENS[@]}"; do
  if [ -n "${TOKENS[$name]}" ]; then
    sudo systemctl enable "dlbot@$name" >/dev/null 2>&1 || true
    sudo systemctl restart "dlbot@$name"
    echo "✅ $name running"
  else
    sudo systemctl disable --now "dlbot@$name" >/dev/null 2>&1 || true
    echo "⏭  $name skipped (no token)"
  fi
done

# --- daily yt-dlp refresh (platforms break it constantly) -------------------
( crontab -l 2>/dev/null | grep -v '# dlbots-ytdlp' || true
  echo "0 4 * * * $APP/venv/bin/pip install -q -U yt-dlp && sudo systemctl restart 'dlbot@*' # dlbots-ytdlp"
) | crontab -
echo "Deploy done ✅"
