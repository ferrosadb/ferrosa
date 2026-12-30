#!/usr/bin/env bash
# Copyright (C) 2026, Ferrosa, Inc.
#
# Licensed under the Apache License, Version 2.0 (the "License");
# you may not use this file except in compliance with the License.
# You may obtain a copy of the License at
#
#     https://www.apache.org/licenses/LICENSE-2.0
#
# Unless required by applicable law or agreed to in writing, software
# distributed under the License is distributed on an "AS IS" BASIS,
# WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
# See the License for the specific language governing permissions and
# limitations under the License.

# ferrosa installer — fetches a release tarball, installs to ~/.ferrosa,
# offers system-service registration and admin-password setup.
#
# It is idempotent: re-running upgrades an existing install in place. When the
# resolved version already matches what's installed it does nothing (use
# --force to reinstall).
#
# Channels:
#   stable  (default) — the latest release a maintainer has promoted (GitHub
#                       "latest"). Resolves via /releases/latest.
#   nightly           — the newest published release, including the prereleases
#                       cut automatically each night. Resolves via /releases.
#
# Usage:
#   curl -fsSL https://www.ferrosa.ai/install.sh | bash
#   curl -fsSL https://www.ferrosa.ai/install.sh | bash -s -- --channel nightly
#   curl -fsSL https://www.ferrosa.ai/install.sh | bash -s -- --version v0.16.0 --no-service
set -euo pipefail

REPO="ferrosadb/ferrosa"
RELEASE_HOST="https://github.com/${REPO}/releases"
INSTALL_ROOT="${HOME}/.ferrosa"
BIN_DIR="${INSTALL_ROOT}/bin"
CONFIG_DIR="${INSTALL_ROOT}/config"
DATA_DIR="${INSTALL_ROOT}/data"
LOG_DIR="${INSTALL_ROOT}/logs"
VERSION_STAMP="${INSTALL_ROOT}/.version"

VERSION=""
CHANNEL="stable"   # stable|nightly
FORCE="no"
WANT_SERVICE=""    # ask|yes|no
WANT_PASSWORD=""   # ask|yes|no
# Install from a local release tarball instead of downloading from GitHub.
# Used by the install smoke test (and devs) to exercise THIS script against a
# just-built binary before it is published. Honors the `FERROSA_INSTALL_TARBALL`
# env var or the `--tarball <path>` flag; requires `--version <label>`.
LOCAL_TARBALL="${FERROSA_INSTALL_TARBALL:-}"

# ---------- arg parsing ----------
while [ $# -gt 0 ]; do
  case "$1" in
    --version)      VERSION="$2"; shift 2 ;;
    --channel)      CHANNEL="$2"; shift 2 ;;
    --tarball)      LOCAL_TARBALL="$2"; shift 2 ;;
    --force)        FORCE="yes"; shift ;;
    --no-service)   WANT_SERVICE="no"; shift ;;
    --service)      WANT_SERVICE="yes"; shift ;;
    --no-password)  WANT_PASSWORD="no"; shift ;;
    --password)     WANT_PASSWORD="yes"; shift ;;
    -h|--help)
      cat <<EOF
ferrosa installer
  --version <tag>            install a specific tag (overrides --channel)
  --channel stable|nightly   release channel (default: stable)
  --force                    reinstall even if already up to date
  --service / --no-service   enable or skip system-service install
  --password / --no-password prompt for or skip admin-password setup
EOF
      exit 0 ;;
    *) echo "unknown flag: $1" >&2; exit 2 ;;
  esac
done

case "$CHANNEL" in
  stable|nightly) ;;
  *) echo "error: --channel must be 'stable' or 'nightly'" >&2; exit 2 ;;
esac

say() { printf ':: %s\n' "$*" >&2; }
die() { printf 'error: %s\n' "$*" >&2; exit 1; }

# ---------- platform detect ----------
detect_target() {
  local os arch
  os=$(uname -s); arch=$(uname -m)
  case "$os/$arch" in
    Darwin/arm64)              echo "aarch64-apple-darwin" ;;
    Darwin/x86_64)
      die "Intel macOS is not supported in v0.x. Please build from source: https://github.com/ferrosadb/ferrosa#building" ;;
    Linux/x86_64)              echo "x86_64-unknown-linux-musl" ;;
    Linux/aarch64|Linux/arm64) echo "aarch64-unknown-linux-musl" ;;
    *) die "unsupported platform: $os/$arch" ;;
  esac
}
TARGET=$(detect_target)

# ---------- resolve the tag to install ----------
# stable  -> /releases/latest (only non-prerelease, maintainer-promoted)
# nightly -> /releases (newest published, includes nightly prereleases)
#
# Prints nothing if the channel has no release. A server that does not answer
# is another problem, so it ends the installer with its own message.
resolve_channel_tag() {
  local answer
  case "$CHANNEL" in
    stable)
      # This page redirects to .../releases/tag/<tag>. The API would say the same,
      # but it refuses an address after 60 requests an hour, and an office or a CI
      # provider shares one address.
      answer=$(curl -fsSL -o /dev/null -w '%{url_effective}' "${RELEASE_HOST}/latest") \
        || die "cannot reach ${RELEASE_HOST}/latest. Try again, or name a release with --version <tag>"
      case "${answer##*/}" in
        v[0-9]*) printf '%s\n' "${answer##*/}" ;;
      esac ;;
    nightly)
      # Only the API lists prereleases.
      answer=$(curl -fsSL "https://api.github.com/repos/${REPO}/releases?per_page=1") \
        || die "the GitHub API did not list the releases. It allows 60 requests an hour from one address. Try again later, or name a release with --version <tag>"
      sed -n '/"tag_name"/{s/.*"tag_name": *"\([^"]*\)".*/\1/p;q;}' <<<"$answer" ;;
  esac
}

if [ -z "$VERSION" ]; then
  [ -z "$LOCAL_TARBALL" ] || die "--tarball requires an explicit --version <label>"
  VERSION=$(resolve_channel_tag) || exit 1
  [ -n "$VERSION" ] || die "no ${CHANNEL} release found at ${RELEASE_HOST}"
  say "resolved ${CHANNEL} channel to ${VERSION}"
fi

# ---------- idempotency: compare against what's installed ----------
read_installed_version() {
  if [ -f "$VERSION_STAMP" ]; then
    cat "$VERSION_STAMP"
  elif [ -x "${BIN_DIR}/ferrosa-ctl" ]; then
    # Best-effort fallback for installs predating the version stamp. The main
    # `ferrosa` binary boots the server on any args (no --version); ferrosa-ctl
    # has a clean --version that prints "ferrosa-ctl X.Y.Z".
    "${BIN_DIR}/ferrosa-ctl" --version 2>/dev/null | awk 'NR==1{print "v"$NF}'
  fi
}

# Is ferrosa already registered as a user service?
service_registered() {
  case "$(uname -s)" in
    Darwin) [ -f "$HOME/Library/LaunchAgents/com.ferrosadb.ferrosa.plist" ] ;;
    Linux)  [ -f "$HOME/.config/systemd/user/ferrosa.service" ] ;;
  esac
}
INSTALLED_VERSION="$(read_installed_version || true)"
IS_UPGRADE="no"; [ -n "$INSTALLED_VERSION" ] && IS_UPGRADE="yes"

if [ "$INSTALLED_VERSION" = "$VERSION" ] && [ "$FORCE" = "no" ]; then
  if [ "$WANT_SERVICE" != "yes" ] || service_registered; then
    say "ferrosa ${VERSION} is already installed (up to date); use --force to reinstall"
    exit 0
  fi
  # --service on an install that has none: the service files are in the tarball.
  say "ferrosa ${VERSION} is already installed; registering the service"
elif [ "$IS_UPGRADE" = "yes" ]; then
  say "upgrading ferrosa ${INSTALLED_VERSION} -> ${VERSION}"
fi

TARBALL="ferrosa-${VERSION}-${TARGET}.tar.gz"
URL="${RELEASE_HOST}/download/${VERSION}/${TARBALL}"
SUMS_URL="${RELEASE_HOST}/download/${VERSION}/SHA256SUMS"

# ---------- obtain the tarball (download, or use a local build) + verify ----------
TMP=$(mktemp -d)
trap 'rm -rf "$TMP"' EXIT
if [ -n "$LOCAL_TARBALL" ]; then
  [ -f "$LOCAL_TARBALL" ] || die "local tarball not found: $LOCAL_TARBALL"
  say "installing from local tarball $LOCAL_TARBALL (skipping download + checksum)"
  cp "$LOCAL_TARBALL" "$TMP/$TARBALL"
else
  say "downloading $TARBALL"
  curl -fsSL --output "$TMP/$TARBALL" "$URL"
  curl -fsSL --output "$TMP/SHA256SUMS" "$SUMS_URL"

  say "verifying SHA256"
  # Minimal Linux systems have sha256sum; macOS has shasum.
  if command -v sha256sum >/dev/null; then SHA256="sha256sum"
  elif command -v shasum >/dev/null; then SHA256="shasum -a 256"
  else die "neither sha256sum nor shasum is installed; cannot verify the download"
  fi
  ( cd "$TMP" && grep "$TARBALL" SHA256SUMS | $SHA256 -c - ) \
    || die "checksum verification FAILED"
fi

# ---------- install layout ----------
say "installing to $INSTALL_ROOT"
mkdir -p "$BIN_DIR" "$CONFIG_DIR" "$DATA_DIR" "$LOG_DIR"
tar -xzf "$TMP/$TARBALL" -C "$TMP"

# Copy beside the old binary, then rename over it. Writing into the old file
# fails on Linux while the server runs ("Text file busy"), and makes macOS kill
# the running server. After a rename the server keeps the old file until it
# restarts.
install_binary() {
  cp "$TMP/$1" "$BIN_DIR/.$1.new"
  chmod 755 "$BIN_DIR/.$1.new"
  mv -f "$BIN_DIR/.$1.new" "$BIN_DIR/$1"
}
install_binary ferrosa
install_binary ferrosa-ctl

# Record the installed version so the next run is idempotent.
printf '%s\n' "$VERSION" > "$VERSION_STAMP"

if [ ! -f "$CONFIG_DIR/ferrosa.toml" ]; then
  cp "$TMP/config/ferrosa.example.toml" "$CONFIG_DIR/ferrosa.toml"
  say "wrote default config to $CONFIG_DIR/ferrosa.toml"
else
  say "kept existing $CONFIG_DIR/ferrosa.toml"
fi

# ---------- service registration ----------
prompt_yes() {
  local q="$1" a
  read -r -p "$q [y/N] " a < /dev/tty
  case "${a:-N}" in y|Y|yes|Yes|YES) return 0 ;; *) return 1 ;; esac
}

register_macos() {
  local plist="$HOME/Library/LaunchAgents/com.ferrosadb.ferrosa.plist"
  mkdir -p "$(dirname "$plist")"
  sed "s|__HOME__|$HOME|g" "$TMP/launchd/com.ferrosadb.ferrosa.plist" > "$plist"
  # Registration must survive the bootout/bootstrap race, and must not report a
  # success it did not get -- see launchd/register-agent.sh for why.
  . "$TMP/launchd/register-agent.sh"
  register_launchd_agent com.ferrosadb.ferrosa "$plist" || {
    echo "launchd: could not register com.ferrosadb.ferrosa" >&2
    return 1
  }
  say "launchd: com.ferrosadb.ferrosa loaded; will start now and on every login"
}

register_linux() {
  local unit="$HOME/.config/systemd/user/ferrosa.service"
  mkdir -p "$(dirname "$unit")"
  cp "$TMP/systemd/ferrosa.service" "$unit"
  systemctl --user daemon-reload
  # `enable --now` leaves a running server alone, so an upgrade would keep the
  # old version in memory. restart also starts a stopped service.
  systemctl --user enable ferrosa.service
  systemctl --user restart ferrosa.service
  if command -v loginctl >/dev/null; then
    loginctl enable-linger "$USER" 2>/dev/null \
      && say "systemd: lingering enabled (boot-time start without login)"
  fi
  say "systemd: ferrosa.service enabled and started"
}

do_service() {
  case "$(uname -s)" in
    Darwin) register_macos ;;
    Linux)  register_linux ;;
  esac
}

# On upgrade, restart an already-registered service so the new binary is the
# one actually running (the path is unchanged, so the old process keeps the
# old inode until restarted).
restart_service_if_present() {
  case "$(uname -s)" in
    Darwin)
      local plist="$HOME/Library/LaunchAgents/com.ferrosadb.ferrosa.plist"
      [ -f "$plist" ] || return 0
      if launchctl kickstart -k "gui/$(id -u)/com.ferrosadb.ferrosa"; then
        say "restarted launchd service to apply the upgrade"
      else
        say "WARNING: could not restart the launchd service; it is stopped or runs the old version"
      fi ;;
    Linux)
      local unit="$HOME/.config/systemd/user/ferrosa.service"
      [ -f "$unit" ] || return 0
      if systemctl --user restart ferrosa.service; then
        say "restarted systemd --user service to apply the upgrade"
      else
        say "WARNING: could not restart ferrosa.service; it is stopped or runs the old version"
      fi ;;
  esac
}

# Explicit flags always win. Otherwise: prompt on a fresh install, and on an
# upgrade quietly restart an existing service without re-prompting.
case "$WANT_SERVICE" in
  yes) do_service ;;
  no)  : ;;
  "")
    if [ "$IS_UPGRADE" = "yes" ]; then
      restart_service_if_present
    else
      prompt_yes "Register ferrosa as a user service (autostart on login)?" \
        && do_service
    fi ;;
esac

# ---------- wait for port 9042 ----------
wait_for_cql() {
  local host="${1:-127.0.0.1}" port="${2:-9042}"
  for _ in $(seq 1 30); do
    if (echo > "/dev/tcp/$host/$port") 2>/dev/null; then return 0; fi
    sleep 1
  done
  return 1
}

# ---------- password setup ----------
do_password() {
  if ! wait_for_cql 127.0.0.1 9042; then
    say "ferrosa not reachable on 127.0.0.1:9042 yet — skipping password setup"
    say "run later: $BIN_DIR/ferrosa-ctl auth set-password"
    return
  fi
  # Under `curl … | bash` this script's stdin is the pipe, not a terminal, so
  # ferrosa-ctl's masked prompt (rpassword reads stdin) can't disable echo —
  # the password echoes in cleartext and the read never completes (hang). Bind
  # the controlling terminal explicitly so the prompt + confirmation work.
  if [ ! -r /dev/tty ]; then
    say "no controlling terminal — skipping interactive password setup"
    say "run later from a terminal: $BIN_DIR/ferrosa-ctl auth set-password --user ferrosa_admin"
    return
  fi
  say "set ferrosa_admin password (current default: ferrosa_admin)"
  # Exact flag shape pinned to the auth set-password CLI from PR (Task #8 re-brief)
  "$BIN_DIR/ferrosa-ctl" auth set-password --user ferrosa_admin < /dev/tty
}

# Password is a first-install concern. On upgrade we never re-prompt (the
# admin already has a password) unless --password was passed explicitly.
case "$WANT_PASSWORD" in
  yes) do_password ;;
  no)  : ;;
  "")
    if [ "$IS_UPGRADE" = "yes" ]; then
      :
    else
      prompt_yes "Set the ferrosa_admin password now?" && do_password
    fi ;;
esac

# ---------- finish ----------
cat <<EOF >&2

ferrosa $VERSION installed (${CHANNEL} channel).

  binaries: $BIN_DIR
  config:   $CONFIG_DIR/ferrosa.toml
  data:     $DATA_DIR
  logs:     $LOG_DIR

Add to your shell profile:
  export PATH="\$HOME/.ferrosa/bin:\$PATH"

If you didn't register a service, run manually:
  FERROSA_CONFIG="$CONFIG_DIR/ferrosa.toml" "$BIN_DIR/ferrosa"

Upgrade later by re-running this installer (idempotent):
  curl -fsSL https://www.ferrosa.ai/install.sh | bash -s -- --channel ${CHANNEL}

Docs: https://www.ferrosa.ai/database/getting-started.html
EOF
