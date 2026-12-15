#!/bin/sh
set -eu

REPO="ddukbaek2/legion"
DEFAULT_BIN_DIR="${HOME}/.local/bin"
DEFAULT_DATA_DIR="${HOME}/legion/data"
DEFAULT_BIND="0.0.0.0:12910"
LAUNCHD_LABEL="com.legion.server"
LAUNCHD_PLIST="${HOME}/Library/LaunchAgents/${LAUNCHD_LABEL}.plist"
SYSTEMD_UNIT_DIR="${HOME}/.config/systemd/user"
SYSTEMD_UNIT_FILE="${SYSTEMD_UNIT_DIR}/legion.service"

BIN_DIR="${DEFAULT_BIN_DIR}"
DATA_DIR="${DEFAULT_DATA_DIR}"
BIND_ADDR="${DEFAULT_BIND}"
VERSION="latest"
INSTALL_SERVER=1
INSTALL_CLIENT=1
ENABLE_SERVICE=0
UNINSTALL_MODE=0

print_usage() {
  cat <<'EOF'
legion, vexillum & recension installer

Usage:
  curl -fsSL https://raw.githubusercontent.com/ddukbaek2/legion/release/scripts/install.sh | sh
  curl -fsSL https://raw.githubusercontent.com/ddukbaek2/legion/release/scripts/install.sh | sh -s -- [options]

Options:
  --service, --server   Install binaries and register/start background service
  --client-only         Install vexillum client binary only
  --server-only         Install legion server + recension migrator binaries only
  --version <tag>       Install specific release tag (e.g. v0.3.0), default: latest
  --bin-dir <dir>       Target directory for binaries (default: ~/.local/bin)
  --data-dir <dir>      Data directory for --service (default: ~/legion/data)
  --bind <addr:port>    Bind address for --service (default: 0.0.0.0:12910)
  --uninstall           Stop/remove service and delete binaries (preserves data dir)
  -h, --help            Show this help message
EOF
}

log_info() {
  printf '[legion-install] %s\n' "$1"
}

fail_exit() {
  printf '[legion-install] ERROR: %s\n' "$1" >&2
  exit 1
}

while [ $# -gt 0 ]; do
  case "$1" in
    --service|--server)
      ENABLE_SERVICE=1
      shift
      ;;
    --client-only)
      INSTALL_SERVER=0
      INSTALL_CLIENT=1
      shift
      ;;
    --server-only)
      INSTALL_SERVER=1
      INSTALL_CLIENT=0
      shift
      ;;
    --version)
      [ $# -ge 2 ] || fail_exit "--version requires an argument"
      VERSION="$2"
      shift 2
      ;;
    --bin-dir)
      [ $# -ge 2 ] || fail_exit "--bin-dir requires an argument"
      BIN_DIR="$2"
      shift 2
      ;;
    --data-dir)
      [ $# -ge 2 ] || fail_exit "--data-dir requires an argument"
      DATA_DIR="$2"
      shift 2
      ;;
    --bind)
      [ $# -ge 2 ] || fail_exit "--bind requires an argument"
      BIND_ADDR="$2"
      shift 2
      ;;
    --uninstall)
      UNINSTALL_MODE=1
      shift
      ;;
    -h|--help)
      print_usage
      exit 0
      ;;
    *)
      fail_exit "unknown option: $1 (use --help)"
      ;;
  esac
done

if [ "${INSTALL_SERVER}" -eq 0 ] && [ "${INSTALL_CLIENT}" -eq 0 ]; then
  fail_exit "cannot combine --client-only and --server-only"
fi

if [ "${ENABLE_SERVICE}" -eq 1 ] && [ "${INSTALL_SERVER}" -eq 0 ]; then
  fail_exit "--service requires legion server binary (cannot use with --client-only)"
fi

OS_NAME="$(uname -s)"
ARCH_NAME="$(uname -m)"

case "${OS_NAME}" in
  Darwin)
    case "${ARCH_NAME}" in
      arm64|aarch64)
        TARGET_SUFFIX="macos-arm64"
        ;;
      x86_64|amd64)
        TARGET_SUFFIX="macos-x64"
        ;;
      *)
        fail_exit "unsupported macOS architecture: ${ARCH_NAME}"
        ;;
    esac
    ;;
  Linux)
    case "${ARCH_NAME}" in
      x86_64|amd64)
        TARGET_SUFFIX="linux-x64"
        ;;
      *)
        fail_exit "unsupported Linux architecture: ${ARCH_NAME} (only x86_64 prebuilt binaries are published)"
        ;;
    esac
    ;;
  *)
    fail_exit "unsupported operating system: ${OS_NAME} (use install.ps1 on Windows)"
    ;;
esac

uninstall_all() {
  if [ "${OS_NAME}" = "Darwin" ] && [ -f "${LAUNCHD_PLIST}" ]; then
    log_info "Stopping macOS launchd service (${LAUNCHD_LABEL})..."
    uid_num="$(id -u)"
    launchctl bootout "gui/${uid_num}/${LAUNCHD_LABEL}" 2>/dev/null || launchctl unload -w "${LAUNCHD_PLIST}" 2>/dev/null || true
    rm -f "${LAUNCHD_PLIST}"
  fi

  if [ "${OS_NAME}" = "Linux" ] && [ -f "${SYSTEMD_UNIT_FILE}" ]; then
    if command -v systemctl >/dev/null 2>&1; then
      log_info "Stopping systemd user service (legion.service)..."
      systemctl --user disable --now legion.service 2>/dev/null || true
    fi
    rm -f "${SYSTEMD_UNIT_FILE}"
  fi

  rm -f "${BIN_DIR}/legion" "${BIN_DIR}/vexillum" "${BIN_DIR}/recension"
  for alias_name in vx vex vexil; do
    alias_path="${BIN_DIR}/${alias_name}"
    if [ -L "${alias_path}" ]; then
      rm -f "${alias_path}"
    fi
  done
  log_info "Removed binaries from ${BIN_DIR}. Data directory preserved: ${DATA_DIR}"
}

if [ "${UNINSTALL_MODE}" -eq 1 ]; then
  uninstall_all
  exit 0
fi

command -v curl >/dev/null 2>&1 || fail_exit "curl is required"

compute_sha256() {
  file_path="$1"
  if command -v shasum >/dev/null 2>&1; then
    shasum -a 256 "${file_path}" | awk '{print $1}'
  elif command -v sha256sum >/dev/null 2>&1; then
    sha256sum "${file_path}" | awk '{print $1}'
  else
    fail_exit "shasum or sha256sum is required for integrity verification"
  fi
}

resolve_version() {
  if [ "${VERSION}" != "latest" ]; then
    case "${VERSION}" in
      v*)
        printf '%s' "${VERSION}"
        ;;
      *)
        printf 'v%s' "${VERSION}"
        ;;
    esac
    return
  fi

  api_url="https://api.github.com/repos/${REPO}/releases/latest"
  release_json="$(curl -fsSL -H "Accept: application/vnd.github+json" "${api_url}")" || fail_exit "failed to query latest release from GitHub"
  parsed_tag="$(printf '%s\n' "${release_json}" | sed -n 's/.*"tag_name"[[:space:]]*:[[:space:]]*"\([^"]*\)".*/\1/p' | head -n 1)"
  [ -n "${parsed_tag}" ] || fail_exit "could not determine latest release tag"
  printf '%s' "${parsed_tag}"
}

TAG_NAME="$(resolve_version)"
log_info "Target release: ${TAG_NAME} (${TARGET_SUFFIX})"

TMP_DIR="$(mktemp -d)"
cleanup_tmp() {
  rm -rf "${TMP_DIR}"
}
trap cleanup_tmp EXIT INT TERM

BASE_URL="https://github.com/${REPO}/releases/download/${TAG_NAME}"
CHECKSUM_FILE="${TMP_DIR}/SHA256SUMS.txt"
log_info "Downloading SHA256SUMS.txt..."
curl -fsSL -o "${CHECKSUM_FILE}" "${BASE_URL}/SHA256SUMS.txt" || fail_exit "failed to download SHA256SUMS.txt"

verify_and_install_binary() {
  asset_name="$1"
  install_name="$2"
  downloaded_path="${TMP_DIR}/${asset_name}"

  log_info "Downloading ${asset_name}..."
  curl -fsSL -o "${downloaded_path}" "${BASE_URL}/${asset_name}" || fail_exit "failed to download ${asset_name}"

  expected_hash="$(awk -v name="${asset_name}" '$2 == name { print tolower($1); exit }' "${CHECKSUM_FILE}")"
  [ -n "${expected_hash}" ] || fail_exit "checksum entry missing for ${asset_name} in SHA256SUMS.txt"
  actual_hash="$(compute_sha256 "${downloaded_path}" | tr '[:upper:]' '[:lower:]')"
  if [ "${actual_hash}" != "${expected_hash}" ]; then
    fail_exit "SHA-256 mismatch for ${asset_name} (expected ${expected_hash}, got ${actual_hash})"
  fi

  mkdir -p "${BIN_DIR}"
  target_path="${BIN_DIR}/${install_name}"
  cp "${downloaded_path}" "${target_path}.tmp"
  chmod +x "${target_path}.tmp"
  mv -f "${target_path}.tmp" "${target_path}"

  if [ "${OS_NAME}" = "Darwin" ] && command -v xattr >/dev/null 2>&1; then
    xattr -d com.apple.quarantine "${target_path}" 2>/dev/null || true
  fi

  log_info "Installed ${install_name} -> ${target_path} (SHA-256 verified)"
}

if [ "${INSTALL_SERVER}" -eq 1 ]; then
  verify_and_install_binary "legion-${TARGET_SUFFIX}" "legion"
  verify_and_install_binary "recension-${TARGET_SUFFIX}" "recension"
fi

if [ "${INSTALL_CLIENT}" -eq 1 ]; then
  verify_and_install_binary "vexillum-${TARGET_SUFFIX}" "vexillum"
  for alias_name in vx vex vexil; do
    alias_path="${BIN_DIR}/${alias_name}"
    if [ -e "${alias_path}" ] && [ ! -L "${alias_path}" ]; then
      log_info "Skipped alias ${alias_path} (existing non-symlink file preserved)"
    else
      ln -sf "vexillum" "${alias_path}"
      log_info "Created CLI alias ${alias_path} -> vexillum"
    fi
  done
fi

ensure_path_profile() {
  case ":${PATH}:" in
    *":${BIN_DIR}:"*)
      return
      ;;
  esac

  export_line="export PATH=\"${BIN_DIR}:\$PATH\""
  user_shell_name="$(basename "${SHELL:-sh}")"
  if [ "${user_shell_name}" = "zsh" ] || [ -f "${HOME}/.zshrc" ]; then
    profile_file="${HOME}/.zshrc"
  else
    profile_file="${HOME}/.bashrc"
  fi

  if [ -f "${profile_file}" ] && grep -F "${BIN_DIR}" "${profile_file}" >/dev/null 2>&1; then
    log_info "PATH entry for ${BIN_DIR} already exists in ${profile_file}."
  else
    printf '\n# Added by legion installer\n%s\n' "${export_line}" >> "${profile_file}"
    log_info "Added ${BIN_DIR} to ${profile_file}. Run: ${export_line}"
  fi
}

ensure_path_profile

register_and_start_service() {
  mkdir -p "${DATA_DIR}"
  service_log_dir="$(dirname "${DATA_DIR}")"
  mkdir -p "${service_log_dir}"

  if [ "${OS_NAME}" = "Darwin" ]; then
    mkdir -p "${HOME}/Library/LaunchAgents"
    uid_num="$(id -u)"
    if [ -f "${LAUNCHD_PLIST}" ]; then
      launchctl bootout "gui/${uid_num}/${LAUNCHD_LABEL}" 2>/dev/null || launchctl unload -w "${LAUNCHD_PLIST}" 2>/dev/null || true
    fi

    cat <<EOF > "${LAUNCHD_PLIST}"
<?xml version="1.0" encoding="UTF-8"?>
<!DOCTYPE plist PUBLIC "-//Apple//DTD PLIST 1.0//EN" "http://www.apple.com/DTDs/PropertyList-1.0.dtd">
<plist version="1.0">
<dict>
  <key>Label</key>
  <string>${LAUNCHD_LABEL}</string>
  <key>ProgramArguments</key>
  <array>
    <string>${BIN_DIR}/legion</string>
    <string>--bind</string>
    <string>${BIND_ADDR}</string>
    <string>--data-dir</string>
    <string>${DATA_DIR}</string>
  </array>
  <key>RunAtLoad</key>
  <true/>
  <key>KeepAlive</key>
  <true/>
  <key>StandardOutPath</key>
  <string>${service_log_dir}/legion.log</string>
  <key>StandardErrorPath</key>
  <string>${service_log_dir}/legion.err</string>
</dict>
</plist>
EOF

    if ! launchctl bootstrap "gui/${uid_num}" "${LAUNCHD_PLIST}" 2>/dev/null; then
      launchctl load -w "${LAUNCHD_PLIST}"
    fi
    launchctl kickstart -k "gui/${uid_num}/${LAUNCHD_LABEL}" 2>/dev/null || true
    log_info "Registered and started launchd service: ${LAUNCHD_PLIST}"
    sleep 1
    "${BIN_DIR}/legion" --status --bind "${BIND_ADDR}" --data-dir "${DATA_DIR}" || true
    return
  fi

  if [ "${OS_NAME}" = "Linux" ]; then
    if command -v systemctl >/dev/null 2>&1 && systemctl --user status >/dev/null 2>&1; then
      mkdir -p "${SYSTEMD_UNIT_DIR}"
      cat <<EOF > "${SYSTEMD_UNIT_FILE}"
[Unit]
Description=Legion AI Agent Broker Server
After=network.target

[Service]
ExecStart=${BIN_DIR}/legion --bind ${BIND_ADDR} --data-dir ${DATA_DIR}
Restart=always
RestartSec=3

[Install]
WantedBy=default.target
EOF
      systemctl --user daemon-reload
      systemctl --user enable --now legion.service
      log_info "Registered and started systemd user service: ${SYSTEMD_UNIT_FILE}"
      sleep 1
      "${BIN_DIR}/legion" --status --bind "${BIND_ADDR}" --data-dir "${DATA_DIR}" || true
    else
      log_info "systemd --user is not available in this environment (e.g. Synology DSM / container)."
      log_info "Run manually or register in Task Scheduler:"
      log_info "  ${BIN_DIR}/legion --bind ${BIND_ADDR} --data-dir ${DATA_DIR}"
    fi
  fi
}

if [ "${ENABLE_SERVICE}" -eq 1 ]; then
  register_and_start_service
else
  log_info "Installation complete."
  if [ "${INSTALL_SERVER}" -eq 1 ]; then
    log_info "Start server: ${BIN_DIR}/legion --bind ${BIND_ADDR} --data-dir ${DATA_DIR}"
  fi
fi
