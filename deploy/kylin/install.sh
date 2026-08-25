#!/usr/bin/env bash
set -euo pipefail

if [[ ${EUID:-$(id -u)} -ne 0 ]]; then
  echo "run as root: sudo bash deploy/kylin/install.sh" >&2
  exit 2
fi

SOURCE_ROOT=$(cd "$(dirname "${BASH_SOURCE[0]}")/../.." && pwd)
PREFIX=${PREFIX:-/opt/license-analysis}
CONFIG_DIR=${CONFIG_DIR:-/etc/license-analysis}
CONFIG_FILE=${CONFIG_FILE:-$CONFIG_DIR/license-analysis.env}
DATA_DIR=${DATA_DIR:-/var/lib/license-analysis}
SERVICE_USER=${SERVICE_USER:-license-analysis}
PYTHON_BIN=${PYTHON_BIN:-python3}
ALLOW_NON_KYLIN_INSTALL=${ALLOW_NON_KYLIN_INSTALL:-0}
VERSION=$(awk -F= '/^version=/{print $2}' "$SOURCE_ROOT/BUILD-INFO" 2>/dev/null || true)
VERSION=${VERSION:-1.0.0}
RELEASE_DIR="$PREFIX/releases/$VERSION"
VENV_DIR="$PREFIX/venv-$VERSION"

os_fingerprint=$(
  for release_file in /etc/os-release /etc/.kyinfo /etc/kylin-release /etc/system-release; do
    [[ -r "$release_file" ]] && sed -n '1,120p' "$release_file"
  done
  true
)
os_fingerprint_upper=${os_fingerprint^^}
if [[ "$ALLOW_NON_KYLIN_INSTALL" != 1 ]] && \
   { [[ "$os_fingerprint_upper" != *KYLIN* ]] ||
     [[ "$os_fingerprint_upper" != *V10* ]] ||
     [[ "$os_fingerprint_upper" != *SP3* ]]; }; then
  echo "Kylin V10 SP3 is required by this delivery baseline." >&2
  exit 2
fi

if [[ -e "$SOURCE_ROOT/wheelhouse/NOT_DEPLOYABLE.txt" ]]; then
  echo "bundle has no wheelhouse and cannot be installed" >&2
  exit 2
fi
if [[ ! -d "$SOURCE_ROOT/wheelhouse" ]]; then
  echo "wheelhouse not found in bundle" >&2
  exit 2
fi
if ! command -v "$PYTHON_BIN" >/dev/null 2>&1; then
  echo "Python 3.10-3.12 is required: $PYTHON_BIN not found" >&2
  exit 2
fi
if ! command -v systemctl >/dev/null 2>&1; then
  echo "systemd/systemctl is required" >&2
  exit 2
fi
"$PYTHON_BIN" - <<'PY'
import sys
if not ((3, 10) <= sys.version_info[:2] <= (3, 12)):
    raise SystemExit(f"Python 3.10-3.12 is required, found {sys.version.split()[0]}")
PY

build_python=$(awk -F= '/^python=/{print $2}' "$SOURCE_ROOT/BUILD-INFO" | cut -d. -f1,2)
target_python=$($PYTHON_BIN -c 'import sys; print(f"{sys.version_info.major}.{sys.version_info.minor}")')
if [[ -n "$build_python" && "$build_python" != "$target_python" ]]; then
  echo "Python mismatch: bundle=$build_python, target=$target_python" >&2
  exit 2
fi
build_arch=$(awk -F= '/^architecture=/{print $2}' "$SOURCE_ROOT/BUILD-INFO")
target_arch=$(uname -m)
[[ "$target_arch" == amd64 ]] && target_arch=x86_64
[[ "$target_arch" == arm64 ]] && target_arch=aarch64
if [[ -n "$build_arch" && "$build_arch" != "$target_arch" ]]; then
  echo "architecture mismatch: bundle=$build_arch, target=$target_arch" >&2
  exit 2
fi

if ! getent group "$SERVICE_USER" >/dev/null; then
  groupadd --system "$SERVICE_USER"
fi
if ! id "$SERVICE_USER" >/dev/null 2>&1; then
  useradd --system --gid "$SERVICE_USER" --home-dir "$DATA_DIR" --shell /sbin/nologin "$SERVICE_USER"
fi

install -d -m 0755 "$PREFIX/releases" "$RELEASE_DIR" "$CONFIG_DIR"
install -d -o "$SERVICE_USER" -g "$SERVICE_USER" -m 0750 \
  "$DATA_DIR" "$DATA_DIR/work" "$DATA_DIR/scancode-cache" "$DATA_DIR/scancode-tmp"

cp -a "$SOURCE_ROOT/run_http_service.py" "$SOURCE_ROOT/src" "$SOURCE_ROOT/database" \
  "$SOURCE_ROOT/deploy" "$SOURCE_ROOT/doc" "$SOURCE_ROOT/requirements-kylin.txt" \
  "$RELEASE_DIR/"
chown -R root:root "$RELEASE_DIR"
ln -sfn "$RELEASE_DIR" "$PREFIX/current"

rm -rf "$VENV_DIR"
"$PYTHON_BIN" -m venv --copies "$VENV_DIR"
"$VENV_DIR/bin/python" -m pip install --no-index --find-links "$SOURCE_ROOT/wheelhouse" \
  --requirement "$SOURCE_ROOT/requirements-kylin.txt" \
  "$SOURCE_ROOT/wheelhouse/scancode_toolkit-31.1.1rc0-py3-none-any.whl"
"$VENV_DIR/bin/python" -m pip install --no-index --find-links "$SOURCE_ROOT/wheelhouse" \
  --no-deps --force-reinstall 'spdx-tools==0.6.1'
ln -sfn "$VENV_DIR" "$PREFIX/venv"

# ScanCode builds its license index below site-packages on the first real scan.
# Build it now as root so the unprivileged service user can use the read-only
# application environment later.
warmup_dir=$(mktemp -d "$DATA_DIR/scancode-tmp/install-warmup.XXXXXX")
warmup_input="$warmup_dir/input"
warmup_output="$warmup_dir/result.json"
mkdir -p "$warmup_input"
printf '%s\n' 'MIT License' > "$warmup_input/LICENSE"
SCANCODE_CACHE="$DATA_DIR/scancode-cache" \
SCANCODE_TEMP="$DATA_DIR/scancode-tmp" \
TMPDIR="$DATA_DIR/scancode-tmp" \
  "$VENV_DIR/bin/scancode" --license --json-pp "$warmup_output" "$warmup_input"
test -s "$warmup_output"
rm -rf "$warmup_dir"
chown -R "$SERVICE_USER:$SERVICE_USER" "$DATA_DIR"
echo "ScanCode license index initialized."

if [[ ! -f "$CONFIG_FILE" ]]; then
  install -o root -g "$SERVICE_USER" -m 0640 "$SOURCE_ROOT/deploy/kylin/license-analysis.env.example" "$CONFIG_FILE"
  echo "created configuration: $CONFIG_FILE"
else
  chown root:"$SERVICE_USER" "$CONFIG_FILE"
  chmod 0640 "$CONFIG_FILE"
  echo "kept existing configuration: $CONFIG_FILE"
fi

sed \
  -e "s#@SERVICE_USER@#$SERVICE_USER#g" \
  -e "s#@PREFIX@#$PREFIX#g" \
  -e "s#@CONFIG_FILE@#$CONFIG_FILE#g" \
  -e "s#@DATA_DIR@#$DATA_DIR#g" \
  "$SOURCE_ROOT/deploy/kylin/license-analysis.service" > /etc/systemd/system/license-analysis.service
chmod 0644 /etc/systemd/system/license-analysis.service
systemctl daemon-reload

echo
echo "Installation completed but the service was not started."
echo "1. Edit $CONFIG_FILE and replace CHANGE_ME/MongoDB address."
echo "2. Initialize the rules with deploy/kylin/init_mongodb.py --yes."
echo "3. Run deploy/kylin/preflight.py."
echo "4. Start with: systemctl enable --now license-analysis"
