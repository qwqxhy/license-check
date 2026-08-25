#!/usr/bin/env bash
set -euo pipefail

PYTHON_PREFIX=${PYTHON_PREFIX:-/opt/python3.11}
PYTHON_VERSION=${PYTHON_VERSION:-3.11.14}
OUTPUT_DIR=${OUTPUT_DIR:-$PWD/dist}
OS_PACKAGES_DIR=${OS_PACKAGES_DIR:-}

python_bin="$PYTHON_PREFIX/bin/python3.11"
if [[ ! -x "$python_bin" ]]; then
  echo "Python runtime not found: $python_bin" >&2
  exit 2
fi
actual_version=$($python_bin -c 'import platform; print(platform.python_version())')
if [[ "$actual_version" != "$PYTHON_VERSION" ]]; then
  echo "Python version mismatch: expected=$PYTHON_VERSION actual=$actual_version" >&2
  exit 2
fi

os_fingerprint=$(
  for release_file in /etc/os-release /etc/.kyinfo /etc/kylin-release /etc/system-release; do
    [[ -r "$release_file" ]] && sed -n '1,120p' "$release_file"
  done
  true
)
os_fingerprint_upper=${os_fingerprint^^}
if [[ "$os_fingerprint_upper" != *KYLIN* || "$os_fingerprint_upper" != *V10* || "$os_fingerprint_upper" != *SP3* ]]; then
  echo "Build this runtime bundle on Kylin V10 SP3." >&2
  exit 2
fi

raw_arch=$(uname -m)
case "$raw_arch" in
  x86_64|amd64) arch=x86_64 ;;
  aarch64|arm64) arch=aarch64 ;;
  *) echo "unsupported architecture: $raw_arch" >&2; exit 2 ;;
esac

if [[ -n "$OS_PACKAGES_DIR" && ! -d "$OS_PACKAGES_DIR" ]]; then
  echo "OS_PACKAGES_DIR does not exist: $OS_PACKAGES_DIR" >&2
  exit 2
fi

mkdir -p "$OUTPUT_DIR"
work_dir=$(mktemp -d "${TMPDIR:-/tmp}/python-runtime-bundle.XXXXXX")
trap 'rm -rf "$work_dir"' EXIT
package_name="python-${PYTHON_VERSION}-kylin-v10sp3-${arch}-runtime"
payload="$work_dir/$package_name"
mkdir -p "$payload"

tar -C / -czf "$payload/python-runtime.tar.gz" "${PYTHON_PREFIX#/}"

cat > "$payload/install-python-runtime.sh" <<'INSTALL'
#!/usr/bin/env bash
set -euo pipefail
if [[ ${EUID:-$(id -u)} -ne 0 ]]; then
  echo "run as root" >&2; exit 2
fi
SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
os_text=$(cat /etc/os-release /etc/.kyinfo 2>/dev/null || true)
os_upper=${os_text^^}
if [[ "$os_upper" != *KYLIN* || "$os_upper" != *V10* || "$os_upper" != *SP3* ]]; then
  echo "Kylin V10 SP3 is required" >&2; exit 2
fi
expected_arch=$(awk -F= '/^architecture=/{print $2}' "$SCRIPT_DIR/RUNTIME-INFO")
actual_arch=$(uname -m)
[[ "$actual_arch" == amd64 ]] && actual_arch=x86_64
[[ "$actual_arch" == arm64 ]] && actual_arch=aarch64
if [[ "$expected_arch" != "$actual_arch" ]]; then
  echo "architecture mismatch: bundle=$expected_arch target=$actual_arch" >&2; exit 2
fi
if [[ -d "$SCRIPT_DIR/os-packages" ]]; then
  yum --disablerepo='*' localinstall -y "$SCRIPT_DIR"/os-packages/*.rpm
fi
if [[ -e /opt/python3.11 && ! -x /opt/python3.11/bin/python3.11 ]]; then
  echo "/opt/python3.11 exists but is not a valid runtime; refusing to overwrite" >&2; exit 2
fi
if [[ ! -x /opt/python3.11/bin/python3.11 ]]; then
  tar -C / -xzf "$SCRIPT_DIR/python-runtime.tar.gz"
fi
/opt/python3.11/bin/python3.11 -c 'import platform; assert platform.python_version() == "3.11.14", platform.python_version()'
/opt/python3.11/bin/python3.11 -c 'import ssl, sqlite3, bz2, lzma, ctypes, readline, venv; print("Python runtime modules OK"); print(ssl.OPENSSL_VERSION)'
/opt/python3.11/bin/python3.11 -m venv /tmp/python311-runtime-check
/tmp/python311-runtime-check/bin/python --version
rm -rf /tmp/python311-runtime-check
echo "Python runtime installation completed: /opt/python3.11"
INSTALL
chmod 0755 "$payload/install-python-runtime.sh"

rpm_count=0
if [[ -n "$OS_PACKAGES_DIR" ]]; then
  shopt -s nullglob
  rpms=("$OS_PACKAGES_DIR"/*.rpm)
  shopt -u nullglob
  if [[ ${#rpms[@]} -eq 0 ]]; then
    echo "OS_PACKAGES_DIR contains no RPM files" >&2; exit 2
  fi
  mkdir -p "$payload/os-packages"
  cp "${rpms[@]}" "$payload/os-packages/"
  rpm_count=${#rpms[@]}
fi

{
  echo "package=$package_name"
  echo "python=$actual_version"
  echo "target_os=Kylin V10 SP3"
  echo "architecture=$arch"
  echo "prefix=$PYTHON_PREFIX"
  echo "os_rpm_count=$rpm_count"
  echo "built_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)"
} > "$payload/RUNTIME-INFO"

ldd "$python_bin" > "$payload/PYTHON-LDD.txt"
(
  cd "$payload"
  find . -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum > SHA256SUMS
)

archive_name="$package_name.tar.gz"
tar -C "$work_dir" -czf "$OUTPUT_DIR/$archive_name" "$package_name"
(
  cd "$OUTPUT_DIR"
  sha256sum "$archive_name" > "$archive_name.sha256"
)
echo "created: $OUTPUT_DIR/$archive_name"
echo "checksum: $OUTPUT_DIR/$archive_name.sha256"
