#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
PROJECT_ROOT=$(cd "$SCRIPT_DIR/../.." && pwd)
VERSION=${1:-1.0.0}
PYTHON_BIN=${PYTHON_BIN:-python3}
OUTPUT_DIR=${OUTPUT_DIR:-$PROJECT_ROOT/dist}
SKIP_WHEELHOUSE=${SKIP_WHEELHOUSE:-0}
ALLOW_NON_KYLIN_BUILD=${ALLOW_NON_KYLIN_BUILD:-0}
OS_PACKAGES_DIR=${OS_PACKAGES_DIR:-}

case "$VERSION" in
  *[!0-9A-Za-z._-]*|'') echo "invalid version: $VERSION" >&2; exit 2 ;;
esac

if ! command -v "$PYTHON_BIN" >/dev/null 2>&1; then
  echo "python not found: $PYTHON_BIN" >&2
  exit 2
fi

"$PYTHON_BIN" - <<'PY'
import sys
if not ((3, 10) <= sys.version_info[:2] <= (3, 12)):
    raise SystemExit(f"Python 3.10-3.12 is required, found {sys.version.split()[0]}")
PY

os_fingerprint=$(
  for release_file in /etc/os-release /etc/.kyinfo /etc/kylin-release /etc/system-release; do
    [[ -r "$release_file" ]] && sed -n '1,120p' "$release_file"
  done
  true
)
os_fingerprint_upper=${os_fingerprint^^}
if [[ "$ALLOW_NON_KYLIN_BUILD" != 1 ]] && \
   { [[ "$os_fingerprint_upper" != *KYLIN* ]] ||
     [[ "$os_fingerprint_upper" != *V10* ]] ||
     [[ "$os_fingerprint_upper" != *SP3* ]]; }; then
  echo "This bundle must be built on Kylin V10 SP3 matching the target." >&2
  echo "For structure-only CI tests on another OS, set ALLOW_NON_KYLIN_BUILD=1." >&2
  exit 2
fi

if [[ -n "$OS_PACKAGES_DIR" && ! -d "$OS_PACKAGES_DIR" ]]; then
  echo "OS_PACKAGES_DIR does not exist: $OS_PACKAGES_DIR" >&2
  exit 2
fi

raw_arch=$(uname -m)
case "$raw_arch" in
  x86_64|amd64) arch=x86_64 ;;
  aarch64|arm64) arch=aarch64 ;;
  *) echo "unsupported architecture: $raw_arch" >&2; exit 2 ;;
esac
python_tag=$($PYTHON_BIN -c 'import sys; print(f"py{sys.version_info.major}{sys.version_info.minor}")')

mkdir -p "$OUTPUT_DIR"
work_dir=$(mktemp -d "${TMPDIR:-/tmp}/license-analysis-bundle.XXXXXX")
trap 'rm -rf "$work_dir"' EXIT
package_name="license-analysis-${VERSION}-kylin-v10sp3-${arch}-${python_tag}"
payload="$work_dir/$package_name"
mkdir -p "$payload" "$payload/wheelhouse"

cp "$PROJECT_ROOT/run_http_service.py" "$payload/"
cp "$PROJECT_ROOT/requirements-kylin.txt" "$payload/"
cp "$PROJECT_ROOT/scancode_toolkit-31.1.1rc0-py3-none-any.whl" "$payload/"
mkdir -p "$payload/src" "$payload/database" "$payload/doc" "$payload/deploy/kylin"
cp "$PROJECT_ROOT"/src/*.py "$payload/src/"
cp -a "$PROJECT_ROOT/database/data" "$payload/database/"
cp "$PROJECT_ROOT"/deploy/kylin/*.sh "$payload/deploy/kylin/"
cp "$PROJECT_ROOT"/deploy/kylin/*.py "$payload/deploy/kylin/"
cp "$PROJECT_ROOT"/deploy/kylin/*.service "$payload/deploy/kylin/"
cp "$PROJECT_ROOT"/deploy/kylin/*.example "$payload/deploy/kylin/"
cp "$PROJECT_ROOT/doc/许可证分析接口使用说明.md" "$payload/doc/"
cp "$PROJECT_ROOT/doc/README_许可证分析服务私有化部署_麒麟非Docker版.md" "$payload/doc/"

os_rpm_count=0
if [[ -n "$OS_PACKAGES_DIR" ]]; then
  shopt -s nullglob
  os_rpms=("$OS_PACKAGES_DIR"/*.rpm)
  shopt -u nullglob
  if [[ ${#os_rpms[@]} -eq 0 ]]; then
    echo "OS_PACKAGES_DIR contains no RPM files: $OS_PACKAGES_DIR" >&2
    exit 2
  fi
  mkdir -p "$payload/os-packages"
  cp "${os_rpms[@]}" "$payload/os-packages/"
  os_rpm_count=${#os_rpms[@]}
fi

if [[ "$SKIP_WHEELHOUSE" == 1 ]]; then
  printf '%s\n' 'STRUCTURE TEST ONLY: wheelhouse was intentionally skipped.' > "$payload/wheelhouse/NOT_DEPLOYABLE.txt"
else
  "$PYTHON_BIN" -m pip wheel \
    --no-cache-dir \
    --wheel-dir "$payload/wheelhouse" \
    --requirement "$PROJECT_ROOT/requirements-kylin.txt" \
    "$PROJECT_ROOT/scancode_toolkit-31.1.1rc0-py3-none-any.whl"
  "$PYTHON_BIN" -m pip wheel \
    --no-cache-dir \
    --wheel-dir "$payload/wheelhouse" \
    'spdx-tools==0.6.1'
  cp "$PROJECT_ROOT/scancode_toolkit-31.1.1rc0-py3-none-any.whl" "$payload/wheelhouse/"
fi

cat > "$payload/BUILD-INFO" <<EOF
package=$package_name
version=$VERSION
target_os=Kylin V10 SP3
build_os=$(grep '^PRETTY_NAME=' /etc/os-release | cut -d= -f2- | tr -d '"')
architecture=$arch
python=$($PYTHON_BIN -c 'import platform; print(platform.python_version())')
wheelhouse_skipped=$SKIP_WHEELHOUSE
os_rpm_count=$os_rpm_count
built_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
EOF

(
  cd "$payload"
  find . -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum > SHA256SUMS
)

archive="$OUTPUT_DIR/$package_name.tar.gz"
tar -C "$work_dir" -czf "$archive" "$package_name"
sha256sum "$archive" > "$archive.sha256"
echo "created: $archive"
echo "checksum: $archive.sha256"
