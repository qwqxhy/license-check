#!/usr/bin/env bash
set -euo pipefail

SCRIPT_DIR=$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)
PROJECT_ROOT=$(cd "$SCRIPT_DIR/../.." && pwd)
VERSION=${1:-1.0.0}
OUTPUT_DIR=${OUTPUT_DIR:-$PROJECT_ROOT/dist}

case "$VERSION" in
  *[!0-9A-Za-z._-]*|'') echo "invalid version: $VERSION" >&2; exit 2 ;;
esac

required_files=(
  "$PROJECT_ROOT/run_http_service.py"
  "$PROJECT_ROOT/requirements-kylin.txt"
  "$PROJECT_ROOT/scancode_toolkit-31.1.1rc0-py3-none-any.whl"
  "$PROJECT_ROOT/database/data/license_info.json"
  "$PROJECT_ROOT/database/data/license_term.json"
  "$PROJECT_ROOT/doc/许可证分析接口使用说明.md"
  "$PROJECT_ROOT/doc/README_许可证分析服务私有化部署_麒麟非Docker版.md"
)
for required_file in "${required_files[@]}"; do
  if [[ ! -f "$required_file" ]]; then
    echo "required file not found: $required_file" >&2
    exit 2
  fi
done

mkdir -p "$OUTPUT_DIR"
work_dir=$(mktemp -d "${TMPDIR:-/tmp}/license-analysis-source.XXXXXX")
trap 'rm -rf "$work_dir"' EXIT
package_name="license-analysis-${VERSION}-kylin-v10sp3-build-source"
payload="$work_dir/$package_name"
mkdir -p "$payload/src" "$payload/database" "$payload/doc" "$payload/deploy/kylin"

cp "$PROJECT_ROOT/run_http_service.py" "$PROJECT_ROOT/requirements-kylin.txt" \
  "$PROJECT_ROOT/scancode_toolkit-31.1.1rc0-py3-none-any.whl" "$payload/"
cp "$PROJECT_ROOT"/src/*.py "$payload/src/"
cp -a "$PROJECT_ROOT/database/data" "$payload/database/"
cp "$PROJECT_ROOT"/deploy/kylin/*.sh "$payload/deploy/kylin/"
cp "$PROJECT_ROOT"/deploy/kylin/*.py "$payload/deploy/kylin/"
cp "$PROJECT_ROOT"/deploy/kylin/*.service "$payload/deploy/kylin/"
cp "$PROJECT_ROOT"/deploy/kylin/*.example "$payload/deploy/kylin/"
cp "$PROJECT_ROOT/doc/许可证分析接口使用说明.md" "$payload/doc/"
cp "$PROJECT_ROOT/doc/README_许可证分析服务私有化部署_麒麟非Docker版.md" "$payload/doc/"

source_commit=$(git -C "$PROJECT_ROOT" rev-parse HEAD 2>/dev/null || printf '%s' unknown)
cat > "$payload/SOURCE-INFO" <<EOF
artifact_type=kylin-build-source
version=$VERSION
target_os=Kylin V10 SP3
source_commit=$source_commit
final_build_required=true
created_at=$(date -u +%Y-%m-%dT%H:%M:%SZ)
EOF

(
  cd "$payload"
  find . -type f ! -name SHA256SUMS -print0 | sort -z | xargs -0 sha256sum > SHA256SUMS
)

archive_name="$package_name.tar.gz"
archive="$OUTPUT_DIR/$archive_name"
tar -C "$work_dir" -czf "$archive" "$package_name"
(
  cd "$OUTPUT_DIR"
  sha256sum "$archive_name" > "$archive_name.sha256"
)
echo "created build-source package: $archive"
echo "checksum: $archive.sha256"
echo "This is not the final install package; rebuild it on matching Kylin V10 SP3."
