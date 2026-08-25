#!/usr/bin/env bash
set -euo pipefail

PYTHON_PREFIX=${PYTHON_PREFIX:-/opt/python3.11}
OUTPUT_DIR=${OUTPUT_DIR:-$PWD/python-runtime-rpms}
python_bin="$PYTHON_PREFIX/bin/python3.11"

if [[ ! -x "$python_bin" ]]; then
  echo "Python runtime not found: $python_bin" >&2
  exit 2
fi
if ! command -v rpm >/dev/null 2>&1; then
  echo "rpm command is required" >&2
  exit 2
fi

mkdir -p "$OUTPUT_DIR"
paths_file=$(mktemp "${TMPDIR:-/tmp}/python-runtime-paths.XXXXXX")
packages_file=$(mktemp "${TMPDIR:-/tmp}/python-runtime-packages.XXXXXX")
trap 'rm -f "$paths_file" "$packages_file"' EXIT

{
  ldd "$python_bin"
  find "$PYTHON_PREFIX/lib/python3.11/lib-dynload" -type f -name '*.so' -print0 \
    | xargs -0 -r ldd
} | awk '
  /=> \/[^ ]+/ { print $3 }
  /^[[:space:]]*\/[^ ]+/ { print $1 }
' | sort -u > "$paths_file"

while IFS= read -r library; do
  rpm -qf --qf '%{NAME}\n' "$library" 2>/dev/null || true
done < "$paths_file" | sort -u > "$packages_file"

# ScanCode's PyICU extension needs the system ICU runtime even though the base
# Python interpreter itself does not link to it.
for package in libicu libstdc++ libgcc; do
  rpm -q "$package" >/dev/null 2>&1 && echo "$package" >> "$packages_file"
done
sort -u -o "$packages_file" "$packages_file"

mapfile -t packages < "$packages_file"
if [[ ${#packages[@]} -eq 0 ]]; then
  echo "No runtime RPM owners were detected." >&2
  exit 2
fi

printf '%s\n' "${packages[@]}" > "$OUTPUT_DIR/PACKAGES.txt"
if command -v dnf >/dev/null 2>&1 && dnf download --help >/dev/null 2>&1; then
  dnf download --resolve --alldeps --destdir "$OUTPUT_DIR" "${packages[@]}"
elif command -v yumdownloader >/dev/null 2>&1; then
  yumdownloader --resolve --destdir "$OUTPUT_DIR" "${packages[@]}"
else
  echo "Neither 'dnf download' nor 'yumdownloader' is available." >&2
  echo "Install the Kylin download plugin/yum-utils on this online build server and retry." >&2
  exit 2
fi

rpm_count=$(find "$OUTPUT_DIR" -maxdepth 1 -type f -name '*.rpm' | wc -l)
if [[ "$rpm_count" -eq 0 ]]; then
  echo "No RPM files were downloaded." >&2
  exit 2
fi
echo "downloaded $rpm_count RPM files to $OUTPUT_DIR"
