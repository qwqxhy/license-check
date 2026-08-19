#!/usr/bin/env bash
set -euo pipefail

port=${LICENSE_API_PORT:-8002}
base_url=${LICENSE_API_BASE_URL:-http://127.0.0.1:$port}
curl -fsS "$base_url/health"
echo
curl -fsS "$base_url/api/license/v1/metrics/repos/count"
echo
