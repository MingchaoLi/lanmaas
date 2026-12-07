#!/usr/bin/env bash
set -euo pipefail

if [[ $# -lt 2 ]]; then
  printf 'Usage: bash %s <test-Lanmaas-URL> <new-client-profile.json> [--ttl-minutes N]\n' "$0" >&2
  exit 2
fi

suite_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
client_url=$1
profile=$2
shift 2

bash "$suite_dir/deploy-mock.sh"
bash "$suite_dir/retest-staging.sh" --client-url "$client_url" --profile "$profile" "$@"
