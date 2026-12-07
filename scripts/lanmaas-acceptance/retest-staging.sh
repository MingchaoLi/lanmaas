#!/usr/bin/env bash
set -euo pipefail

suite_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
namespace=default
test_node=lanmaas01v.lx.cztt.qianxin-inc.cn
mock_name=lanmaas-incident-mock
mock_url="http://$mock_name.$namespace.svc:19081"
kube=(kubectl -n "$namespace")

node=$(kubectl --request-timeout=8s get node "$test_node" -o 'jsonpath={.metadata.name}')
if [[ "$node" != "$test_node" ]]; then
  printf '%s\n' 'The current Kubernetes context does not identify the Lanmaas test cluster.' >&2
  exit 1
fi
"${kube[@]}" rollout status "deployment/$mock_name" --timeout=180s

umask 077
output_dir=$(mktemp -d "${TMPDIR:-/tmp}/lanmaas-staging-replay.XXXXXX")
"${kube[@]}" port-forward --address 127.0.0.1 deployment/new-api-master :3000 >"$output_dir/port-forward.log" 2>&1 &
port_forward=$!
trap 'kill "$port_forward" 2>/dev/null || true; wait "$port_forward" 2>/dev/null || true' EXIT
trap 'exit 130' INT
trap 'exit 143' TERM

base_url=''
for ((attempt = 0; attempt < 40; attempt++)); do
  base_url=$(sed -n 's/^Forwarding from 127\.0\.0\.1:\([0-9][0-9]*\) -> 3000$/http:\/\/127.0.0.1:\1/p' "$output_dir/port-forward.log" | head -n 1)
  if [[ -n "$base_url" ]] || ! kill -0 "$port_forward" 2>/dev/null; then
    break
  fi
  sleep 0.25
done
if [[ -z "$base_url" ]]; then
  cat "$output_dir/port-forward.log" >&2
  exit 1
fi

printf 'Evidence: %s/validation.jsonl\n' "$output_dir"
python3 -B "$suite_dir/stage_replay.py" --base-url "$base_url" --mock-base-url "$mock_url" \
  --group "${LANMAAS_STAGING_GROUP:-}" --expected-quota "${LANMAAS_STAGING_EXPECTED_QUOTA:-42}" "$@" \
  | tee "$output_dir/validation.jsonl"
