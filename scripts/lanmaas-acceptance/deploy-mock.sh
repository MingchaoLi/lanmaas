#!/usr/bin/env bash
set -euo pipefail

suite_dir=$(cd -- "$(dirname -- "${BASH_SOURCE[0]}")" && pwd)
namespace=default
test_node=lanmaas01v.lx.cztt.qianxin-inc.cn
mock_name=lanmaas-incident-mock
mock_image=${LANMAAS_STAGING_MOCK_IMAGE:-python:3.12-alpine}
kube=(kubectl -n "$namespace")

if ! [[ "$mock_image" =~ ^[a-zA-Z0-9][a-zA-Z0-9._/@:-]*$ ]]; then
  printf '%s\n' 'Invalid LANMAAS_STAGING_MOCK_IMAGE.' >&2
  exit 2
fi

node=$(kubectl --request-timeout=8s get node "$test_node" -o 'jsonpath={.metadata.name}')
if [[ "$node" != "$test_node" ]]; then
  printf '%s\n' 'The current Kubernetes context does not identify the Lanmaas test cluster.' >&2
  exit 1
fi
if command -v sha256sum >/dev/null; then
  checksum=$(sha256sum "$suite_dir/mock_upstream.py" | awk '{print $1}')
else
  checksum=$(shasum -a 256 "$suite_dir/mock_upstream.py" | awk '{print $1}')
fi
"${kube[@]}" create configmap "$mock_name" \
  --from-file="mock_upstream.py=$suite_dir/mock_upstream.py" \
  --dry-run=client -o yaml | "${kube[@]}" apply -f -
"${kube[@]}" apply -f - <<YAML
apiVersion: apps/v1
kind: Deployment
metadata:
  name: $mock_name
spec:
  replicas: 1
  strategy:
    type: Recreate
  selector:
    matchLabels:
      app: $mock_name
  template:
    metadata:
      labels:
        app: $mock_name
      annotations:
        lanmaas/fixture-sha256: "$checksum"
    spec:
      automountServiceAccountToken: false
      containers:
        - name: upstream
          image: "$mock_image"
          imagePullPolicy: IfNotPresent
          command: ["python3", "-B", "/fixture/mock_upstream.py"]
          args: ["--host", "0.0.0.0", "--port", "19081", "--claude-bad-sse-delay", "60"]
          ports:
            - name: http
              containerPort: 19081
          resources:
            requests:
              cpu: 20m
              memory: 32Mi
            limits:
              cpu: 150m
              memory: 96Mi
          readinessProbe:
            httpGet: {path: /healthz, port: http}
          livenessProbe:
            httpGet: {path: /healthz, port: http}
          securityContext:
            runAsNonRoot: true
            runAsUser: 10001
            allowPrivilegeEscalation: false
            readOnlyRootFilesystem: true
            capabilities:
              drop: ["ALL"]
          volumeMounts:
            - name: fixture
              mountPath: /fixture
              readOnly: true
      volumes:
        - name: fixture
          configMap:
            name: $mock_name
---
apiVersion: v1
kind: Service
metadata:
  name: $mock_name
spec:
  type: ClusterIP
  selector:
    app: $mock_name
  ports:
    - name: http
      port: 19081
      targetPort: http
YAML

"${kube[@]}" rollout status "deployment/$mock_name" --timeout=180s
mock_url="http://$mock_name.$namespace.svc:19081"
printf 'Mock upstream: %s\n' "$mock_url"
