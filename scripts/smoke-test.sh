#!/usr/bin/env bash
# Post-deploy smoke test executed INSIDE the cluster (Event Hubs is private in prod):
# buys a ticket through ticketing-service and checks the event reached the broker (HTTP 201 is
# only returned after the broker acknowledged the produce).
set -euo pipefail
NS=transit
kubectl -n "$NS" rollout status deploy/ticketing-service --timeout=300s
kubectl -n "$NS" rollout status deploy/trip-service --timeout=300s
kubectl -n "$NS" rollout status deploy/notification-service --timeout=300s
# The transit namespace enforces Pod Security "restricted", so the probe pod declares a compliant
# securityContext. No stdin attach (flaky in CI): the pod runs its command, we wait for it to finish
# (it may sit Pending a while on a small node pool) and then read its logs and exit status.
POD="smoke-$RANDOM"
trap 'kubectl -n "$NS" delete pod "$POD" --ignore-not-found --wait=false >/dev/null 2>&1 || true' EXIT
SCRIPT='code=$(curl -sS -m 30 --retry 5 --retry-all-errors --retry-delay 3 -o /tmp/r -w "%{http_code}" -X POST http://ticketing-service/tickets -H "content-type: application/json" -d "{\"trip_id\":\"SMOKE\",\"passenger_id\":\"smoke\",\"fare_mxn\":0,\"contact\":\"smoke@example.com\"}"); cat /tmp/r; echo; echo "HTTP $code"; test "$code" = "201"'
kubectl -n "$NS" apply -f - <<EOF
apiVersion: v1
kind: Pod
metadata:
  name: $POD
  labels: { app.kubernetes.io/name: smoke-test }
spec:
  restartPolicy: Never
  securityContext:
    runAsNonRoot: true
    runAsUser: 100
    seccompProfile: { type: RuntimeDefault }
  containers:
    - name: smoke
      image: curlimages/curl:8.10.1
      command: ["sh", "-ec"]
      args:
        - $(printf '%s' "$SCRIPT" | python3 -c 'import json,sys; print(json.dumps(sys.stdin.read()))')
      resources:
        requests: { cpu: 10m, memory: 16Mi }
        limits: { cpu: 100m, memory: 64Mi }
      securityContext:
        allowPrivilegeEscalation: false
        capabilities: { drop: ["ALL"] }
EOF
phase=""
for _ in $(seq 1 60); do
  phase=$(kubectl -n "$NS" get pod "$POD" -o jsonpath='{.status.phase}' 2>/dev/null || true)
  case "$phase" in Succeeded|Failed) break ;; esac
  sleep 5
done
kubectl -n "$NS" logs "$POD" || true
if [ "$phase" != "Succeeded" ]; then
  echo "::error::smoke pod finished with phase '${phase:-unknown}'"
  kubectl -n "$NS" describe pod "$POD" | tail -25 || true
  exit 1
fi
echo "smoke test passed"
