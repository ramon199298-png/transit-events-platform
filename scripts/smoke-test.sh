#!/usr/bin/env bash
# Post-deploy smoke test executed INSIDE the cluster (Event Hubs is private in prod):
# buys a ticket through ticketing-service and checks the event reached the broker (HTTP 201 is
# only returned after the broker acknowledged the produce).
set -euo pipefail
NS=transit
kubectl -n "$NS" rollout status deploy/ticketing-service --timeout=300s
kubectl -n "$NS" rollout status deploy/trip-service --timeout=300s
kubectl -n "$NS" rollout status deploy/notification-service --timeout=300s
# The transit namespace enforces Pod Security "restricted", so the probe pod declares a compliant securityContext.
# The script below is fed to `sh -s` through stdin.
OVERRIDES='{"spec":{"securityContext":{"runAsNonRoot":true,"runAsUser":100,"seccompProfile":{"type":"RuntimeDefault"}},
  "containers":[{"name":"smoke","image":"curlimages/curl:8.10.1","stdin":true,
  "securityContext":{"allowPrivilegeEscalation":false,"capabilities":{"drop":["ALL"]}},
  "command":["sh","-es"]}]}}'
kubectl -n "$NS" run "smoke-$RANDOM" --rm -i --restart=Never --image=curlimages/curl:8.10.1 --overrides="$OVERRIDES" <<'SMOKE'
    code=$(curl -s -o /tmp/r -w "%{http_code}" -X POST http://ticketing-service/tickets \
      -H "content-type: application/json" \
      -d "{\"trip_id\":\"SMOKE\",\"passenger_id\":\"smoke\",\"fare_mxn\":0,\"contact\":\"smoke@example.com\"}")
    cat /tmp/r; echo; test "$code" = "201"
SMOKE
echo "smoke test passed"
