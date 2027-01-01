#!/usr/bin/env bash
# Checks a running example: workers share a cache, and deletes reach other pods.
set -euo pipefail

kubectl rollout status deployment/podcache-bus --timeout=120s
kubectl rollout status deployment/podcache-example --timeout=120s
mapfile -t pods < <(kubectl get pods -l app=podcache-example -o name)
[ "${#pods[@]}" -eq 2 ]

call() { # pod method path
  kubectl exec "$1" -- python -c "
import urllib.request as u
print(u.urlopen(u.Request('http://localhost:8080$3', method='$2')).read().decode())"
}
field() { python3 -c "import json,sys; print(json.load(sys.stdin)['$1'])"; }

for pod in "${pods[@]}"; do
  for _ in $(seq 30); do
    [ "$(call "$pod" GET /stats | field bus_connected)" = 1 ] && break
    sleep 1
  done
  # Twenty requests spread over three workers must cause one load.
  kubectl exec "$pod" -- python -c "
import urllib.request as u, concurrent.futures as f
get = lambda _: u.urlopen('http://localhost:8080/users/42').read()
with f.ThreadPoolExecutor(20) as p: seen = set(p.map(get, range(20)))
assert len(seen) == 1, seen
print('one load for 20 requests:', seen.pop().decode())"
done

before=$(call "${pods[1]}" GET /users/42 | field loaded_at)
call "${pods[0]}" DELETE /users/42
sleep 1
after=$(call "${pods[1]}" GET /users/42 | field loaded_at)
[ "$before" != "$after" ] || { echo "the delete did not reach ${pods[1]}"; exit 1; }
echo "a delete in ${pods[0]} reached ${pods[1]}"
