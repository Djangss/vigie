#!/usr/bin/env bash
# Retry terraform apply until A1 capacity frees up. Paris has one AD, so only retry.
cd "$(dirname "$0")"
n=0
while :; do
  n=$((n+1)); echo "== try $n $(date -Is)"
  out=$(terraform apply -auto-approve -no-color 2>&1); rc=$?
  echo "$out" | tail -5
  [ $rc -eq 0 ] && { echo "== DONE"; terraform output; exit 0; }
  echo "$out" | grep -qiE 'out of host capacity|InternalError|TooManyRequests' || { echo "== non-capacity error, stopping"; echo "$out" | grep -i error | head; exit 1; }
  sleep 90
done
