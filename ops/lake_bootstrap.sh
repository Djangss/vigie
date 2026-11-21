#!/usr/bin/env bash
# Bootstrap Lakekeeper and create warehouse "vigie" on the lake bucket. Idempotent: a second run is a no-op.
# Run on the node after `docker compose up -d catalog`. The catalog is not published, so curl runs
# in a throwaway container on the compose network; S3 keys come from deploy/.env and are never printed.
set -euo pipefail
deploy="$(cd "$(dirname "$0")/../deploy" && pwd)"

docker run --rm --network deploy_default --env-file "$deploy/.env" curlimages/curl:8.17.0 sh -euc '
api=http://catalog:8181/management/v1
if ! curl -sf "$api/info" | grep -q "\"bootstrapped\":true"; then
  curl -sf -X POST "$api/bootstrap" -H "Content-Type: application/json" -d "{\"accept-terms-of-use\": true}"
  echo "catalog bootstrapped"
fi
if curl -sf "$api/warehouse" | grep -q "\"name\":\"vigie\""; then
  echo "warehouse vigie exists: no-op"
  exit 0
fi
# Hetzner has no STS: vended credentials and remote signing off, clients use their own S3 secret
body=$(printf "{\"warehouse-name\":\"vigie\",
  \"storage-profile\":{\"type\":\"s3\",\"bucket\":\"%s\",\"endpoint\":\"%s\",\"region\":\"eu-central\",
    \"flavor\":\"s3-compat\",\"path-style-access\":false,\"sts-enabled\":false,\"remote-signing-enabled\":false},
  \"storage-credential\":{\"type\":\"s3\",\"credential-type\":\"access-key\",
    \"access-key-id\":\"%s\",\"secret-access-key\":\"%s\"}}" \
  "$S3_LAKE_BUCKET" "$S3_LAKE_ENDPOINT" "$S3_ACCESS_KEY" "$S3_SECRET_KEY")
curl -sS --fail-with-body -X POST "$api/warehouse" -H "Content-Type: application/json" -d "$body" -w "\nwarehouse vigie created: HTTP %{http_code}\n"
'
