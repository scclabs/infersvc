#!/usr/bin/env bash
set -euo pipefail

# Verify all webhook paths generated in config/webhook/manifests.yaml are mirrored
# in charts/infersvc/templates/webhook.yaml.
WEBHOOK_PATHS=$(grep -E "^\s+path:\s+/" config/webhook/manifests.yaml | awk '{print $2}' | sort -u)
for p in $WEBHOOK_PATHS; do
  if ! grep -q "$p" charts/infersvc/templates/webhook.yaml; then
    echo "ERROR: webhook path $p is missing from charts/infersvc/templates/webhook.yaml" >&2
    exit 1
  fi
done

# Verify every API group present in config/rbac/role.yaml appears in charts/infersvc/templates/rbac.yaml.
RBAC_GROUPS=$(grep -E "^\s+- " config/rbac/role.yaml | grep -E "\.io|\.dev|\.sh" | awk '{print $2}' | tr -d '"' | sort -u)
for g in $RBAC_GROUPS; do
  if ! grep -q "$g" charts/infersvc/templates/rbac.yaml; then
    echo "ERROR: RBAC apiGroup $g is missing from charts/infersvc/templates/rbac.yaml" >&2
    exit 1
  fi
done

echo "Consistency check passed: webhook paths and RBAC apiGroups are in sync."
