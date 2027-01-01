#!/usr/bin/env bash
set -euo pipefail
umask 077
root="$(cd "$(dirname "$0")/.." && pwd)"
source "$root/scripts/lib/deployment.sh"
source "$root/scripts/lib/docker-bootstrap.sh"
env_file="$root/.env.distributed"
compose_file="$root/compose.distributed.yaml"
deployment_options "$@"
print_deployment_profiles
if [ ! -f "$env_file" ]; then
  (set -C; printf 'FP_PASSWORD=%s\nFP_JWT=%s\nFP_ADMIN_PASSWORD=%s\n' \
    "$(deployment_secret)" "$(deployment_secret)" "$(deployment_secret)" > "$env_file")
fi
configure_services
ensure_deployment_docker online
compose_command config --quiet
compose_command up -d --build --wait --wait-timeout "$timeout" \
  --scale api="${FP_API_REPLICAS:-2}" --scale ingestor="${FP_INGESTOR_REPLICAS:-2}" \
  --scale processor="${FP_PROCESSOR_REPLICAS:-3}"
stop_excluded_services
