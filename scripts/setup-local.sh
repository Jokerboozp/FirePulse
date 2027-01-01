#!/usr/bin/env bash
set -euo pipefail
umask 077
root="$(cd "$(dirname "$0")/.." && pwd)"
source "$root/scripts/lib/deployment.sh"
source "$root/scripts/lib/docker-bootstrap.sh"
env_file="$root/.env.local"
compose_file="$root/compose.local.yaml"
default_profiles=(emqx video embedding reranker)
deployment_options "$@"
print_deployment_profiles
ensure_deployment_env "$env_file"
if ! grep -q '^IOT_POSTGRES_DSN=' "$env_file"; then
  printf '\nIOT_POSTGRES_DSN=postgres://iot@%s:15432/iot?sslmode=disable\n' "$host" >> "$env_file"
fi
if [ "$skip_deps" = 0 ]; then (cd "$root" && go mod download && cd iot_front && npm ci); fi
configure_services
ensure_deployment_docker online
compose_command config --quiet
compose_command up -d --build --wait --wait-timeout "$timeout"
stop_excluded_services
