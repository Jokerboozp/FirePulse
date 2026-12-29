#!/usr/bin/env bash
set -euo pipefail
umask 077
root="$(cd "$(dirname "$0")/.." && pwd)"
source "$root/scripts/lib/deployment.sh"
source "$root/scripts/lib/docker-bootstrap.sh"
env_file="$root/.env.online"
compose_file="$root/compose.yaml"
default_profiles=(emqx video embedding reranker protocol-runner)
deployment_options "$@"
print_deployment_profiles
ensure_deployment_env "$env_file"
ensure_deployment_docker online
compose_command config --quiet
compose_command up -d --build --wait --wait-timeout "$timeout"
