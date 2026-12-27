# Shared by pg-backup.sh and pg-restore.sh. Never source a deployment .env.
umask 077
declare -F deployment_hash >/dev/null 2>&1 || source "$(cd "$(dirname "${BASH_SOURCE[0]}")" && pwd)/deployment.sh"
compose_file="${IOT_COMPOSE_FILE:-compose.yaml}"
case "${compose_file##*/}" in
  compose.local.yaml) default_env=.env.local ;;
  compose.offline.yaml) default_env=.env.offline ;;
  *) default_env=.env.online ;;
esac
compose=(docker compose --env-file "${IOT_ENV_FILE:-$default_env}" -f "$compose_file")

pg_tool() {
  local tool="$1"
  shift
  if [[ -n "${IOT_POSTGRES_DSN:-}" ]]; then
    "$tool" "$@"
  else
    "${compose[@]}" exec -T postgres "$tool" "$@"
  fi
}

database=(-U "${POSTGRES_USER:-iot}" -d "${POSTGRES_DB:-iot}")
if [[ -n "${IOT_POSTGRES_DSN:-}" ]]; then database=(-d "$IOT_POSTGRES_DSN"); fi
