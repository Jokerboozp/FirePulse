#!/usr/bin/env bash
default_profiles=(emqx video embedding reranker protocol-runner)

# Treat configuration as data. Never source an environment file.
deployment_secret() { od -An -N32 -tx1 /dev/urandom | tr -d ' \n'; }

ensure_deployment_env() {
  local file="$1" template tmp
  [ ! -f "$file" ] || return 0
  template="$(dirname "${BASH_SOURCE[0]}")/../../.env.example"
  tmp="$(mktemp "$file.tmp.XXXXXX")"
  sed -e "s/^IOT_JWT_SECRET=.*/IOT_JWT_SECRET=$(deployment_secret)/" \
      -e "s/^IOT_ADMIN_PASSWORD=.*/IOT_ADMIN_PASSWORD=$(deployment_secret)/" \
      -e "s/^POSTGRES_PASSWORD=.*/POSTGRES_PASSWORD=$(deployment_secret)/" \
      -e "s/^IOT_ZLM_SECRET=.*/IOT_ZLM_SECRET=$(deployment_secret)/" "$template" > "$tmp"
  ln "$tmp" "$file"
  rm "$tmp"
  echo "已生成配置，请在 $file 查看并保管登录凭据。"
}

join_csv() {
  local IFS=,
  printf '%s' "$*"
}

is_valid_profile() {
  local candidate="$1" item
  for item in ${default_profiles[@]+"${default_profiles[@]}"}; do
    [ "$item" = "$candidate" ] && return 0
  done
  return 1
}

append_profile_list() {
  local target_var="$1" raw="$2" IFS=, item trimmed found=0
  local -a parts=()
  read -r -a parts <<< "$raw"
  for item in ${parts[@]+"${parts[@]}"}; do
    trimmed="${item#"${item%%[![:space:]]*}"}"
    trimmed="${trimmed%"${trimmed##*[![:space:]]}"}"
    [ -n "$trimmed" ] || continue
    if ! is_valid_profile "$trimmed"; then
      echo "未知组件名：$trimmed（可选：$(join_csv ${default_profiles[@]+"${default_profiles[@]}"})）" >&2
      exit 2
    fi
    case "$target_var" in
      include_profiles) include_profiles+=("$trimmed");;
      exclude_profiles) exclude_profiles+=("$trimmed");;
      base_profiles) base_profiles+=("$trimmed");;
    esac
    found=1
  done
  if [ "$found" = 0 ]; then
    echo "缺少组件名" >&2
    exit 2
  fi
}

read_env_profiles() {
  local file="$1" line value
  [ -f "$file" ] || return 1
  line="$(grep -E '^[[:space:]]*COMPOSE_PROFILES=' "$file" | tail -n 1 || true)"
  [ -n "$line" ] || return 1
  value="${line#*=}"
  value="${value%$'\r'}"
  value="${value#\"}"
  value="${value%\"}"
  value="${value#\'}"
  value="${value%\'}"
  printf '%s' "$value"
}

set_env_profiles() {
  local file="$1" value="$2" tmp
  tmp="$(mktemp "$file.tmp.XXXXXX")"
  grep -Ev '^[[:space:]]*COMPOSE_PROFILES=' "$file" > "$tmp" || true
  printf 'COMPOSE_PROFILES=%s\n' "$value" >> "$tmp"
  mv "$tmp" "$file"
}

array_contains() {
  local needle="$1" item
  shift
  for item in "$@"; do
    [ "$item" = "$needle" ] && return 0
  done
  return 1
}

resolve_deployment_profiles() {
  local env_raw item
  local -a base_profiles=() enabled_profiles=()

  case "$profile_mode" in
    minimal)
      base_profiles=()
      ;;
    explicit)
      base_profiles=(${include_profiles[@]+"${include_profiles[@]}"})
      ;;
    default)
      if [ "${use_env_profiles:-0}" = 1 ] && env_raw="$(read_env_profiles "$env_file")"; then
        if [ -n "${env_raw//[[:space:],]/}" ]; then
          append_profile_list base_profiles "$env_raw"
        fi
      else
        base_profiles=(${default_profiles[@]+"${default_profiles[@]}"})
      fi
      ;;
  esac

  for item in ${base_profiles[@]+"${base_profiles[@]}"}; do
    if array_contains "$item" ${exclude_profiles[@]+"${exclude_profiles[@]}"}; then
      continue
    fi
    if ! array_contains "$item" ${enabled_profiles[@]+"${enabled_profiles[@]}"}; then
      enabled_profiles+=("$item")
    fi
  done

  enabled_profiles_csv="$(join_csv ${enabled_profiles[@]+"${enabled_profiles[@]}"})"
}

print_deployment_profiles() {
  if [ -n "${enabled_profiles_csv:-}" ]; then
    echo "启用可选组件：${enabled_profiles_csv}"
  else
    echo "启用可选组件：无（仅核心服务）"
  fi
}

# Parse only options shared by the delivery scripts.
deployment_options() {
  include_profiles=()
  exclude_profiles=()
  profile_mode=default
  skip_deps=0
  skip_runtime=0
  skip_archive=0
  timeout=300
  host=127.0.0.1
  output=offline-bundles
  target=generic
  project=()
  while [ "$#" -gt 0 ]; do
    case "$1" in
      --env-file) env_file="${2:?缺少配置文件}"; shift;;
      --project-name) project=(--project-name "${2:?缺少项目名}"); shift;;
      --health-timeout) timeout="${2:?缺少超时}"; shift;;
      --exclude|--without) append_profile_list exclude_profiles "${2:?缺少组件名}"; shift;;
      --profile) profile_mode=explicit; append_profile_list include_profiles "${2:?缺少组件名}"; shift;;
      --dependency-host) host="${2:?缺少主机}"; shift;;
      --dependencies-only|--skip-code-deps) skip_deps=1;;
      --skip-docker-runtime) skip_runtime=1;;
      --skip-bundle-archive) skip_archive=1;;
      --output-dir) output="${2:?缺少输出目录}"; shift;;
      --target-os) target="${2:?缺少目标系统}"; shift;;
      --with-reranker)
        if [ "$profile_mode" != default ]; then
          profile_mode=explicit
          append_profile_list include_profiles reranker
        fi
        ;;
      --minimal) profile_mode=minimal; include_profiles=();;
      --help|-h)
        echo "用法：$0 [--env-file FILE] [--exclude 组件[,组件...]] [--profile 组件[,组件...]] [--minimal] [--health-timeout SEC]"
        echo "默认部署全部组件（可选组件：$(join_csv ${default_profiles[@]+"${default_profiles[@]}"})）。"
        echo "使用 --exclude（或 --without）排除不需要的组件，可重复指定或逗号分隔；使用 --minimal 仅部署核心服务。"
        exit 0
        ;;
      *) echo "未知参数 $1" >&2; exit 2;;
    esac
    shift
  done
  [[ "$host" =~ ^[A-Za-z0-9._-]+$ && "$timeout" =~ ^[1-9][0-9]*$ ]] || exit 2
  resolve_deployment_profiles
}

compose_command() {
  COMPOSE_PROFILES="$enabled_profiles_csv" docker compose ${project[@]+"${project[@]}"} --env-file "$env_file" -f "$compose_file" "$@"
}

deployment_hash() {
  if command -v sha256sum >/dev/null 2>&1; then sha256sum < "$1"
  else shasum -a 256 < "$1"; fi | awk '{print $1}'
}

# 只切换内置地址，保留用户配置的外部服务和凭据。宿主机 API 使用已发布端口。
configure_services() {
  local tmp local_host="" secret=""
  if [[ "$compose_file" == */compose.local.yaml ]]; then local_host="$host"; fi
  if [[ ",$enabled_profiles_csv," == *,video,* ]]; then secret="$(deployment_secret)"; fi
  tmp="$(mktemp "$env_file.tmp.XXXXXX")"
  awk -v profiles=",$enabled_profiles_csv," -v host="$local_host" -v secret="$secret" '
    function endpoint(key, profile, address) {
      bundled[key] = address
      if (index(profiles, "," profile ",")) value[key] = address
    }
    BEGIN {
      endpoint("IOT_MQTT_BROKER", "emqx", host ? "tcp://" host ":1883" : "tcp://emqx:1883")
      endpoint("IOT_ZLM_URL", "video", host ? "http://" host ":18088" : "http://zlmediakit:80")
      endpoint("IOT_EMBEDDING_URL", "embedding", host ? "http://" host ":18093/v1" : "http://embedding:8080/v1")
      endpoint("IOT_RERANK_URL", "reranker", host ? "http://" host ":18094" : "http://reranker:8080")
      if (host) {
        if (value["IOT_EMBEDDING_URL"] || value["IOT_RERANK_URL"]) value["IOT_LOCAL_AI_HOSTS"] = "embedding,reranker," host
      } else endpoint("IOT_PROTOCOL_RUNNER_SOCKET", "protocol-runner", "/run/torchlink/runner.sock")
      if (secret) {
        bundled["IOT_ZLM_SECRET"] = "change-me-zlm-secret"
        value["IOT_ZLM_SECRET"] = secret
      }
    }
    {
      pos = index($0, "=")
      key = substr($0, 1, pos-1)
      if (key in bundled || key in value) {
        old = substr($0, pos+1)
        if (old == "" || old == bundled[key]) $0 = key "=" value[key]
        seen[key] = 1
      }
      print
    }
    END { for (key in value) if (!seen[key] && value[key] != "") print key "=" value[key] }
  ' "$env_file" > "$tmp"
  mv "$tmp" "$env_file"
  # 离线包的 COMPOSE_PROFILES 记录可用镜像，不能被单次排除覆盖。
  if [ "${use_env_profiles:-0}" != 1 ]; then
    set_env_profiles "$env_file" "$enabled_profiles_csv"
  fi
}

# Compose 不会停止上次部署启用、本次被排除的服务。
stop_excluded_services() {
  local component
  local -a disabled=()
  for component in "${default_profiles[@]}"; do
    if [[ ",$enabled_profiles_csv," != *",$component,"* ]]; then
      disabled+=("${component/video/zlmediakit}")
    fi
  done
  if [ "${#disabled[@]}" -gt 0 ]; then
    compose_command --profile '*' stop "${disabled[@]}"
  fi
}
