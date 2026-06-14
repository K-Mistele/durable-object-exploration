#!/usr/bin/env bash
set -euo pipefail

usage() {
  cat <<'USAGE'
Usage:
  CLOUDFLARE_API_TOKEN=... CLOUDFLARE_ACCOUNT_ID=... \
    scripts/ensure-artifacts-push-subscription.sh <repo> [queue] [namespace]

Example:
  CLOUDFLARE_API_TOKEN=... CLOUDFLARE_ACCOUNT_ID=de6f... \
    scripts/ensure-artifacts-push-subscription.sh synclayer artifacts-push-events default

Creates or updates the repo-level Artifacts push event subscription:
  artifacts.repo(namespace, repo) pushed -> queue
USAGE
}

if [[ "${1:-}" == "-h" || "${1:-}" == "--help" ]]; then
  usage
  exit 0
fi

REPO="${1:?missing repo name; run with --help}"
QUEUE="${2:-artifacts-push-events}"
NAMESPACE="${3:-default}"
EVENT="pushed"
NAME="${NAMESPACE}-${REPO}-pushes"

: "${CLOUDFLARE_API_TOKEN:?CLOUDFLARE_API_TOKEN is required}"
: "${CLOUDFLARE_ACCOUNT_ID:?CLOUDFLARE_ACCOUNT_ID is required}"

API="https://api.cloudflare.com/client/v4/accounts/${CLOUDFLARE_ACCOUNT_ID}"

api() {
  local method="$1"
  local path="$2"
  local body="${3:-}"
  if [[ -n "$body" ]]; then
    curl -fsS \
      -X "$method" \
      -H "Authorization: Bearer ${CLOUDFLARE_API_TOKEN}" \
      -H "Content-Type: application/json" \
      --data "$body" \
      "${API}${path}"
  else
    curl -fsS \
      -X "$method" \
      -H "Authorization: Bearer ${CLOUDFLARE_API_TOKEN}" \
      -H "Content-Type: application/json" \
      "${API}${path}"
  fi
}

require_success() {
  local response="$1"
  if [[ "$(jq -r '.success // true' <<<"$response")" != "true" ]]; then
    jq . <<<"$response" >&2
    exit 1
  fi
}

queues_response="$(api GET "/queues")"
require_success "$queues_response"

queue_id="$(jq -r --arg q "$QUEUE" '
  (.result // .)[] | select((.queue_name // .name) == $q) | (.queue_id // .id)
' <<<"$queues_response" | head -n 1)"

if [[ -z "$queue_id" || "$queue_id" == "null" ]]; then
  echo "Queue not found: ${QUEUE}" >&2
  jq . <<<"$queues_response" >&2
  exit 1
fi

subscriptions_response="$(api GET "/event_subscriptions/subscriptions?queue_id=${queue_id}&per_page=100")"
require_success "$subscriptions_response"

existing_id="$(jq -r --arg queue_id "$queue_id" --arg ns "$NAMESPACE" --arg repo "$REPO" --arg event "$EVENT" '
  (.result // .)[]
  | select(.destination.queue_id == $queue_id)
  | select(.source.type == "artifacts.repo")
  | select(.source.namespace == $ns)
  | select((.source.repo_name // .source.repoName) == $repo)
  | select((.events // []) | index($event))
  | .id
' <<<"$subscriptions_response" | head -n 1)"

make_body() {
  local repo_field="$1"
  if [[ "$repo_field" == "repo_name" ]]; then
    jq -n \
      --arg name "$NAME" \
      --arg queue_id "$queue_id" \
      --arg namespace "$NAMESPACE" \
      --arg repo "$REPO" \
      --arg event "$EVENT" \
      '{name:$name, enabled:true, source:{type:"artifacts.repo", namespace:$namespace, repo_name:$repo}, destination:{type:"queues.queue", queue_id:$queue_id}, events:[$event]}'
  else
    jq -n \
      --arg name "$NAME" \
      --arg queue_id "$queue_id" \
      --arg namespace "$NAMESPACE" \
      --arg repo "$REPO" \
      --arg event "$EVENT" \
      '{name:$name, enabled:true, source:{type:"artifacts.repo", namespace:$namespace, repoName:$repo}, destination:{type:"queues.queue", queue_id:$queue_id}, events:[$event]}'
  fi
}

if [[ -n "$existing_id" && "$existing_id" != "null" ]]; then
  body="$(make_body repo_name)"
  update_response="$(api PATCH "/event_subscriptions/subscriptions/${existing_id}" "$body")"
  require_success "$update_response"
  jq . <<<"$update_response"
  exit 0
fi

body="$(make_body repo_name)"
set +e
create_response="$(api POST "/event_subscriptions/subscriptions" "$body" 2>&1)"
status=$?
set -e

if [[ $status -ne 0 ]] || [[ "$(jq -r '.success // false' <<<"$create_response" 2>/dev/null || true)" != "true" ]]; then
  body="$(make_body repoName)"
  create_response="$(api POST "/event_subscriptions/subscriptions" "$body")"
fi

require_success "$create_response"
jq . <<<"$create_response"
