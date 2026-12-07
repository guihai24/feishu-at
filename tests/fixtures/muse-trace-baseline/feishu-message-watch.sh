#!/usr/bin/env bash
# Feishu real-time watch: wakes an agent when the WebSocket listener has
# written new message events to events/. Dedupes via a woken-state file so
# one event wakes exactly one agent; unprocessed files re-wake after 10 min.
set -euo pipefail
source "$HATCH_HOOK_RUNTIME"

EVENTS_DIR="$HOME/workspace/custom-connectors/custom.feishu/events"
STATE_FILE="$HOME/hooks/state/feishu-message-watch.json"
mkdir -p "$HOME/hooks/state" "$EVENTS_DIR"

now=$(date +%s)

# Current event files as {message_id: mtime_epoch}
events_json=$(find "$EVENTS_DIR" -maxdepth 1 -name 'om_*.json' -type f -printf '%f %T@\n' 2>/dev/null \
  | sed 's/\.json / /' \
  | jq -R -s -c 'split("\n") | map(select(length > 0) | split(" ") | {(.[0]): (.[1] | tonumber | floor)}) | add // {}')

# Woken state as {message_id: last_wake_epoch}
woken_json='{}'
[ -f "$STATE_FILE" ] && woken_json=$(jq -c '.woken // {}' "$STATE_FILE" 2>/dev/null || echo '{}')

# Wake for ids never woken, or woken >600s ago with the file still present.
to_wake=$(jq -n -c --argjson events "$events_json" --argjson woken "$woken_json" --argjson now "$now" '
  ($events | keys) as $ids
  | [ $ids[] | select(($woken[.] // null) == null or ($now - $woken[.] > 600)) ]')

count=$(echo "$to_wake" | jq 'length')

save_state() {
  # $1 = new woken object (compact JSON)
  if [ "${HATCH_HOOK_DRY_RUN:-0}" != "1" ]; then
    echo "{\"woken\": $1}" > "$STATE_FILE.tmp" && mv "$STATE_FILE.tmp" "$STATE_FILE"
  fi
}

if [ "$count" -gt 0 ]; then
  # Collab ingest (COLLAB/0.1): run the deterministic protocol check on each
  # new message BEFORE waking the model. Routes: ordinary (normal chat),
  # collab (consumed task, worker claims it), quarantined (skip, logged),
  # failed (ingest error, retry next cycle). If the batch helper is missing
  # or crashes, fall back to waking everything as ordinary (old behavior).
  COLLAB_BATCH="$HOME/workspace/custom-connectors/custom.feishu/collab-v01/collab-ingest-batch.py"
  wake_ids="$to_wake"
  if [ -x "$COLLAB_BATCH" ]; then
    ingest_out=$(echo "$to_wake" | jq -r '.[]' | xargs -r python3 "$COLLAB_BATCH" 2>/dev/null) || ingest_out=''
    if [ -n "$ingest_out" ]; then
      wake_ids=$(echo "$ingest_out" | jq -c '(.ordinary + .collab)')
      # Quarantined: event file already recorded in the ledger; remove it so
      # it is not retried, and note it for the operator.
      echo "$ingest_out" | jq -r '.quarantined[]?' | while read -r qid; do
        [ -n "$qid" ] && rm -f "$EVENTS_DIR/$qid.json" \
          && echo "$(date -Is) quarantined $qid" >> "$HOME/workspace/custom-connectors/custom.feishu/collab-v01/quarantine.log"
      done
      # Failed ingests stay un-woken (their event files remain) so the next
      # cycle retries them; they are excluded from wake_ids above.
      failed_ids=$(echo "$ingest_out" | jq -c '.failed')
      if [ "$failed_ids" != "[]" ]; then
        to_wake=$(echo "$to_wake" | jq -c --argjson failed "$failed_ids" 'map(select(. as $m | $failed | index($m) | not))')
      fi
    fi
  fi
  wake_count=$(echo "$wake_ids" | jq 'length')
  new_woken=$(jq -n -c --argjson events "$events_json" --argjson woken "$woken_json" --argjson wake "$to_wake" --argjson now "$now" '
    (($woken | with_entries(select(.key as $k | $events | has($k)))) + ([$wake[] | {(.) : $now}] | add // {}))')
  save_state "$new_woken"
  if [ "$wake_count" -gt 0 ]; then
    wake "feishu_new_messages" "{\"count\": $wake_count, \"message_ids\": $wake_ids}"
  else
    silent "feishu events ingested, none to wake (quarantined or failed)"
  fi
else
  pruned=$(jq -n -c --argjson events "$events_json" --argjson woken "$woken_json" '
    $woken | with_entries(select(.key as $k | $events | has($k)))')
  save_state "$pruned"
  silent "no new feishu events"
fi
