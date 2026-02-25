#!/usr/bin/env bash
set -e

TOPIC="funnel_events"
MODE="${1:-none}"

while true; do
  TS="$(date -u +%Y-%m-%dT%H:%M:%SZ)"

  VIEWS=12
  CARTS=3
  PURCHASES=1

  if [ "$MODE" = "outage" ]; then
    PURCHASES=0
  fi

  i=0
  while [ $i -lt $VIEWS ]; do
    USER_ID=$(( (RANDOM % 20000) + 1 ))
    printf '{"event_type":"page_view","user_id":%d,"event_time":"%s","meta":{"mode":"%s"}}\n' "$USER_ID" "$TS" "$MODE" \
      | docker exec -i streaming-funnel-redpanda-1 rpk topic produce "$TOPIC" >/dev/null
    i=$((i+1))
  done

  i=0
  while [ $i -lt $CARTS ]; do
    USER_ID=$(( (RANDOM % 20000) + 1 ))
    printf '{"event_type":"add_to_cart","user_id":%d,"event_time":"%s","meta":{"mode":"%s"}}\n' "$USER_ID" "$TS" "$MODE" \
      | docker exec -i streaming-funnel-redpanda-1 rpk topic produce "$TOPIC" >/dev/null
    i=$((i+1))
  done

  i=0
  while [ $i -lt $PURCHASES ]; do
    USER_ID=$(( (RANDOM % 20000) + 1 ))
    printf '{"event_type":"purchase","user_id":%d,"event_time":"%s","meta":{"mode":"%s"}}\n' "$USER_ID" "$TS" "$MODE" \
      | docker exec -i streaming-funnel-redpanda-1 rpk topic produce "$TOPIC" >/dev/null
    i=$((i+1))
  done

  sleep 1
done
