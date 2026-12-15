#!/bin/sh
# Register (or update) the vin-cdc connector. PUT /config is idempotent, so make up
# can run this on every start. The CDC password stays in the connect worker's
# environment and is resolved by EnvVarConfigProvider, never stored in Kafka.
set -eu
CONNECT_URL="${CONNECT_URL:-http://connect:8083}"

for attempt in $(seq 1 60); do
    if curl -fsS "$CONNECT_URL/connectors" >/dev/null 2>&1; then break; fi
    [ "$attempt" -eq 60 ] && { echo "Kafka Connect not reachable at $CONNECT_URL" >&2; exit 1; }
    sleep 2
done

curl -fsS -X PUT -H "Content-Type: application/json" \
    --data @/debezium/vin-cdc.json "$CONNECT_URL/connectors/vin-cdc/config" >/dev/null

for attempt in $(seq 1 60); do
    status="$(curl -fsS "$CONNECT_URL/connectors/vin-cdc/status" || true)"
    case "$status" in
        *'"tasks":[{"id":0,"state":"RUNNING"'*)
            echo "vin-cdc connector RUNNING"; exit 0 ;;
        *'"state":"FAILED"'*)
            echo "vin-cdc connector FAILED: $status" >&2; exit 1 ;;
    esac
    sleep 2
done
echo "vin-cdc connector did not reach RUNNING" >&2
exit 1
