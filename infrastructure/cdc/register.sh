#!/usr/bin/env bash
# Ambiente de desenvolvimento do Compose. Execute depois que command criar o schema.
set -euo pipefail
cd "$(dirname "$0")/../.."
run_local_mysql() {
    docker compose exec -T mysql sh -c 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot command'
}
run_local_mysql <<< 'SELECT id, product_id, event_type, payload FROM outbox_cdc LIMIT 0'
run_local_mysql < infrastructure/cdc/grants.sql
url="http://127.0.0.1:${CONNECT_PORT:-8083}/connectors/cqrs-outbox"
curl -fsS --retry 30 --retry-delay 2 --retry-connrefused "${url%/*}" >/dev/null
config=$(cat infrastructure/cdc/connector.json)
if [[ "${CDC_EXACTLY_ONCE_SOURCE_SUPPORT:-disabled}" == enabled ]]; then
    config=$(sed 's/"exactly.once.support": "requested"/"exactly.once.support": "required"/' infrastructure/cdc/connector.json)
fi
if ! response=$(curl --fail-with-body -sS --retry 5 --retry-all-errors --retry-delay 2 -X PUT -H 'Content-Type: application/json' \
    --data-binary "$config" "$url/config"); then
    echo "$response" >&2
    exit 1
fi
for attempt in {1..45}; do
    status=$(curl -sS "$url/status")
    if [[ "$status" == *'"state":"FAILED"'* ]]; then
        echo "$status" >&2
        exit 1
    fi
    if [[ "$status" == *'"state":"RUNNING"'*'"tasks":['*'"state":"RUNNING"'* ]]; then
        echo "$status"
        exit 0
    fi
    sleep 2
done
echo "O conector não iniciou a tarefa a tempo. $status" >&2
exit 1
