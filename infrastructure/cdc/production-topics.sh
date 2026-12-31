#!/usr/bin/env bash
# Executar antes do primeiro worker. Não altera a atribuição de réplicas de tópicos existentes.
set -euo pipefail
mode=${1:---verify}
if [[ "$mode" != --verify && "$mode" != --create ]]; then
    echo "Uso: $0 [--verify|--create]" >&2
    exit 2
fi
cli=("${KAFKA_BIN:-/opt/kafka/bin}/kafka-topics.sh" --bootstrap-server "${CDC_KAFKA_BOOTSTRAP_SERVERS:?}")
if [[ -n "${KAFKA_CLIENT_CONFIG:-}" ]]; then
    cli+=(--command-config "$KAFKA_CLIENT_CONFIG")
fi

ensure_topic() {
    local topic=$1 partitions=$2 policy=$3 description
    shift 3
    if [[ "$mode" == --create ]]; then
        "${cli[@]}" --create --if-not-exists --topic "$topic" --partitions "$partitions" \
            --replication-factor 3 --config min.insync.replicas=2 --config "cleanup.policy=$policy" "$@"
    fi
    description=$("${cli[@]}" --describe --topic "^${topic//./[.]}$")
    echo "$description"
    # Verifica cada partição, pois uma reatribuição parcial pode deixar fatores diferentes.
    if ! awk -v count="$partitions" '
        /Partition: / {
            seen++
            for (i=1; i<=NF; i++) {
                if ($i == "Replicas:" && split($(i+1), ids, ",") >= 3) replicated++
                if ($i == "Isr:" && split($(i+1), ids, ",") >= 2) available++
            }
        }
        END { exit !(seen == count && replicated == seen && available == seen) }
    ' <<< "$description" || [[ "$description" != *"cleanup.policy=$policy"* ||
                               "$description" != *"min.insync.replicas=2"* ]]; then
        echo "Revise as partições, a replicação, ISR e políticas de $topic antes de iniciar o Connect." >&2
        return 1
    fi
    if [[ "$policy" == delete && ( "$description" != *"retention.ms=-1"* || "$description" != *"retention.bytes=-1"* ) ]]; then
        echo "O histórico de schema deve ter retenção ilimitada." >&2
        return 1
    fi
}

ensure_topic cqrs.connect.configs 1 compact
ensure_topic cqrs.connect.offsets 25 compact
ensure_topic cqrs.connect.status 5 compact
ensure_topic cqrs.mysql.schema-history 1 delete --config retention.ms=-1 --config retention.bytes=-1
