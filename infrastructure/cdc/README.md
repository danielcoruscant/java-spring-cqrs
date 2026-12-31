# Operação CDC

[Início](../../README.md) · [Como ativar o CDC](../../docs/roteiro.md#10-modo-cdc) · [Fluxo](../../docs/fluxos.md#3-publicação-por-cdc)

No modo CDC, o Debezium (dentro do Kafka Connect) lê a tabela `outbox_cdc` pelo binlog do MySQL e publica no `tp-query`.

**Sumário:** [Componentes](#componentes) · [Comandos úteis](#comandos-úteis) · [Variáveis](#variáveis) · [Recuperação automática](#recuperação-automática) · [Monitoramento](#monitoramento) · [Testes de falha](#testes-de-falha) · [Exactly-once](#exactly-once) · [Produção](#produção)

## Componentes

| Componente | Função |
| --- | --- |
| `connect` (3 réplicas) | Workers do Kafka Connect. Só um executa a tarefa de cada vez |
| `connect-api` (HAProxy) | Expõe a API REST em `localhost:8083` |
| [connector.json](connector.json) | Configuração do Debezium |
| [register.sh](register.sh) | Cria o usuário no MySQL e registra o conector (**só ambiente local**) |
| [drain.py](drain.py) | Verifica se a outbox esvaziou antes de voltar para polling |

Se o worker da tarefa cair, outro assume.

## Comandos úteis

Subir o Connect e registrar o conector (com o `command` já rodando em CDC):

```bash
docker compose up -d --wait connect-api
bash infrastructure/cdc/register.sh
```

Estado do conector (`tasks[0].worker_id` mostra qual worker está lendo):

```bash
curl http://localhost:8083/connectors/cqrs-outbox/status
```

Posição atual no binlog:

```bash
curl http://localhost:8083/connectors/cqrs-outbox/offsets
```

Logs:

```bash
docker compose --profile cdc logs --tail=100 connect
```

Reiniciar o que estiver com falha (depois de corrigir a causa):

```bash
curl -i -X POST 'http://localhost:8083/connectors/cqrs-outbox/restart?includeTasks=true&onlyFailed=true'
```

Situação da outbox (execute no MySQL, banco `command`):

```sql
SELECT COUNT(*) - COUNT(c.event_id) AS sem_confirmacao,
       COUNT(c.event_id)            AS em_retencao
FROM outbox_cdc e LEFT JOIN outbox_cdc_confirmations c
  ON c.event_id = e.id AND c.product_id = e.product_id
 AND c.topic = 'tp-query' AND c.payload_sha256 = SHA2(e.payload, 256);
```

Depois de alterar o `connector.json`, rode o `register.sh` de novo. Ele atualiza o conector existente.

## Variáveis

### Limpeza da outbox (`command`)

| Variável | Padrão | Função |
| --- | --- | --- |
| `OUTBOX_CDC_RETENTION_SECONDS` | 3600 | Tempo que o evento confirmado fica guardado |
| `OUTBOX_CDC_CLEANUP_INTERVAL_MS` | 10000 | Intervalo da limpeza |
| `OUTBOX_CDC_BATCH_SIZE` | 1000 | Eventos apagados por ciclo |

### Recuperação e monitoramento (`command`)

| Variável | Padrão | Função |
| --- | --- | --- |
| `CDC_CONNECT_URL` | `http://localhost:8083` | API do Connect |
| `CDC_RECOVERY_ENABLED` | `true` | Reinício automático |
| `CDC_RECOVERY_INTERVAL_MS` | 5000 | Intervalo de verificação |
| `CDC_RECOVERY_MAX_ATTEMPTS` | 5 | Reinícios por incidente |
| `CDC_RECOVERY_INITIAL_DELAY_MS` | 20000 | Teto da primeira espera |
| `CDC_RECOVERY_MAX_DELAY_MS` | 300000 | Espera máxima |
| `CDC_RECOVERY_STABLE_MS` | 60000 | Tempo saudável para encerrar o incidente |
| `CDC_RECOVERY_ALERT_URL` | vazio | Webhook de alerta (opcional) |
| `CDC_MONITOR_ENABLED` | `true` | Métricas no log |
| `CDC_MONITOR_INTERVAL_MS` | 30000 | Intervalo das métricas |
| `CDC_MAX_BINLOG_BYTES` | 67108864 | Alerta de atraso no binlog (64 MiB) |
| `CDC_MAX_PENDING` | 1000 | Alerta de eventos sem confirmação |
| `CDC_MAX_AGE_SECONDS` | 300 | Alerta de idade da pendência mais antiga |

### Infraestrutura (Docker Compose)

| Variável | Padrão | Função |
| --- | --- | --- |
| `MYSQL_BINLOG_EXPIRE_LOGS_SECONDS` | 2592000 (30 dias) | Retenção do binlog |
| `CDC_OFFSET_FLUSH_INTERVAL_MS` | 5000 | Frequência de gravação da posição |
| `CDC_REBALANCE_MAX_DELAY_MS` | 5000 | Espera pela volta de um worker |
| `CDC_MYSQL_PASSWORD` | `cdc-local` | Senha do usuário do Debezium |
| `CDC_EXACTLY_ONCE_SOURCE_SUPPORT` | `disabled` | Veja [Exactly-once](#exactly-once) |

Mantenha a retenção do binlog maior que a maior parada que você pretende suportar.

## Recuperação automática

O `command` verifica o conector a cada 5 s. Se o conector estiver `RUNNING` e a tarefa `FAILED`:

1. Registra `DETECTED` e aguarda (10–20 s na primeira vez, depois o dobro a cada vez, até 5 min).
2. Pede o reinício ao Connect, no máximo 5 vezes.
3. Se continuar falhando, registra `EXHAUSTED` e para de tentar. **Corrija a causa** e reinicie manualmente.
4. Após 60 s saudável, registra `RECOVERED` e encerra o incidente.

Falhas do **próprio conector** não são reiniciadas automaticamente.

Os três eventos (`DETECTED`, `EXHAUSTED`, `RECOVERED`) vão para o log e para o webhook, se configurado.

Ver o incidente aberto (sem linhas = nenhum):

```sql
SELECT connector, attempts, next_attempt_at, running_since, exhausted
FROM command.cdc_task_recovery;
```

### Recuperação dos dados

O conector usa `snapshot.mode=when_needed`: retoma de onde parou e, se a posição não existir mais, relê a `outbox_cdc` em ordem. Isso pode gerar repetições, que a projeção ignora. Não recupera linhas já apagadas. Não altere offsets manualmente nem pule eventos.

## Monitoramento

Procure por `CdcMonitor` nos logs do `command`.

| Métrica | Significado | Se estiver subindo |
| --- | --- | --- |
| `binlog_lag_bytes` | Distância aproximada até o fim do binlog | Confira o estado do conector e da tarefa |
| `unconfirmed` | Eventos sem confirmação | Confira o grupo `cqrs-outbox-cdc-confirmations` e o MySQL |
| `oldest_unconfirmed_seconds` | Idade da pendência mais antiga | Idem |

`binlog_lag_bytes` inclui o tráfego de outras tabelas. Sozinho, não prova atraso. Com várias instâncias, use o valor máximo, não a soma.

Verificar o consumidor de confirmações:

```bash
docker compose exec -T kafka /opt/kafka/bin/kafka-consumer-groups.sh \
  --bootstrap-server kafka:29092 --describe --group cqrs-outbox-cdc-confirmations
```

## Testes de falha

Gere os JARs antes (`./mvnw clean package`). Os scripts usam ambientes temporários e não afetam o seu.

| Comando | O que faz |
| --- | --- |
| `python3 infrastructure/cdc/smoke.py` | Provoca falha na tarefa, derruba o Connect, expira o binlog e troca de estratégia |
| `python3 infrastructure/cdc/failover.py` | Mata o worker que executa a tarefa e confere a troca |

Não apague binlogs ou offsets no seu próprio ambiente para testar.

## Exactly-once

O padrão é `disabled` (entrega “pelo menos uma vez”).

Em um ambiente **novo**, exporte a variável antes de subir os workers e de rodar o `register.sh`:

```bash
export CDC_EXACTLY_ONCE_SOURCE_SUPPORT=enabled
```

Em um cluster **existente**, atualize todos os workers para `preparing` e só depois para `enabled`, configure as ACLs transacionais e use `exactly.once.support=required` no conector ([guia do Kafka Connect](https://kafka.apache.org/41/kafka-connect/user-guide/)).

Isso cobre apenas a gravação da origem no Kafka. Não cobre um novo snapshot nem as gravações no MongoDB e no MySQL, então a idempotência continua necessária.

## Produção

O ambiente local usa 1 broker e réplica 1. Em produção, use pelo menos 3 brokers.

**1. Criar e conferir os tópicos internos** (configure `CDC_KAFKA_BOOTSTRAP_SERVERS`, `KAFKA_BIN` e, se houver autenticação, `KAFKA_CLIENT_CONFIG`):

```bash
bash infrastructure/cdc/production-topics.sh --create
bash infrastructure/cdc/production-topics.sh --verify
```

| Tópico | Partições | Réplicas | Configuração |
| --- | ---: | ---: | --- |
| `cqrs.connect.configs` | 1 | 3 | compactado |
| `cqrs.connect.offsets` | 25 | 3 | compactado |
| `cqrs.connect.status` | 5 | 3 | compactado |
| `cqrs.mysql.schema-history` | 1 | 3 | retenção ilimitada, sem compactação |

Todos com `min.insync.replicas=2`. Não apague e recrie tópicos internos para mudar o número de réplicas. Faça uma reatribuição de partições.

**2. Subir os workers** com a [configuração de produção](compose.production.yml):

```bash
docker compose -f docker-compose.yml -f infrastructure/cdc/compose.production.yml \
  --profile cdc up -d --wait connect-api
```

**3. Configurar** MySQL (`CDC_MYSQL_HOST`, `CDC_MYSQL_PASSWORD`), permissões, TLS e autenticação. Registre o `connector.json` pelo seu processo de deploy, não pelo `register.sh`. Restrinja o acesso à API do Connect.

### Bancos sem `ddl-auto=update`

Adicione a coluna usada pelo monitoramento:

```sql
ALTER TABLE outbox_cdc ADD COLUMN created_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6);
```

Crie também as tabelas `outbox_cdc_confirmations` e `cdc_task_recovery`, conforme as entidades [CdcConfirmation](../../command/src/main/java/com/labcqrs/javaspringcqrs/command/infrastructure/adapter/out/outbox/CdcConfirmation.java) e [CdcRecoveryIncident](../../command/src/main/java/com/labcqrs/javaspringcqrs/command/infrastructure/monitoring/CdcRecoveryIncident.java).
