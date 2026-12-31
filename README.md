# Catálogo de produtos com CQRS

Projeto de estudo com um catálogo de produtos e avaliações dividido em dois serviços:

| Serviço | Porta | Faz o quê | Banco |
| --- | --- | --- | --- |
| `command` | 8080 | Cria, altera e exclui | MySQL |
| `query` | 8082 | Consulta | MongoDB |

O `command` avisa o `query` das mudanças por eventos no Kafka.

```mermaid
flowchart LR
    C[Cliente] -->|POST PUT DELETE| W[command :8080]
    W --> M[(MySQL)]
    M --> K[Kafka tp-query]
    K --> Q[query :8082]
    Q --> G[(MongoDB)]
    C -->|GET| Q
```

> **A leitura é eventualmente consistente.** Um `201` significa que o dado foi salvo no MySQL. O `GET` pode levar alguns instantes para mostrá-lo.

## Documentação

| Quero… | Leia |
| --- | --- |
| Testar a API com exemplos de `curl` | [Laboratório](docs/roteiro.md) |
| Ver campos, respostas HTTP e configurações | [Referência](docs/referencia.md) |
| Entender como funciona por dentro | [Arquitetura e fluxos](docs/fluxos.md) |
| Operar o modo CDC (Debezium) | [Operação CDC](infrastructure/cdc/README.md) |
| Ver a organização dos módulos | [Notas do projeto](HELP.md) |

## Como rodar

Você precisa de JDK 25, Docker com Compose v2, `curl` e Python 3 (usado pelos scripts de CDC). Todos os comandos partem da raiz do projeto.

### 1. Compilar

```bash
./mvnw -DskipTests package
```

### 2. Subir bancos e Kafka

```bash
docker compose up -d --wait mysql mongo kafka

docker compose exec -T kafka /opt/kafka/bin/kafka-topics.sh \
  --bootstrap-server kafka:29092 --create --if-not-exists \
  --topic tp-query --partitions 3 --replication-factor 1
```

### 3. Iniciar o `command` (terminal 1)

```bash
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092

java -jar command/target/java-spring-cqrs-command-0.0.1-SNAPSHOT.jar --server.address=127.0.0.1
```

### 4. Iniciar o `query` (terminal 2)

```bash
export KAFKA_BOOTSTRAP_SERVERS=localhost:9092

java -jar query/target/java-spring-cqrs-query-0.0.1-SNAPSHOT.jar --server.address=127.0.0.1
```

Depois que os dois serviços subirem, confira a API de quarentena no terminal 3. A resposta esperada é `200`:

```bash
curl -i http://localhost:8080/api/v1/quarantine
```

### 5. Testar (terminal 3)

Crie um produto:

```bash
curl -i http://localhost:8080/api/v1/products \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: caneca-001' \
  -d '{
    "name": "Caneca",
    "description": "Caneca de cerâmica 300ml",
    "imageUrl": "caneca.jpg",
    "value": 25.00
  }'
```

Resposta: `201`, sem corpo. Agora consulte:

```bash
curl http://localhost:8082/api/v1/products/query
```

```json
[
  {
    "id": 1,
    "name": "Caneca",
    "description": "Caneca de cerâmica 300ml",
    "value": 25.00,
    "imageUrl": "caneca.jpg",
    "reviews": []
  }
]
```

Continue no [laboratório](docs/roteiro.md).

## Parar e limpar

Encerre os dois serviços com `Ctrl+C`. Depois:

```bash
docker compose --profile cdc stop      # para os contêineres e mantém os dados
docker compose --profile cdc down -v   # APAGA todos os dados e começa do zero
```

Para retomar depois de um `stop`, repita os passos 2, 3 e 4.

## Problemas comuns

| Sintoma | Solução |
| --- | --- |
| Porta 27017 já está em uso | Antes do passo 2: `export MONGO_PORT=27018`. No terminal do `query`: `export SPRING_MONGODB_URI='mongodb://root:example@localhost:27018/query?authSource=admin'` |
| Porta 3306 já está em uso | Antes do passo 2: `export MYSQL_PORT=3307`. No terminal do `command`: `export SPRING_DATASOURCE_URL=jdbc:mysql://localhost:3307/command` |
| Serviço não conecta no Kafka | Confira `KAFKA_BOOTSTRAP_SERVERS`. Sem ela, o padrão é `192.168.200.20:9092` |
| Produto criado não aparece no `GET` | Aguarde alguns segundos, veja os logs do `query` e a [quarentena](docs/roteiro.md#8-quarentena-simular-e-corrigir-falhas) |

## Duas formas de publicar eventos

O `command` salva o dado e o evento na mesma transação (padrão *Transactional Outbox*). Há duas formas de levar o evento ao Kafka:

| | Polling (padrão) | CDC |
| --- | --- | --- |
| Quem publica | O próprio `command`, lendo a tabela `outbox_events` | O Debezium, lendo o binlog do MySQL |
| Variável | `OUTBOX_PUBLISHER_STRATEGY=polling` | `OUTBOX_PUBLISHER_STRATEGY=cdc` |
| Serviços extras | Nenhum | Kafka Connect e HAProxy |

Comece com polling. Para experimentar CDC, siga o [passo 10 do laboratório](docs/roteiro.md#10-modo-cdc). Não troque de modo sem [esvaziar a outbox](docs/referencia.md#trocar-de-estratégia).

## Testes

```bash
./mvnw clean verify
```

Os testes que usam Testcontainers são ignorados se o Docker estiver indisponível. Há também [testes ponta a ponta](docs/roteiro.md#11-testes-automatizados).

## Tecnologias

Java 25, Spring Boot 4, Maven, MySQL, MongoDB, Kafka (KRaft), Debezium, Docker Compose, JUnit e Testcontainers.

Padrões aplicados: CQRS, DDD tático, arquitetura hexagonal na escrita, Transactional Outbox/Inbox, retry com backoff e quarentena.
