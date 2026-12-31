# Referência de API e configuração

[Início](../README.md) · [Laboratório](roteiro.md) · [Fluxos](fluxos.md) · [Operação CDC](../infrastructure/cdc/README.md)

**Sumário:** [Rotas](#rotas) · [Produtos e avaliações](#produtos-e-avaliações) · [Consultas](#consultas) · [Quarentena](#quarentena) · [Configuração](#configuração) · [Regras de entrega](#regras-de-entrega) · [Operação](#operação)

## Rotas

| Método | Rota | Serviço | O que faz |
| --- | --- | --- | --- |
| POST | `/api/v1/products` | command :8080 | Cria produto |
| PUT | `/api/v1/products/{id}` | command :8080 | Atualiza produto |
| DELETE | `/api/v1/products/{id}` | command :8080 | Exclui produto e avaliações |
| POST | `/api/v1/reviews` | command :8080 | Cria avaliação |
| GET | `/api/v1/products/query` | query :8082 | Lista produtos |
| GET | `/api/v1/products/query/{id}` | query :8082 | Consulta um produto |
| GET | `/api/v1/quarantine` | command :8080 | Lista eventos retidos |
| PUT | `/api/v1/quarantine/payload` | command :8080 | Corrige um evento retido |
| POST | `/api/v1/quarantine/reprocess` | command :8080 | Reprocessa um evento |
| POST | `/api/v1/quarantine/reprocess/batch` | command :8080 | Reprocessa em lote |

Exemplos prontos com `curl` estão no [laboratório](roteiro.md).

## Produtos e avaliações

Envie `Content-Type: application/json`. As escritas não retornam dados.

### Criar produto

Cabeçalho obrigatório: `Idempotency-Key`.

```json
{ "name": "Caneca", "description": "Caneca de cerâmica", "imageUrl": "caneca.jpg", "value": 25.00 }
```

Todos os campos são obrigatórios.

| Resposta | Quando |
| --- | --- |
| `201` | Criado, ou repetição com a mesma chave e os mesmos dados |
| `400` | Payload inválido, ou chave ausente ou fora do formato |
| `409` | Mesma chave com dados diferentes |

**Sobre a `Idempotency-Key`:**

- Serve para repetir o pedido com segurança, por exemplo após um timeout.
- Tem de 1 a 128 caracteres: letras, números, `.`, `_`, `:` e `-`. Diferencia maiúsculas.
- Vale só para a criação de produtos. Não expira, mesmo que o produto seja excluído.
- A comparação usa `name`, `description`, `imageUrl` e `value`. `25` e `25.00` são iguais.

### Atualizar produto

Mesmo corpo da criação. `imageUrl` é opcional.

| Resposta | Quando |
| --- | --- |
| `200` | Atualizado |
| `400` | Payload inválido |
| `404` | Produto não existe |

### Excluir produto

| Resposta | Quando |
| --- | --- |
| `204` | Excluído, junto com as avaliações |
| `404` | Produto não existe |

### Criar avaliação

```json
{ "productId": 1, "userName": "Ana", "rating": 5 }
```

`rating` é um inteiro de 0 a 5. Cada chamada cria uma avaliação nova.

| Resposta | Quando |
| --- | --- |
| `201` | Criada |
| `400` | Payload ou nota inválidos |
| `404` | Produto não existe |

> Uma escrita retorna `503` se o produto tiver eventos pendentes da **outra** estratégia de publicação. Veja [Trocar de estratégia](#trocar-de-estratégia).

## Consultas

| Rota | Resposta |
| --- | --- |
| `GET /api/v1/products/query` | `200` com um array (pode ser `[]`) |
| `GET /api/v1/products/query?name=cane` | Filtra por parte do nome, sem diferenciar maiúsculas |
| `GET /api/v1/products/query/{id}` | `200` com o produto, ou `404` |

```json
{
  "id": 1,
  "name": "Caneca",
  "description": "Caneca de cerâmica",
  "value": 25.00,
  "imageUrl": "caneca.jpg",
  "reviews": [ { "id": "1", "userName": "Ana", "rating": 5 } ]
}
```

O `id` da avaliação é texto. Para termos com espaços, use `curl --get --data-urlencode 'name=com espaços'`.

## Quarentena

Um evento vai para a quarentena depois de 5 tentativas com falha. Ele permanece no banco de origem. Não há tópico de erros (DLT).
As rotas de consulta, correção e reprocessamento não exigem autenticação; mantenha o serviço em uma rede confiável e não o exponha diretamente à internet.

| `stage` | Onde fica | `sourceId` |
| --- | --- | --- |
| `outbox` | MySQL, tabela `outbox_events` (só em polling) | ID da linha, ex.: `"87"` |
| `projection` | MongoDB, coleção `projection_inbox` | `"tp-query:partição:offset"` |

### Listar — `GET /api/v1/quarantine`

| Parâmetro (opcional) | Valores |
| --- | --- |
| `stage` | `outbox` ou `projection`. Sem ele, os dois |
| `productId` (ou `productKey`) | ID inteiro positivo |
| `page` | Começa em 0 |
| `size` | 1 a 100 (padrão 20) |

A resposta traz `content`, `page`, `size`, `totalElements` e `totalPages`. Cada item tem `stage`, `sourceId`, `productKey`, `replayVersion`, `deadLetteredAt`, `attempts` e `error`. O payload não é exibido.

Os itens da `outbox` vêm primeiro. Dentro de cada etapa, os mais recentes vêm antes.

| Resposta | Quando |
| --- | --- |
| `200` | Sucesso (a lista pode estar vazia) |
| `400` | Filtro ou paginação inválidos |
| `503` | Uma das fontes está indisponível |

### Corrigir — `PUT /api/v1/quarantine/payload`

```json
{
  "stage": "projection",
  "sourceId": "tp-query:0:123",
  "productKey": "42",
  "replayVersion": 0,
  "payload": { "id": 9, "productId": 42, "userName": "Ana", "rating": 5 }
}
```

Os quatro primeiros campos vêm da listagem. O `payload` substitui o conteúdo **inteiro** e depende do tipo do evento:

| Tipo do evento | `payload` |
| --- | --- |
| `PRODUCT_CREATED` | `id`, `name`, `description`, `imageUrl`, `value` |
| `PRODUCT_UPDATED` | Os mesmos, com `imageUrl` opcional |
| `REVIEW_CREATED` | `id`, `productId`, `userName`, `rating` (mantenha o `id` original) |
| `PRODUCT_DELETED` | Só o número do produto, ex.: `42` |

O ID do produto no payload deve ser igual a `productKey`. Na `outbox`, o JSON pode ter até 65.535 bytes.

| Resposta | Quando |
| --- | --- |
| `200` | Corrigido. O corpo traz a nova `replayVersion` |
| `400` | Dados ou payload incompatíveis |
| `409` | Versão antiga, evento inexistente, em processamento, ilegível ou que não é o primeiro retido do produto |
| `503` | Não foi possível confirmar. Liste de novo antes de repetir |

A correção altera só o evento retido. O cadastro no MySQL e o histórico do Kafka não mudam. Guarde o conteúdo original se precisar de auditoria.

### Reprocessar um — `POST /api/v1/quarantine/reprocess`

```json
{ "stage": "outbox", "sourceId": "87", "productKey": "42", "replayVersion": 0 }
```

| Resposta | Quando |
| --- | --- |
| `202` | Liberado. O processamento continua em segundo plano |
| `204` | Nada mudou |
| `400` | Dados inválidos |
| `503` | Não foi possível confirmar no `query`. Repita o pedido |

Só o **primeiro** evento retido de um produto pode ser liberado. Se ele falhar de novo, volta à quarentena com outra `replayVersion`. Quando ele é processado, os seguintes avançam sozinhos.

### Reprocessar em lote — `POST /api/v1/quarantine/reprocess/batch`

Informe **um** entre `productId` e `all`. O campo `stage` é opcional.

```json
{ "productId": 42 }
```

```json
{ "all": true, "stage": "outbox" }
```

Resposta:

```json
{ "selected": 2, "requeued": 2, "skipped": 0 }
```

| Resposta | Quando |
| --- | --- |
| `202` | Ao menos um evento foi liberado |
| `200` | Nada foi alterado |
| `400` | Corpo vazio, ambíguo ou inválido |
| `503` | Falha em uma dependência ou reserva perdida. Liste antes de repetir |

Como funciona:

- Cada chamada avalia o estado **atual**, inclusive eventos novos. Não usa `Idempotency-Key`.
- Os itens são processados em páginas de 100 e reservados na tabela `quarantine_replay_reservations`, para que dois lotes não peguem o mesmo evento. `skipped` conta os itens reservados por outro lote ou que mudaram.
- A reserva dura 90 s e é renovada a cada 30 s enquanto o lote roda.
- Não há transação entre MySQL e MongoDB. Se uma etapa falhar, o que já foi liberado continua liberado.

### Rotas internas do `query`

Usadas pelo `command`. Não as chame manualmente e não as exponha.

| Método | Rota |
| --- | --- |
| GET | `/internal/quarantine` |
| PUT | `/internal/quarantine/payload` |
| POST | `/internal/quarantine/reprocess` |
| GET | `/internal/quarantine/reprocess/candidates` |
| POST | `/internal/quarantine/reprocess/batch` |

## Configuração

### Principais variáveis

| Variável | Serviço | Padrão | Para que serve |
| --- | --- | --- | --- |
| `KAFKA_BOOTSTRAP_SERVERS` | ambos | `192.168.200.20:9092` | Endereço do Kafka. Localmente use `localhost:9092` |
| `QUARANTINE_QUERY_URL` | command | `http://localhost:8082` | Endereço do `query` |
| `OUTBOX_PUBLISHER_STRATEGY` | command | `polling` | `polling` ou `cdc`. Igual em todas as réplicas |
| `OUTBOX_BATCH_SIZE` | command | 100 | Eventos por ciclo do polling |
| `QUARANTINE_REPLAY_LEASE_DURATION` | command | `90s` | Validade da reserva do lote |
| `QUARANTINE_REPLAY_HEARTBEAT_INTERVAL` | command | `30s` | Renovação da reserva (menor que a validade) |

As variáveis de CDC estão em [Operação CDC](../infrastructure/cdc/README.md#variáveis).

### Propriedades (`application.yaml`)

| Propriedade | Padrão | Para que serve |
| --- | --- | --- |
| `delivery.retry.max-attempts` | 5 | Tentativas antes da quarentena |
| `delivery.retry.initial-delay-ms` | 1000 | Primeira espera |
| `delivery.retry.max-delay-ms` | 30000 | Espera máxima |
| `outbox.poll-delay-ms` | 250 | Intervalo do polling |
| `projection.poll-delay-ms` | 250 | Intervalo do processamento da projeção |

Arquivos: [command](../command/src/main/resources/application.yaml) e [query](../query/src/main/resources/application.yaml).

### Portas do Docker Compose

`MYSQL_PORT` (3306), `MONGO_PORT` (27017), `KAFKA_PORT` (9092) e `CONNECT_PORT` (8083). Se mudar uma porta, ajuste também o serviço que a usa (veja [Problemas comuns](../README.md#problemas-comuns)).

As senhas do Compose são de desenvolvimento e não há TLS. Não exponha o ambiente em rede pública.

## Regras de entrega

- **Ordem por produto.** A chave no Kafka é o ID do produto. Um evento só é processado depois dos anteriores do mesmo produto.
- **Duplicatas são possíveis.** A entrega é “pelo menos uma vez”. A projeção guarda o `lastEventId` e ignora eventos repetidos ou antigos.
- **Exclusão deixa uma marca.** O documento fica no MongoDB com `deleted: true`, para que um evento atrasado não recrie o produto.
- **Retry.** As esperas entre as 5 tentativas são sorteadas nas faixas 0,5–1 s, 1–2 s, 2–4 s e 4–8 s.
- **Falha ao gravar na inbox.** Se o MongoDB estiver fora, a mesma mensagem é repetida sem limite, até o banco voltar.
- **Polling concorrente.** Várias instâncias podem publicar ao mesmo tempo (`FOR UPDATE SKIP LOCKED`). Requer isolamento `READ COMMITTED`.
- **Não mude** a quantidade de partições do `tp-query` com eventos em trânsito.

## Operação

### Trocar de estratégia

Só troque com a outbox de origem **vazia**. O `command` não inicia se a tabela da outra estratégia tiver registros.

| De → para | Antes de trocar |
| --- | --- |
| Polling → CDC | `outbox_events` vazia, sem itens em quarentena |
| CDC → polling | `outbox_cdc` vazia (`python3 infrastructure/cdc/drain.py --wait`) |

Pause as escritas, pare **todas** as instâncias do modo antigo e só então inicie o novo. Não use `TRUNCATE` e não reinicie a sequência de IDs. Passo a passo no [laboratório](roteiro.md#10-modo-cdc).

### Atualizar uma instalação antiga

Vale apenas para quem já rodava uma versão anterior.

1. Pare as versões antigas antes de subir os dois serviços novos.
2. A rota `/api/v1/dlt` foi substituída por `/api/v1/quarantine`.
3. A variável `DLT_QUERY_URL` ainda funciona, mas prefira `QUARANTINE_QUERY_URL`.
4. Pendências antigas (`pending_dlt_events`, `pendingDlt`) são migradas para a quarentena na inicialização. Nenhum tópico é apagado.
5. Mensagens antigas sem `eventId` são aceitas enquanto o produto não tiver uma sequência. Deixe o consumidor esvaziar o tópico antes de liberar novas escritas.
6. Se o seu banco **não** usa `ddl-auto=update`, aplique os scripts abaixo.

Criar a tabela de reservas:

```sql
CREATE TABLE quarantine_replay_reservations (
    event_key VARCHAR(96) PRIMARY KEY,
    execution_id VARCHAR(36) NOT NULL,
    reserved_at TIMESTAMP(6) NOT NULL,
    expires_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    INDEX replay_execution (execution_id),
    INDEX replay_expires_at (expires_at)
);
```

Se a tabela já existia sem `expires_at`, aguarde os lotes terminarem e execute:

```sql
ALTER TABLE quarantine_replay_reservations
    ADD COLUMN expires_at TIMESTAMP(6) NOT NULL DEFAULT CURRENT_TIMESTAMP(6),
    ADD INDEX replay_expires_at (expires_at),
    DROP INDEX replay_reserved_at;
```

Para CDC, veja também [bancos sem `ddl-auto=update`](../infrastructure/cdc/README.md#bancos-sem-ddl-autoupdate).
