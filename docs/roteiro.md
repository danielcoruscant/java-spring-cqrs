# Laboratório: exemplos com curl

[Início](../README.md) · [Referência](referencia.md) · [Fluxos](fluxos.md)

Antes de começar, suba o projeto seguindo o [README](../README.md#como-rodar). Os exemplos usam:

- escrita em `http://localhost:8080`
- leitura em `http://localhost:8082`
- um banco novo, onde o primeiro produto recebe o ID `1`. Se o seu ID for outro, troque nas URLs e nos payloads.

`curl -i` mostra o status HTTP junto com a resposta.

**Sumário:** [1. Criar](#1-criar-um-produto) · [2. Consultar](#2-consultar) · [3. Idempotência](#3-repetir-a-criação) · [4. Atualizar](#4-atualizar) · [5. Avaliar](#5-avaliar) · [6. Excluir](#6-excluir) · [7. Erros](#7-erros-esperados) · [8. Quarentena](#8-quarentena-simular-e-corrigir-falhas) · [9. Leitura fora do ar](#9-leitura-fora-do-ar) · [10. CDC](#10-modo-cdc) · [11. Testes](#11-testes-automatizados)

---

## 1. Criar um produto

O cabeçalho `Idempotency-Key` é obrigatório. Use uma chave diferente para cada produto novo.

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

Resposta: **`201`**, sem corpo.

## 2. Consultar

Listar todos:

```bash
curl -i http://localhost:8082/api/v1/products/query
```

Buscar por parte do nome (não diferencia maiúsculas):

```bash
curl -i 'http://localhost:8082/api/v1/products/query?name=cane'
```

Buscar pelo ID:

```bash
curl -i http://localhost:8082/api/v1/products/query/1
```

Resposta: **`200`**

```json
{
  "id": 1,
  "name": "Caneca",
  "description": "Caneca de cerâmica 300ml",
  "value": 25.00,
  "imageUrl": "caneca.jpg",
  "reviews": []
}
```

A listagem retorna um array desses objetos, ou `[]`. Um ID que não existe retorna `404`.

## 3. Repetir a criação

Envie **a mesma chave e os mesmos dados** do passo 1:

```bash
curl -i http://localhost:8080/api/v1/products \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: caneca-001' \
  -d '{"name":"Caneca","description":"Caneca de cerâmica 300ml","imageUrl":"caneca.jpg","value":25.00}'
```

Resposta: **`201`**, e nenhum produto novo é criado.

Agora **a mesma chave com outro valor**:

```bash
curl -i http://localhost:8080/api/v1/products \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: caneca-001' \
  -d '{"name":"Caneca","description":"Caneca de cerâmica 300ml","imageUrl":"caneca.jpg","value":30.00}'
```

Resposta: **`409`** (conflito).

## 4. Atualizar

Envie todos os campos. Só `imageUrl` é opcional.

```bash
curl -i -X PUT http://localhost:8080/api/v1/products/1 \
  -H 'Content-Type: application/json' \
  -d '{
    "name": "Caneca Grande",
    "description": "Caneca de cerâmica 500ml",
    "imageUrl": "caneca.jpg",
    "value": 35.00
  }'
```

Resposta: **`200`**, sem corpo. Confira com `curl http://localhost:8082/api/v1/products/query/1`.

## 5. Avaliar

A nota (`rating`) vai de 0 a 5.

```bash
curl -i http://localhost:8080/api/v1/reviews \
  -H 'Content-Type: application/json' \
  -d '{
    "productId": 1,
    "userName": "Ana",
    "rating": 5
  }'
```

Resposta: **`201`**. Cada chamada cria uma avaliação nova, mesmo com dados iguais.

Uma nota fora do intervalo retorna **`400`**:

```bash
curl -i http://localhost:8080/api/v1/reviews \
  -H 'Content-Type: application/json' \
  -d '{"productId":1,"userName":"Ana","rating":6}'
```

A avaliação válida aparece no produto:

```bash
curl http://localhost:8082/api/v1/products/query/1
```

```json
{
  "id": 1,
  "name": "Caneca Grande",
  "description": "Caneca de cerâmica 500ml",
  "value": 35.00,
  "imageUrl": "caneca.jpg",
  "reviews": [
    { "id": "1", "userName": "Ana", "rating": 5 }
  ]
}
```

## 6. Excluir

```bash
curl -i -X DELETE http://localhost:8080/api/v1/products/1
```

Resposta: **`204`**. As avaliações são excluídas junto. Depois de alguns instantes, o `GET` do produto retorna `404`.

## 7. Erros esperados

| Teste | Resposta |
| --- | --- |
| Criar sem `Idempotency-Key` | `400` |
| Criar com payload `{}` ou sem `imageUrl` | `400` |
| Avaliar com nota `6` | `400` |
| Avaliar, atualizar ou excluir um produto que não existe | `404` |

Criar sem a chave (`400`):

```bash
curl -i http://localhost:8080/api/v1/products \
  -H 'Content-Type: application/json' \
  -d '{"name":"Caneca","description":"Cerâmica","imageUrl":"caneca.jpg","value":25.00}'
```

Produto que não existe (`404`):

```bash
curl -i -X DELETE http://localhost:8080/api/v1/products/999
```

---

## 8. Quarentena: simular e corrigir falhas

Quando um evento falha 5 vezes, ele vai para a **quarentena**. Os próximos eventos *do mesmo produto* esperam. Os outros produtos continuam normais.

São duas etapas possíveis:

| `stage` | A falha ocorreu… |
| --- | --- |
| `outbox` | ao publicar no Kafka |
| `projection` | ao gravar no MongoDB |

> Esta seção usa o **modo polling** e grava dados falsos direto no banco. Faça **só no ambiente local**.

### 8.1 Provocar as falhas

```bash
docker compose exec -T mysql mysql -uroot -pexample command -e "
INSERT INTO outbox_events (product_id, event_type, payload) VALUES
  (900001, 'PRODUCT_CREATED', '{\"id\": 999}'),
  (900002, 'PRODUCT_CREATED', '{quebrado');
"
```

- `900001`: o ID do payload não bate com o do produto. Falha na **projeção**.
- `900002`: o JSON está quebrado. Falha na **outbox**.

Aguarde cerca de 30 segundos.

### 8.2 Listar

```bash
curl -i http://localhost:8080/api/v1/quarantine
```

Resposta: **`200`**

```json
{
  "content": [
    {
      "stage": "outbox",
      "sourceId": "6",
      "productKey": "900002",
      "replayVersion": 0,
      "deadLetteredAt": "2026-12-31T20:04:01.982277Z",
      "attempts": 5,
      "error": "tools.jackson.core.exc.StreamReadException"
    },
    {
      "stage": "projection",
      "sourceId": "tp-query:1:0",
      "productKey": "900001",
      "replayVersion": 0,
      "deadLetteredAt": "2026-12-31T20:04:05.076Z",
      "attempts": 5,
      "error": "java.lang.IllegalArgumentException"
    }
  ],
  "page": 0,
  "size": 20,
  "totalElements": 2,
  "totalPages": 1
}
```

> **Copie da sua resposta** os valores de `sourceId` e `replayVersion`. Eles podem ser diferentes dos exemplos.

Filtros opcionais:

```bash
curl 'http://localhost:8080/api/v1/quarantine?stage=projection&productId=900001&page=0&size=20'
```

### 8.3 Corrigir o payload

Envie os 4 campos de identificação e o payload **completo**:

```bash
curl -i -X PUT http://localhost:8080/api/v1/quarantine/payload \
  -H 'Content-Type: application/json' \
  -d '{
    "stage": "projection",
    "sourceId": "tp-query:1:0",
    "productKey": "900001",
    "replayVersion": 0,
    "payload": {
      "id": 900001,
      "name": "Produto Corrigido",
      "description": "Corrigido pelo operador",
      "imageUrl": "corrigido.jpg",
      "value": 15.00
    }
  }'
```

Resposta: **`200`**, com a nova versão:

```json
{ "stage": "projection", "sourceId": "tp-query:1:0", "productKey": "900001", "replayVersion": 1 }
```

Se você repetir o mesmo comando, a resposta é `409`, porque a versão `0` ficou desatualizada.

### 8.4 Reprocessar um evento

Envie o corpo devolvido no passo anterior:

```bash
curl -i http://localhost:8080/api/v1/quarantine/reprocess \
  -H 'Content-Type: application/json' \
  -d '{"stage":"projection","sourceId":"tp-query:1:0","productKey":"900001","replayVersion":1}'
```

| Resposta | Significado |
| --- | --- |
| `202` | Liberado. O processamento ocorre em seguida |
| `204` | Nada mudou (versão antiga ou evento que não é o primeiro da fila) |

Confira o produto:

```bash
curl -i http://localhost:8082/api/v1/products/query/900001
```

### 8.5 Reprocessar em lote

Primeiro corrija o evento da outbox (use o `sourceId` da sua listagem):

```bash
curl -i -X PUT http://localhost:8080/api/v1/quarantine/payload \
  -H 'Content-Type: application/json' \
  -d '{
    "stage": "outbox",
    "sourceId": "6",
    "productKey": "900002",
    "replayVersion": 0,
    "payload": {
      "id": 900002,
      "name": "Outro Produto",
      "description": "Corrigido na outbox",
      "imageUrl": "outro.jpg",
      "value": 22.00
    }
  }'
```

Depois libere tudo o que está retido para esse produto:

```bash
curl -i http://localhost:8080/api/v1/quarantine/reprocess/batch \
  -H 'Content-Type: application/json' \
  -d '{"productId": 900002}'
```

Resposta: **`202`**

```json
{ "selected": 1, "requeued": 1, "skipped": 0 }
```

Outros corpos aceitos:

| Corpo | Libera |
| --- | --- |
| `{"all": true}` | Todos os produtos, nas duas etapas |
| `{"all": true, "stage": "outbox"}` | Todos os produtos, só na outbox |
| `{"productId": 900002, "stage": "projection"}` | Um produto, só na projeção |

Se não houver nada para liberar, a resposta é `200` com `"selected": 0`.

---

## 9. Leitura fora do ar

1. Pare o `query` (`Ctrl+C` no terminal 2).
2. A listagem completa de quarentena falha com **`503`**, pois depende do `query`:

   ```bash
   curl -i http://localhost:8080/api/v1/quarantine
   ```

3. Só a etapa `outbox` continua respondendo **`200`**:

   ```bash
   curl -i 'http://localhost:8080/api/v1/quarantine?stage=outbox'
   ```

4. A escrita continua funcionando (**`201`**):

   ```bash
   curl -i http://localhost:8080/api/v1/products \
     -H 'Content-Type: application/json' \
     -H 'Idempotency-Key: teclado-001' \
     -d '{"name":"Teclado","description":"Teclado mecânico","imageUrl":"teclado.jpg","value":250.00}'
   ```

5. Inicie o `query` de novo ([passo 4 do README](../README.md#4-iniciar-o-query-terminal-2)). O produto aparece:

   ```bash
   curl 'http://localhost:8082/api/v1/products/query?name=Teclado'
   ```

---

## 10. Modo CDC

Aqui o Debezium publica os eventos, no lugar do `command`. O `query` continua rodando sem mudanças.

### 10.1 Passar de polling para CDC

**a)** Confirme que a outbox está vazia (o resultado deve ser `0`). Se houver itens em quarentena, resolva-os antes.

```bash
docker compose exec -T mysql mysql -uroot -pexample command -N -e "SELECT COUNT(*) FROM outbox_events"
```

**b)** Pare o `command` (`Ctrl+C` no terminal 1) e suba o Kafka Connect:

```bash
docker compose up -d --wait connect-api
```

**c)** No terminal 1, inicie o `command` em CDC:

```bash
export OUTBOX_PUBLISHER_STRATEGY=cdc

java -jar command/target/java-spring-cqrs-command-0.0.1-SNAPSHOT.jar --server.address=127.0.0.1
```

**d)** Quando ele terminar de iniciar, registre o conector (terminal 3):

```bash
bash infrastructure/cdc/register.sh
```

**e)** Confira o estado:

```bash
curl http://localhost:8083/connectors/cqrs-outbox/status
```

`connector.state` e `tasks[0].state` devem ser `RUNNING`.

### 10.2 Testar

```bash
curl -i http://localhost:8080/api/v1/products \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: mouse-001' \
  -d '{"name":"Mouse","description":"Mouse sem fio","imageUrl":"mouse.jpg","value":80.00}'
```

Aguarde alguns segundos e consulte:

```bash
curl 'http://localhost:8082/api/v1/products/query?name=Mouse'
```

Veja a confirmação de publicação no MySQL:

```bash
docker compose exec -T mysql mysql -uroot -pexample command -e "
SELECT e.id, e.product_id, c.confirmed_at
FROM outbox_cdc e LEFT JOIN outbox_cdc_confirmations c ON c.event_id = e.id;
"
```

`confirmed_at` preenchido indica que o evento chegou ao Kafka. A linha é apagada 1 hora depois.

### 10.3 Voltar para polling

**a)** Pare o `command` e reinicie ainda em CDC, sem tempo de retenção (terminal 1):

```bash
OUTBOX_CDC_RETENTION_SECONDS=0 java -jar command/target/java-spring-cqrs-command-0.0.1-SNAPSHOT.jar --server.address=127.0.0.1
```

**b)** Aguarde a outbox esvaziar (terminal 3):

```bash
python3 infrastructure/cdc/drain.py --wait
```

**c)** Pare o `command` (`Ctrl+C`) e o Kafka Connect:

```bash
docker compose --profile cdc stop connect-api connect
```

**d)** Inicie o `command` em polling (terminal 1):

```bash
export OUTBOX_PUBLISHER_STRATEGY=polling

java -jar command/target/java-spring-cqrs-command-0.0.1-SNAPSHOT.jar --server.address=127.0.0.1
```

Para monitorar, recuperar falhas e configurar o CDC, veja [Operação CDC](../infrastructure/cdc/README.md).

---

## 11. Testes automatizados

Todos os testes Java:

```bash
./mvnw clean verify
```

Testes ponta a ponta. Cada um cria um ambiente Docker temporário e o remove no final. Execute **um por vez**, depois de gerar os JARs.

| Comando | O que verifica |
| --- | --- |
| `python3 infrastructure/cdc/quarantine_smoke.py` | Correção e reprocessamento da quarentena |
| `python3 infrastructure/cdc/smoke.py` | Troca polling ⇄ CDC, retomada e duplicatas |
| `python3 infrastructure/cdc/failover.py` | Queda de um worker do Kafka Connect |
