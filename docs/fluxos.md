# Arquitetura e fluxos

[Início](../README.md) · [Laboratório](roteiro.md) · [Referência](referencia.md) · [Operação CDC](../infrastructure/cdc/README.md)

**Sumário:** [Visão geral](#visão-geral) · [1. Escrita](#1-escrita) · [2. Publicação por polling](#2-publicação-por-polling) · [3. Publicação por CDC](#3-publicação-por-cdc) · [4. Projeção](#4-projeção) · [5. Falhas e quarentena](#5-falhas-e-quarentena) · [6. Consulta](#6-consulta) · [Garantias](#garantias) · [Onde está no código](#onde-está-no-código)

## Visão geral

1. O `command` grava o **dado** e o **evento** na mesma transação do MySQL (outbox).
2. O evento é publicado no tópico `tp-query`, por polling **ou** CDC.
3. O `query` guarda a mensagem em uma fila no MongoDB (inbox).
4. Um worker aplica o evento à coleção de produtos (projeção).
5. O `GET` lê essa coleção.

Formato da mensagem, igual nos dois modos:

```json
{ "eventId": 87, "eventType": "REVIEW_CREATED", "payload": { "id": 9, "userName": "Ana", "rating": 5, "productId": 42 } }
```

A chave no Kafka é o ID do produto.

| `eventType` | `payload` |
| --- | --- |
| `PRODUCT_CREATED` | Dados do produto |
| `PRODUCT_UPDATED` | Dados do produto |
| `REVIEW_CREATED` | Dados da avaliação |
| `PRODUCT_DELETED` | ID do produto |

## 1. Escrita

Exemplo: criação de produto.

```mermaid
sequenceDiagram
    actor C as Cliente
    participant W as command
    participant M as MySQL
    C->>W: POST /api/v1/products + Idempotency-Key
    W->>M: Reservar a chave
    alt Chave já usada com outros dados
        W-->>C: 409
    else Chave já usada com os mesmos dados
        W-->>C: 201 (nada é gravado)
    else Chave nova
        W->>M: Salvar produto e evento
        M-->>W: Commit
        W-->>C: 201
    end
```

Se algo falhar, a transação inteira é desfeita, inclusive a reserva da chave.

Atualizar, avaliar e excluir seguem a mesma ideia: bloqueiam o produto, alteram o dado e gravam o evento juntos. O bloqueio garante que os eventos de um produto recebam IDs na ordem certa.

## 2. Publicação por polling

```mermaid
sequenceDiagram
    participant P as OutboxPublisher
    participant M as MySQL
    participant K as Kafka
    loop A cada 250 ms, até 100 eventos
        P->>M: Próximo evento (o mais antigo de cada produto)
        P->>K: Publicar
        alt Kafka confirmou
            P->>M: Apagar o evento
        else Falhou
            P->>M: Registrar tentativa ou quarentena
        end
    end
```

- Cada evento tem sua própria transação, com `FOR UPDATE SKIP LOCKED`.
- Um evento parado só retém os eventos **do mesmo produto**.
- Se o processo cair depois da confirmação do Kafka e antes do commit, o evento é enviado de novo. A projeção ignora a repetição.

## 3. Publicação por CDC

```mermaid
sequenceDiagram
    participant W as command
    participant M as MySQL
    participant D as Debezium
    participant K as Kafka
    W->>M: Gravar evento em outbox_cdc
    D->>M: Ler o binlog
    D->>K: Publicar em tp-query
    K->>W: command consome a própria publicação
    W->>M: Salvar confirmação
    W->>M: Após 1 h, apagar evento e confirmação
```

- O ID do evento vem da mesma sequência usada no polling (a linha é criada em `outbox_events`, copiada para `outbox_cdc` e removida na mesma transação).
- Um evento só é apagado se a mensagem no Kafka for **idêntica** à gravada (produto e conteúdo). Sem confirmação, ele fica retido.
- A entrega é “pelo menos uma vez” por padrão.

Monitoramento e recuperação estão em [Operação CDC](../infrastructure/cdc/README.md).

## 4. Projeção

```mermaid
sequenceDiagram
    participant K as Kafka
    participant L as ProjectionInbox
    participant G as MongoDB
    participant W as ProjectionWorker
    K->>L: Mensagem
    L->>G: Salvar em projection_inbox
    L-->>K: Confirmar offset
    W->>G: Pegar a mais antiga de cada produto
    W->>G: Aplicar em products
    W->>G: Remover da inbox
```

- O offset só é confirmado depois que a mensagem está salva.
- O worker reserva a mensagem por 90 s. Se ele cair, outro a retoma.
- A alteração e o `lastEventId` são gravados juntos. Eventos iguais ou mais antigos são ignorados.
- A exclusão mantém o documento marcado com `deleted: true`.

## 5. Falhas e quarentena

```mermaid
flowchart TD
    A[Processar evento] -->|sucesso| OK[Concluído]
    A -->|falha| R{Menos de 5 tentativas?}
    R -->|sim| E[Esperar com backoff] --> A
    R -->|não| Q[Quarentena]
    Q --> C[Operador corrige o payload]
    C --> P[Operador reprocessa]
    Q -->|causa já resolvida| P
    P --> A
```

Vale para as duas etapas: publicação (`outbox`, só em polling) e projeção (`projection`).

Enquanto o evento A1 está retido, A2 (mesmo produto) espera e B1 (outro produto) avança.

O operador sempre usa o `command`, que acessa o MySQL direto e o MongoDB por meio das rotas internas do `query`:

```mermaid
flowchart LR
    O[Operador] --> C[command /api/v1/quarantine]
    C --> M[(MySQL outbox)]
    C -->|/internal/quarantine| Q[query]
    Q --> G[(MongoDB inbox)]
```

No lote, o `command` reserva os itens no MySQL antes de liberá-los e renova a reserva enquanto trabalha. Detalhes em [Reprocessar em lote](referencia.md#reprocessar-em-lote--post-apiv1quarantinereprocessbatch).

## 6. Consulta

```mermaid
flowchart LR
    C[Cliente] -->|GET| R[ProductQueryController] --> S[ProductQueryService] --> P[ProductRepository] --> G[(MongoDB)]
```

A consulta nunca acessa o MySQL e ignora documentos excluídos.

## Garantias

| Situação | O que protege |
| --- | --- |
| Timeout ao criar um produto | Repetir com a mesma `Idempotency-Key` |
| Mensagem duplicada no Kafka | `lastEventId` na projeção |
| Evento com erro | Quarentena só daquele produto |
| MongoDB fora do ar | A mensagem é repetida até ser salva |
| Evento antigo após exclusão | Marca `deleted` |
| Dois lotes ao mesmo tempo | Reserva no MySQL e `replayVersion` |

## Onde está no código

Três módulos Maven: `command`, `query` e `common` (contratos compartilhados e política de retry).

| Assunto | Classes principais | Pasta |
| --- | --- | --- |
| API de escrita e administração | `ProductCommandController`, `QuarantineController` | [adapter/in/rest](../command/src/main/java/com/labcqrs/javaspringcqrs/command/infrastructure/adapter/in/rest) |
| Casos de uso | `ProductCommandHandler`, `ReplayHandler`, `BatchReplayHandler` | [application](../command/src/main/java/com/labcqrs/javaspringcqrs/command/application) |
| Domínio | `Product`, `Review`, `Rating` | [domain](../command/src/main/java/com/labcqrs/javaspringcqrs/command/domain) |
| Outbox, polling e CDC | `PublicationStrategy`, `OutboxPublisher`, `CdcConfirmationListener`, `CdcRetention` | [adapter/out/outbox](../command/src/main/java/com/labcqrs/javaspringcqrs/command/infrastructure/adapter/out/outbox) |
| Monitoramento CDC | `CdcMonitor`, `CdcTaskRecovery` | [monitoring](../command/src/main/java/com/labcqrs/javaspringcqrs/command/infrastructure/monitoring) |
| Inbox e projeção | `ProjectionInbox`, `ProjectionWorker`, `ProductConsumer` | [query/consumer](../query/src/main/java/com/labcqrs/javaspringcqrs/query/consumer) |
| API de leitura | `ProductQueryController`, `ProductQueryService` | [query](../query/src/main/java/com/labcqrs/javaspringcqrs/query) |
| Contratos | `CommandEvent`, `ReplayRequest`, `RetryPolicy` | [common](../common/src/main/java/com/labcqrs/javaspringcqrs/common) |

A escrita segue arquitetura hexagonal: o domínio depende apenas de Java, os casos de uso falam com portas e a infraestrutura as implementa. A leitura usa camadas simples (controlador, serviço e repositório).
