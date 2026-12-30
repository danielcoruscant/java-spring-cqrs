# Catálogo de produtos com CQRS

O módulo `command` recebe alterações na porta 8080 e grava no MySQL. O módulo
`query` atende consultas na porta 8082 com dados do MongoDB. A projeção é
assíncrona. Um POST bem-sucedido confirma a gravação no MySQL e o registro do
evento. O produto pode demorar a aparecer no GET.

## Como executar

Use Java 25, Docker e um broker Kafka com os tópicos `tp-query` e `tp-query.DLT`.
As duas aplicações precisam de permissão de escrita na DLT. O Compose
fornece MySQL e MongoDB. Por padrão, as aplicações usam o broker
`192.168.200.20:9092`. Para usar outro, defina `KAFKA_BOOTSTRAP_SERVERS` nos
dois processos. Para habilitar a consulta, a correção e o reprocessamento da DLT, configure o mesmo
segredo `DLT_REPLAY_TOKEN` nas duas aplicações antes de iniciá-las. Sem ele, as
chamadas administrativas da DLT são recusadas. As demais rotas continuam disponíveis.

```sh
docker compose up -d mysql mongo
./mvnw clean package
java -jar command/target/java-spring-cqrs-command-0.0.1-SNAPSHOT.jar
```

Em outro terminal, execute a aplicação de leitura.

```sh
java -jar query/target/java-spring-cqrs-query-0.0.1-SNAPSHOT.jar
```

| Método | Caminho | Operação |
| --- | --- | --- |
| POST | `/api/v1/products` | Cria um produto com nome, descrição, imagem e valor. Exige `Idempotency-Key` |
| PUT | `/api/v1/products/{id}` | Atualiza o produto identificado pela rota |
| DELETE | `/api/v1/products/{id}` | Exclui o produto e suas avaliações |
| POST | `/api/v1/reviews` | Registra `productId`, `userName` e `rating` de 0 a 5 |
| GET | `/api/v1/dlt` | Lista as pendências manuais e quarentenas, com filtros por produto e etapa |
| PUT | `/api/v1/dlt/payload` | Substitui o payload retido e devolve a nova versão para reprocessamento |
| POST | `/api/v1/dlt/reprocess` | Solicita a retomada de um evento pendente ou em quarentena |
| GET | `/api/v1/products/query` | Lista os produtos, com filtro opcional `?name=...` |
| GET | `/api/v1/products/query/{id}` | Consulta um produto e suas avaliações |

## Criação idempotente de produtos

O cabeçalho `Idempotency-Key` é **obrigatório** em `POST /api/v1/products`.
Gere uma chave por criação e reutilize-a se precisar repetir o pedido,
por exemplo após perder a resposta por timeout. Sem a chave, a API responde
com `400` e não grava o produto nem o evento.

```sh
curl -i http://localhost:8080/api/v1/products \
  -H 'Content-Type: application/json' \
  -H 'Idempotency-Key: 645216ff-0883-4619-b44f-0a22a3ea33a3' \
  -d '{"name":"Caneca","description":"Cerâmica","imageUrl":"caneca.jpg","value":25.00}'
```

| Situação | Resposta | Efeito |
| --- | --- | --- |
| Primeira chamada válida | `201` sem corpo | Grava um produto e um evento |
| Mesma chave e mesmos dados, inclusive em chamadas concorrentes | `201` sem corpo | Mantém a criação original |
| Mesma chave e outros dados válidos | `409` | Preserva a criação original |
| Chave ausente, vazia, repetida no cabeçalho ou fora do formato | `400` | Nenhuma gravação |

Envie uma única chave de 1 a 128 caracteres no formato `[A-Za-z0-9._:-]+`.
Maiúsculas e minúsculas são distintas. A comparação usa nome, descrição,
imagem e valor. A ordem dos campos do JSON e zeros decimais à direita
(`25` e `25.00`) são indiferentes.

O Hibernate cria a tabela `product_creation_requests` com `ddl-auto=update`.
A chave primária contém o hash da chave HTTP. A tabela guarda também o hash dos
dados e um identificador da tentativa que obteve a reserva. A transação inclui
a reserva, o produto e o evento. Se ela falhar, a chave fica livre para uma
nova tentativa. As chaves são globais para essa rota e não expiram, mesmo
após excluir o produto ou publicar o evento. Use um UUID novo para cada
criação independente.

## Organização

- **Escrita** — O controlador REST envia comandos pela porta `CommandBus`.
  O `ProductCommandHandler` coordena o agregado `Product`, a entidade `Review`
  e o objeto de valor `Rating`. O domínio depende apenas de Java. A aplicação usa também os contratos de consulta do módulo `common`.
  A infraestrutura implementa as portas `ProductStore`, `ProductCreationRequests` e `EventOutbox` e
  delimita a transação em `CommandConfiguration`.
- **Leitura** — O controlador consulta o `ProductQueryService` e o repositório.
  A `ProjectionInbox` registra as mensagens no MongoDB. O `ProjectionWorker`
  entrega os eventos ao `ProductConsumer` e o `ProductProjectionService` aplica
  cada mudança de forma atômica.
- **Contratos** — O módulo `common` contém os tipos de evento e seus dados
  de integração, o contrato da DLT e a política de retry. As entidades JPA ficam no adaptador de persistência.

### Onde encontrar os tipos

Cada tipo declarado no código tem seu próprio arquivo Java. Os pacotes seguem
a responsabilidade do tipo na aplicação. Os caminhos abaixo são relativos a
`com.labcqrs.javaspringcqrs`.

| Pacote | Responsabilidade |
| --- | --- |
| `command.application.port.in.command` | Comandos aceitos pelo `CommandBus`, como `CreateProduct` e `CreateReview` |
| `command.domain.event` | Eventos de domínio, como `ProductCreated` e `ReviewCreated` |
| `command.infrastructure.adapter.in.rest.request` | Corpos das requisições HTTP e validações de entrada |
| `command.application.port.out` | Portas de saída, incluindo `QuarantineSource` para a consulta de falhas |
| `command.application.dto` | Resultado paginado da consulta de quarentena, `QuarantinePage` |
| `command.infrastructure.adapter.out.outbox.dto` | Colunas da consulta JPA representadas por `OutboxQuarantineRow` |
| `common.delivery` | Contratos compartilhados de entrega, incluindo `PendingDlt` |
| `query.consumer.retry` | Contagem de falhas e espera entre tentativas de gravação na inbox |

As interfaces seladas `Command` e `ProductEvent` declaram as implementações
permitidas em seus respectivos pacotes. O adaptador `JpaEventOutbox` converte
os eventos de domínio em contratos de integração de `common.domain.event`.

### Tratamento de erros administrativos

Os adaptadores da outbox e do serviço de projeção traduzem falhas técnicas em
exceções da aplicação. O `DeadLetterExceptionHandler` usa o tipo da exceção
para definir o status HTTP. A causa original fica disponível para diagnóstico
e a resposta de erro não inclui detalhes do banco ou da mensagem.

| Situação | Exceção | HTTP |
| --- | --- | --- |
| Filtros ou paginação inválidos | `InvalidQuarantineQueryException` | 400 |
| Conteúdo incompatível com o evento retido | `InvalidPayloadCorrectionException` | 400 |
| Fonte da listagem indisponível | `QuarantineUnavailableException` | 503 |
| Falha ao confirmar a correção | `PayloadCorrectionException` | 503 |
| Falha ao confirmar o reprocessamento remoto | `ReplayUnavailableException` | 503 |

As três exceções de indisponibilidade estendem `DltUnavailableException`.
A tradução da outbox ocorre fora da transação para incluir falhas de abertura
e de confirmação. Erros de integridade e de sintaxe SQL, assim como falhas
locais no reprocessamento, seguem o tratamento padrão do servidor (500).
O conflito de versão na correção mantém o status 409.

## Entrega, reprocessamento e operação

1. O comando grava a alteração e o evento em `outbox_events` na mesma
   transação. O Hibernate cria a tabela com a configuração local `ddl-auto=update`.
   As alterações de um mesmo produto usam bloqueio de escrita antes da alocação
   do identificador sequencial do evento.
2. O publicador busca o evento mais antigo **de cada produto**. Se esse evento
   estiver aguardando uma tentativa ou em quarentena, a busca considera os
   demais produtos. A publicação usa a chave `productId`. Após o ACK de
   `tp-query`, o publicador remove a linha na mesma transação que a bloqueou.
3. Antes de confirmar o offset, o consumidor grava a mensagem em
   `projection_inbox`, com ID `tópico:partição:offset`. Uma reentrega do mesmo
   registro pendente preserva as tentativas e a quarentena. Se o MongoDB
   estiver indisponível, o consumidor mantém o offset pendente e repete a
   gravação com backoff até recuperar o armazenamento.
4. O worker agrupa por chave e escolhe o menor offset antes de verificar o
   horário da tentativa. A reserva da mensagem expira em 90 segundos se a
   instância cair. A projeção avança `lastEventId` junto com a alteração e
   mantém um marcador em exclusões. Isso permite reentrega após uma falha
   entre aplicar a alteração e remover a mensagem da entrada.

### Tentativas e isolamento

| Configuração | Padrão | Uso |
| --- | ---: | --- |
| `delivery.retry.max-attempts` | 5 | Total de tentativas por etapa, incluindo a primeira |
| `delivery.retry.max-dlt-attempts` | 5 | Total de tentativas de envio à DLT por ciclo, incluindo a primeira. Configure `DLT_MAX_ATTEMPTS` em cada serviço. |
| `delivery.retry.initial-delay-ms` | 1000 | Teto da primeira espera em milissegundos |
| `delivery.retry.max-delay-ms` | 30000 | Limite por intervalo |
| `outbox.poll-delay-ms` | 250 | Intervalo entre ciclos de publicação |
| `outbox.batch-size` | 100 | Máximo de tentativas por ciclo em cada instância do publicador |
| `projection.poll-delay-ms` | 250 | Intervalo entre ciclos da projeção |

A cada falha, o backoff exponencial com jitter sorteia uma espera entre 50%
e 100% do intervalo, arredondando o limite inferior para cima em milissegundos.
Com os padrões, as faixas são 0,5–1 s, 1–2 s, 2–4 s e 4–8 s. O sorteio continua
mesmo ao atingir o teto de 30 s, com esperas de 15–30 s. A política vale para
a outbox, a projeção, os reenvios à DLT e as falhas de gravação na inbox.

O horário de elegibilidade fica em `nextAttemptAt` no MongoDB ou
`next_attempt_at` no MySQL. A tentativa ocorre em um ciclo posterior a esse
horário. O intervalo padrão de 250 ms distribui as primeiras tentativas por
vários ciclos. Cada ciclo processa até 100 eventos na outbox por padrão e
até 100 produtos na projeção.

### Publicadores concorrentes

Configure `OUTBOX_BATCH_SIZE` com um inteiro positivo para mudar o lote por
instância. Cada tentativa usa uma transação para um único evento. Se a busca
não encontrar um evento disponível, o ciclo termina antes do limite.

O Compose e o teste de integração usam a mesma imagem MySQL com InnoDB e
`READ COMMITTED`. Em um banco externo, confira `@@transaction_isolation` na
conexão da aplicação. A consulta usa `FOR UPDATE SKIP LOCKED` para pular
linhas bloqueadas por outros publicadores. Se o primeiro evento do produto A
estiver bloqueado, aguardando uma tentativa ou em quarentena, o `NOT EXISTS`
retém os eventos seguintes de A. Outro publicador pode processar o produto B
nesse intervalo. A chave Kafka continua sendo `productId`.

O bloqueio permanece até o fim da transação, inclusive durante o envio ao
Kafka. Se o processo cair após o ACK e antes do commit, o evento poderá ser
reenviado com o mesmo `eventId`. A projeção usa `lastEventId` para ignorar
essa duplicata. Para executar os testes concorrentes, disponibilize o Docker
e rode `./mvnw -pl command -am test`. Sem Docker o Testcontainers pula esses testes.

### Quarentena

Se a última tentativa falhar, a aplicação envia uma cópia a `tp-query.DLT`
com a mesma chave. O JSON contém `stage` (`outbox` ou `projection`), `sourceId`,
`productKey`, `attempts`, `error` (classe da exceção), `originalMessage` e `replayVersion`.
Se o JSON da outbox estiver corrompido, o campo `originalMessage` contém o payload bruto.
O envio à DLT tem seu próprio contador. O padrão é de cinco tentativas no total,
com as mesmas faixas de espera e um novo sorteio a cada falha. O limite precisa ser positivo e conta
chamadas da aplicação, independentemente das retentativas internas do produtor Kafka.
Após o ACK, `deadLetteredAt` registra a confirmação. Se a última tentativa também
falhar, a aplicação suspende os envios automáticos e registra uma pendência manual.
Um timeout pode indicar que a confirmação se perdeu mesmo que o broker tenha recebido o evento.

A entrega é pelo menos uma vez. Uma queda após o ACK pode duplicar uma mensagem
na DLT. Para correlacionar duplicatas, use `stage`, `sourceId` e `replayVersion`. Monitore
a DLT, as tentativas de publicação, a idade dos registros pendentes e o atraso
do grupo `labcqrs-group`. O atraso Kafka pode estar zerado com projeções pendentes.

### Avaliar falhas no envio à DLT

No MySQL, a transação da Outbox grava uma linha em `pending_dlt_events`.
A chave `event_id` referencia `outbox_events.id` e mantém uma única pendência
por evento. O payload e a posição original ficam na Outbox. O Hibernate cria a
tabela com o `ddl-auto=update` local. Atualize os publicadores antigos antes de
retomar a publicação, pois eles desconhecem a tabela de pendências.

No MongoDB, a projeção grava o campo `pendingDlt` no próprio documento de
`projection_inbox` e libera a reserva na mesma atualização. Nas duas etapas,
os demais produtos continuam avançando. Os eventos posteriores do mesmo produto
aguardam a resolução da pendência.

1. Consulte `GET /api/v1/dlt` e procure itens com `pendingDlt` preenchido.
   `pendingDlt.since` indica quando os envios pararam, `failures` informa o total
   de falhas na DLT e `pendingDlt.error` contém a classe do último erro de envio.
   O campo `error` do evento preserva o erro original. Se uma configuração nova
   já encontrar o limite atingido, a pendência pode não ter a classe do erro da DLT.
2. Investigue a causa original e a disponibilidade do tópico. Monitore também
   a idade e o volume das pendências locais, que podem não aparecer no Kafka.
3. Depois de corrigir o problema, use `POST /api/v1/dlt/reprocess` com a identidade
   e versão listadas. A API libera o evento para a operação original. No MySQL,
   a remoção da pendência e a liberação da Outbox ocorrem na mesma transação.
   Evite remover registros diretamente no banco.

Para conferir as pendências da escrita sem expor o conteúdo das mensagens, use

```sql
SELECT p.event_id, e.product_id, e.event_type, e.replay_version,
       e.attempts, e.last_error, e.dlt_failures, p.dlt_error, p.pending_since
FROM pending_dlt_events p
JOIN outbox_events e ON e.id = p.event_id
ORDER BY p.pending_since, p.event_id;
```

### Listar eventos que aguardam ação manual

Use `GET /api/v1/dlt` no serviço `command` (porta 8080) com o mesmo token
administrativo do reprocessamento. O endpoint inclui eventos com confirmação
da DLT (`deadLetteredAt`) e pendências sem confirmação (`pendingDlt`). A listagem
exclui tentativas em curso, eventos liberados e cópias históricas do Kafka.

```sh
curl -sS -H "Authorization: Bearer $DLT_REPLAY_TOKEN" \
  'http://localhost:8080/api/v1/dlt?productId=42&stage=projection&page=0&size=20'
```

| Parâmetro opcional | Uso |
| --- | --- |
| `productId` | Filtra por ID inteiro positivo. `productKey` é aceito como nome alternativo para o mesmo ID. |
| `stage` | Aceita `outbox` ou `projection`. Sem o parâmetro, consulta as duas etapas. |
| `page` | Número da página, começando em 0. |
| `size` | Quantidade de itens por página, de 1 a 100. O padrão é 20. |

Neste exemplo, apenas um evento corresponde aos filtros.

```json
{
  "content": [
    {
      "stage": "projection",
      "sourceId": "tp-query:0:123",
      "productKey": "42",
      "replayVersion": 0,
      "deadLetteredAt": "2026-12-28T12:00:00Z",
      "attempts": 5,
      "error": "java.lang.IllegalStateException"
    }
  ],
  "page": 0,
  "size": 20,
  "totalElements": 1,
  "totalPages": 1
}
```

A paginação é única para as duas fontes. Primeiro vêm os registros da outbox,
depois os da projeção. Cada etapa é ordenada por data de quarentena ou pendência decrescente,
com desempate pelo ID de origem decrescente. A lista reflete o estado atual e pode
mudar entre requisições. Atualize a página depois de liberar um evento.

Uma página sem resultados retorna HTTP 200 com `content` vazio. Filtros ou
paginação inválidos retornam 400. Token ausente ou incorreto retorna 401.
Se uma fonte necessária estiver indisponível, a API retorna 503 para evitar
totais parciais. O filtro `stage=outbox` dispensa o serviço de leitura.

### Corrigir o payload antes de reprocessar

Use `PUT /api/v1/dlt/payload` na porta 8080 com o token administrativo.
Copie da listagem os quatro campos de identificação, incluindo
`replayVersion` mesmo quando for zero. Envie apenas esses campos e o
`payload` **completo**. No exemplo, o operador corrige a nota de uma avaliação.

```sh
curl -i -X PUT http://localhost:8080/api/v1/dlt/payload \
  -H "Authorization: Bearer $DLT_REPLAY_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{
    "stage": "projection",
    "sourceId": "tp-query:0:123",
    "productKey": "42",
    "replayVersion": 0,
    "payload": {"id": 9, "productId": 42, "userName": "Ana", "rating": 5}
  }'
```

O HTTP 200 devolve o corpo para o próximo `POST /api/v1/dlt/reprocess`.

```json
{"stage":"projection","sourceId":"tp-query:0:123","productKey":"42","replayVersion":1}
```

A edição mantém o primeiro evento do produto retido, com os mesmos erros,
contadores e posição. A versão avança a cada edição ou liberação. Se dois
operadores usarem a mesma versão, apenas uma operação terá efeito. Um pedido
de reprocessamento com a versão anterior recebe 204 e mantém a retenção.

| Tipo armazenado | Conteúdo aceito em `payload` |
| --- | --- |
| `PRODUCT_CREATED` | Objeto com `id`, `name`, `description`, `imageUrl` e `value` numérico |
| `PRODUCT_UPDATED` | Mesmos campos, com `imageUrl` opcional |
| `REVIEW_CREATED` | Objeto com `id`, `productId`, `userName` e `rating` inteiro de 0 a 5. Preserve o ID da avaliação. |
| `PRODUCT_DELETED` | ID numérico do produto, por exemplo `42` |

O produto precisa coincidir com a chave retida. O tipo e o `eventId` vêm
do registro original. Para `outbox`, use o ID da outbox em `sourceId`, por
exemplo `"87"`. O MySQL mantém o tipo separado do payload e permite reparar
até um JSON corrompido. Para `projection`, o serviço chama
`PUT /internal/dlt/payload` e substitui somente o campo `payload` da mensagem
na inbox do MongoDB. O envelope precisa estar legível e ter tipo conhecido.

| HTTP | Resultado |
| --- | --- |
| 400 | Identidade ou versão inválida, payload incompatível ou tentativa de mudar o produto ou a avaliação |
| 401 | Token ausente, incorreto ou desabilitado |
| 409 | Evento ausente, fora da primeira posição, em processamento, sem retenção, com versão desatualizada ou envelope ilegível |
| 503 | Não foi possível confirmar a operação. Consulte a listagem novamente antes de repetir. |

A alteração substitui o conteúdo local. As mensagens históricas no Kafka e os
dados de negócio no MySQL permanecem intactos. Confira os dados na origem
antes de editar, especialmente quando a DLT não recebeu uma cópia. Uma
correção incompatível com o cadastro pode causar divergência na projeção.
Eventos que já foram aplicados continuam sujeitos à verificação de `lastEventId`.

### Reprocessar um evento em quarentena ou pendente

Quando uma falha de A1 retém A2, B1 pode avançar na mesma partição. A1 permanece
na base de origem mesmo após o envio à DLT. Corrija a causa da falha antes
de solicitar o reprocessamento. A operação usa o payload atual e preserva
a chave, o identificador e a posição. Se editou o payload, envie o corpo
devolvido pelo PUT com a versão atualizada.

Use `POST /api/v1/dlt/reprocess` no serviço `command` com o item escolhido em
`content` ou apenas seus campos `stage`, `sourceId`, `productKey` e `replayVersion`.
A listagem omite o conteúdo original do evento. Para registros anteriores à criação de
`replayVersion`, use zero. O exemplo abaixo libera uma projeção no MongoDB após a correção.

```sh
curl -i -X POST http://localhost:8080/api/v1/dlt/reprocess \
  -H "Authorization: Bearer $DLT_REPLAY_TOKEN" \
  -H "Content-Type: application/json" \
  -d '{"stage":"projection","sourceId":"tp-query:0:123","productKey":"42","replayVersion":1}'
```

Para uma falha de publicação no MySQL, use a mesma rota com o ID da outbox.

```json
{"stage":"outbox","sourceId":"87","productKey":"42","replayVersion":0}
```

| HTTP | Resultado |
| --- | --- |
| 202 | O registro original foi liberado. O processamento continua em segundo plano. |
| 204 | Nenhuma alteração. Não há pendência ou quarentena correspondente na primeira posição desse produto e versão. |
| 400 | Etapa, identificador ou versão inválidos. |
| 401 | Token ausente, incorreto ou sem configuração. |
| 503 | O serviço de escrita não conseguiu confirmar a operação no serviço de leitura. Repita a mesma requisição. |

Para `projection`, o serviço de escrita encaminha a solicitação à rota interna
`/internal/dlt/reprocess` no serviço de leitura. Configure `DLT_QUERY_URL`
no `command` se o endereço diferir de `http://localhost:8082`. Use TLS fora
do ambiente local e restrinja o acesso à rota interna.

Somente o primeiro evento da fila do produto, pendente ou em quarentena, pode voltar ao
processamento. A operação zera os contadores, incrementa `replayVersion` e libera
a posição original. Chamadas concorrentes para a mesma versão têm um único
efeito. Se A1 falhar de novo e voltar à DLT, a mensagem terá uma nova versão.
Repetir a solicitação antiga não libera essa nova quarentena. Após o sucesso
de A1, A2 avança automaticamente.

A ordem por produto é necessária porque as avaliações são incrementais.
Preserve a sequência da outbox e a chave de particionamento. Evite mudar
a quantidade de partições com eventos em trânsito. A idempotência cobre
reentregas do Kafka. Cada novo POST representa um comando independente.

Ao migrar, pause os produtores antigos e deixe o consumidor escoar o tópico
antes de ativar as novas escritas. Mensagens antigas sem `eventId` são aceitas
enquanto o produto ainda não tiver uma sequência. A proteção contra atualizações
antigas passa a valer com os eventos numerados.

## Verificação

Execute `./mvnw clean verify`. Com Docker disponível, o Testcontainers inicia
MySQL e MongoDB isolados e o Spring Kafka fornece brokers de teste. Sem Docker,
as duas classes de integração com contêineres são ignoradas. Os demais testes
incluem HTTP, transações com H2 e falhas simuladas do Kafka.
