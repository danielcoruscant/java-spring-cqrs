# Notas do projeto

[Início](README.md) · [Arquitetura](docs/fluxos.md) · [Laboratório](docs/roteiro.md) · [Referência](docs/referencia.md)

## Módulos Maven

| Módulo | Conteúdo | Classe principal |
| --- | --- | --- |
| `common` | Contratos de eventos, quarentena e retry | — |
| `command` | Serviço de escrita (MySQL) | `CommandApplication` |
| `query` | Serviço de leitura (MongoDB) | `QueryApplication` |

O pacote base é `com.labcqrs.javaspringcqrs`.

## Dicas de desenvolvimento

- Use JDK 25 e o Maven Wrapper: `./mvnw clean verify` (no PowerShell, `.\mvnw.cmd clean verify`).
- No VS Code, abra a raiz do projeto e atualize a configuração Java ao alterar os POMs.
- Ao rodar pela IDE, configure as mesmas variáveis do terminal: `KAFKA_BOOTSTRAP_SERVERS` e `OUTBOX_PUBLISHER_STRATEGY`.
- O POM raiz declara `license` e `developers` vazios para não herdar os do POM pai. Revise se trocar o pai.

## Referências

- [Maven](https://maven.apache.org/guides/index.html)
- [Spring Boot](https://docs.spring.io/spring-boot/4.2.1/index.html)
- [Spring Data JPA](https://docs.spring.io/spring-boot/4.2.1/reference/data/sql.html#data.sql.jpa-and-spring-data)
- [Spring Data MongoDB](https://docs.spring.io/spring-boot/4.2.1/reference/data/nosql.html#data.nosql.mongodb)
- [Spring for Apache Kafka](https://docs.spring.io/spring-boot/4.2.1/reference/messaging/kafka.html)
