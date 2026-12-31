-- Apenas para desenvolvimento local. Em produção, provisione a senha fora do repositório.
CREATE USER IF NOT EXISTS 'outbox_reader'@'%' IDENTIFIED BY 'cdc-local';
GRANT RELOAD, SHOW DATABASES, REPLICATION SLAVE, REPLICATION CLIENT ON *.* TO 'outbox_reader'@'%';
GRANT SELECT, LOCK TABLES ON command.* TO 'outbox_reader'@'%';
