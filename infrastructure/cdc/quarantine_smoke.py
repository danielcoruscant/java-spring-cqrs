#!/usr/bin/env python3
"""Verifica quarentena e retomada entre os dois serviços em um Compose exclusivo."""
import json
import os
from pathlib import Path
import subprocess
import sys
import urllib.request
import uuid

sys.dont_write_bytecode = True
from smoke import application, compose, free_port, mysql, wait_for


def exercise(api, query):
    def admin(path="", body=None):
        headers = {"Content-Type": "application/json"}
        method = "GET" if body is None else "PUT" if path == "/payload" else "POST"
        req = urllib.request.Request(api + "/quarantine" + path, method=method, headers=headers,
                                     data=json.dumps(body).encode() if body else None)
        with urllib.request.urlopen(req, timeout=10) as response:
            return json.load(response)

    def products():
        with urllib.request.urlopen(query + "/products/query", timeout=5) as response:
            return {item["name"] for item in json.load(response)}

    # A chave divergente falha na projeção. O JSON truncado falha antes do envio ao Kafka.
    mysql("""
        INSERT INTO outbox_events(product_id, event_type, payload) VALUES
        (42, 'PRODUCT_CREATED', '{"id":999}'),
        (42, 'PRODUCT_UPDATED', '{broken'),
        (43, 'PRODUCT_CREATED', '{"id":43,"name":"Healthy","description":"Ok","imageUrl":"a","value":1}'),
        (44, 'PRODUCT_CREATED', '{broken')
    """)
    wait_for(lambda: admin()["totalElements"] == 3 and products() == {"Healthy"})
    path = "/reprocess/batch"
    # O item ainda está inválido. A nova quarentena precisa entrar no próximo lote sem trocar chaves.
    assert admin(path, {"productId": 44}) == {"selected": 1, "requeued": 1, "skipped": 0}
    assert not mysql("SELECT event_key FROM quarantine_replay_reservations")
    wait_for(lambda: any(e["productKey"] == "44" and e["replayVersion"] == 1 for e in admin()["content"]))
    for item in admin()["content"]:
        identity = {field: item[field] for field in ("stage", "sourceId", "productKey", "replayVersion")}
        name = "First" if item["stage"] == "projection" else "Updated" if item["productKey"] == "42" else "Other"
        payload = dict(id=int(item["productKey"]), name=name, description="Ok", imageUrl="a", value=1)
        assert admin("/payload", dict(identity, payload=payload))["replayVersion"] == item["replayVersion"] + 1

    assert admin(path, {"productId": 42}) == {"selected": 2, "requeued": 2, "skipped": 0}
    assert admin(path, {"productId": 42}) == {"selected": 0, "requeued": 0, "skipped": 0}
    wait_for(lambda: products() == {"Healthy", "Updated"})
    assert admin()["totalElements"] == 1
    assert admin(path, {"all": True})["requeued"] == 1
    assert not mysql("SELECT event_key FROM quarantine_replay_reservations")
    wait_for(lambda: products() == {"Healthy", "Updated", "Other"} and admin()["totalElements"] == 0)
    topics = compose("kafka", "/opt/kafka/bin/kafka-topics.sh", "--bootstrap-server", "kafka:29092", "--list")
    assert [t for t in topics.splitlines() if not t.startswith(b"__")] == [b"tp-query"]
    print("OK: correção, ordem, isolamento e reservas temporárias por lote via MySQL e MongoDB, apenas tp-query.")


if __name__ == "__main__":
    os.chdir(Path(__file__).resolve().parents[2])
    os.environ.update(COMPOSE_PROJECT_NAME="quarantine-test-" + uuid.uuid4().hex[:12],
                      COMPOSE_PROFILES="cdc", COMPOSE_FILE="docker-compose.yml")
    for key in ["MYSQL_PORT", "MONGO_PORT", "KAFKA_PORT"]:
        os.environ[key] = free_port()
    os.environ.update(SPRING_DATASOURCE_URL="jdbc:mysql://localhost:" + os.environ["MYSQL_PORT"] + "/command",
                      SPRING_MONGODB_URI="mongodb://root:example@localhost:" + os.environ["MONGO_PORT"] +
                                         "/query?authSource=admin",
                      KAFKA_BOOTSTRAP_SERVERS="localhost:" + os.environ["KAFKA_PORT"],
                      DELIVERY_RETRY_MAXATTEMPTS="2", DELIVERY_RETRY_INITIALDELAYMS="250")
    try:
        subprocess.run(["docker", "compose", "up", "-d", "--wait", "mysql", "mongo", "kafka"], check=True)
        # Simula a atualização de um banco com uma reserva abandonada da versão anterior.
        mysql("""
            CREATE TABLE quarantine_replay_reservations (
                event_key VARCHAR(96) PRIMARY KEY, execution_id VARCHAR(36) NOT NULL,
                reserved_at TIMESTAMP(6) NOT NULL, INDEX replay_execution (execution_id),
                INDEX replay_reserved_at (reserved_at)
            );
            INSERT INTO quarantine_replay_reservations VALUES ('outbox/99/0', 'old', CURRENT_TIMESTAMP(6))
        """)
        with application("query") as query:
            os.environ["QUARANTINE_QUERY_URL"] = query.removesuffix("/api/v1")
            with application("command") as command:
                assert mysql("SELECT event_key FROM quarantine_replay_reservations WHERE expires_at <= CURRENT_TIMESTAMP(6)")
                exercise(command, query)
    finally:
        subprocess.run(["docker", "compose", "down", "-v"], check=True)
