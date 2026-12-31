#!/usr/bin/env python3
"""Teste ponta a ponta em um projeto Compose exclusivo. Execute depois de ./mvnw package."""
import contextlib
import json
import os
import re
from pathlib import Path
import socket
import subprocess
import sys
import tempfile
import time
import urllib.error
import urllib.request
import uuid

sys.dont_write_bytecode = True

from drain import compose, drain, mysql


def kafka_records():
    # O tópico pode conter eventos publicados antes da troca, duplicatas e partições vazias.
    raw = compose("kafka", "/opt/kafka/bin/kafka-console-consumer.sh",
                  "--bootstrap-server", "kafka:29092", "--topic", "tp-query",
                  "--from-beginning", "--timeout-ms", "4000", "--isolation-level", "read_committed",
                  "--property", "print.key=true")
    for record in raw.splitlines():
        key, _, message = record.partition(b"\t")
        yield key, message


def free_port():
    with socket.socket() as sock:
        sock.bind(("127.0.0.1", 0))
        return str(sock.getsockname()[1])


def wait_for(condition):
    for _ in range(120):
        try:
            if condition():
                return
        except (urllib.error.URLError, ConnectionError, TimeoutError):
            pass
        time.sleep(0.5)
    raise TimeoutError(condition)


@contextlib.contextmanager
def application(module, strategy="polling", retention=3600):
    jar, = Path(module, "target").glob("java-spring-cqrs-*.jar")
    port = free_port()
    address = f"http://127.0.0.1:{port}/api/v1"
    with tempfile.TemporaryFile() as log:
        process = subprocess.Popen(["java", "-jar", str(jar), "--server.address=127.0.0.1",
                                    "--server.port=" + port, "--outbox.publisher.strategy=" + strategy,
                                    "--outbox.cdc.cleanup-interval-ms=500", "--outbox.cdc.batch-size=1",
                                    "--outbox.cdc.retention-seconds=" + str(retention)],
                                   stdout=log, stderr=subprocess.STDOUT)
        try:
            def ready():
                if process.poll() is not None:
                    raise RuntimeError(module + " encerrou durante a inicialização")
                with socket.create_connection(("127.0.0.1", port), timeout=1):
                    return True
            wait_for(ready)
            yield address
            if strategy == "cdc" and retention > 0:
                report = os.pread(log.fileno(), os.fstat(log.fileno()).st_size, 0)
                assert b"binlog_lag_bytes=" in report, "Posição do binlog não foi monitorada"
                assert b"CDC unconfirmed=" in report and b"oldest_unconfirmed_seconds=" in report
        except Exception:
            log.seek(0)
            print(log.read().decode(errors="replace")[-3500:])
            raise
        finally:
            process.terminate()
            process.wait(timeout=30)


def send(api, method, path, data=None):
    req = urllib.request.Request(api + path, method=method, data=json.dumps(data).encode() if data else None,
                                 headers={"Idempotency-Key": "create-1", "Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=10) as response:
        assert response.status in (200, 201, 204)


def connect_json(path, data=None):
    url = "http://127.0.0.1:" + os.environ["CONNECT_PORT"] + path
    req = urllib.request.Request(url, data=data, method="PUT" if data else "GET",
                                 headers={"Content-Type": "application/json"})
    with urllib.request.urlopen(req, timeout=5) as response:
        return json.load(response)


def streaming():
    status = connect_json("/connectors/cqrs-outbox/status")
    if status["connector"]["state"] != "RUNNING" or not status["tasks"]:
        return False
    if status["tasks"][0]["state"] == "FAILED":
        raise RuntimeError(status["tasks"][0].get("trace"))
    if status["tasks"][0]["state"] != "RUNNING":
        return False
    offsets = connect_json("/connectors/cqrs-outbox/offsets")["offsets"]
    return offsets and offsets[0]["offset"].get("file") and not offsets[0]["offset"].get("snapshot")


def check_worker():
    settings = compose("connect", "cat", "/kafka/config/connect-distributed.properties").decode()
    assert re.search(r"^offset.flush.interval.ms=5000$", settings, re.M)
    assert mysql("SELECT @@binlog_expire_logs_seconds") == ["2592000"]
    cfg = json.loads(Path("infrastructure/cdc/connector.json").read_text())
    cfg.update({"name": "cqrs-outbox", "exactly.once.support": "required"})
    result = connect_json("/connector-plugins/io.debezium.connector.mysql.MySqlConnector/config/validate",
                          json.dumps(cfg).encode())
    if os.environ.get("CDC_EXACTLY_ONCE_SOURCE_SUPPORT") == "enabled":
        assert result["error_count"] == 0
        assert connect_json("/connectors/cqrs-outbox/config")["exactly.once.support"] == "required"
        print("Worker transacional e conector com exactly.once.support=required validados.")


def recover_from_expiry():
    # A rotação só é permitida no MySQL descartável criado por este teste.
    if not re.fullmatch(r"outbox-test-[a-f0-9]{12}", os.environ["COMPOSE_PROJECT_NAME"]):
        raise RuntimeError("Operação permitida apenas no projeto temporário deste teste")
    mysql("FLUSH BINARY LOGS")
    current = mysql("SHOW BINARY LOG STATUS")[0].split()[0]
    if not re.fullmatch(r"mysql-bin[.][0-9]+", current):
        raise RuntimeError("Nome inesperado para o binlog descartável")
    mysql(f"PURGE BINARY LOGS TO '{current}'")
    subprocess.run(["docker", "compose", "start", "connect"], check=True)
    wait_for(streaming)


def recover_failed_task():
    # Falha controlada no SELECT do snapshot, sem alterar os eventos nem desligar o worker.
    mysql(Path("infrastructure/cdc/grants.sql").read_text())
    cfg = json.loads(Path("infrastructure/cdc/connector.json").read_text())
    if os.environ.get("CDC_EXACTLY_ONCE_SOURCE_SUPPORT") == "enabled":
        cfg["exactly.once.support"] = "required"
    cfg["snapshot.select.statement.overrides.command.outbox_cdc"] = (
        "SELECT e.* FROM command.outbox_cdc e JOIN command.snapshot_gate g ON g.id=1 ORDER BY e.id")
    wait_for(lambda: connect_json("/"))
    connect_json("/connectors/cqrs-outbox/config", json.dumps(cfg).encode())

    def task_is(state):
        status = connect_json("/connectors/cqrs-outbox/status")
        return (status["connector"]["state"] == "RUNNING" and status["tasks"]
                and status["tasks"][0]["state"] == state)

    wait_for(lambda: task_is("FAILED"))
    wait_for(lambda: mysql("SELECT attempts FROM cdc_task_recovery"))
    assert not mysql("SELECT event_id FROM outbox_cdc_confirmations")
    mysql("CREATE TABLE snapshot_gate (id INT PRIMARY KEY); INSERT INTO snapshot_gate VALUES (1)")
    # Após corrigir a causa, apenas o command pode pedir o restart.
    wait_for(lambda: mysql("SELECT attempts FROM cdc_task_recovery WHERE attempts > 0"))
    wait_for(lambda: task_is("RUNNING"))
    wait_for(lambda: mysql("SELECT event_id FROM outbox_cdc_confirmations ORDER BY event_id") == ["2", "3"])
    wait_for(lambda: not mysql("SELECT attempts FROM cdc_task_recovery"))
    print("Tarefa FAILED recuperada automaticamente com o worker ativo e eventos confirmados.")


def exercise(query):
    def products():
        with urllib.request.urlopen(query + "/products/query", timeout=5) as response:
            return json.load(response)

    body = {"name": "A", "description": "Descrição", "value": 10.15, "imageUrl": "image"}
    with application("command") as api:
        send(api, "POST", "/products", body)
        wait_for(lambda: len(products()) == 1)
        wait_for(lambda: not mysql("SELECT id FROM outbox_events"))
    with application("command", "cdc") as api:
        send(api, "POST", "/products", body)  # mesma Idempotency-Key depois da troca
        send(api, "PUT", "/products/1", dict(body, name="B"))
        send(api, "POST", "/reviews", {"productId": 1, "userName": "Ana", "rating": 5})
        assert mysql("SELECT id FROM outbox_cdc ORDER BY id") == ["2", "3"]
        assert drain(False) == 1  # o conector ainda não foi registrado
        assert not mysql("SELECT event_id FROM outbox_cdc_confirmations")
        recover_failed_task()
        subprocess.run(["bash", "infrastructure/cdc/register.sh"], check=True)
        wait_for(lambda: len(products()[0]["reviews"]) == 1)
        wait_for(streaming)
        check_worker()
        send(api, "POST", "/reviews", {"productId": 1, "userName": "Bia", "rating": 4})
        wait_for(lambda: mysql("SELECT event_id FROM outbox_cdc_confirmations WHERE event_id=4"))
        # SIGKILL impede o flush de desligamento. Um stop manual do Docker pode inibir o restart.
        subprocess.run(["docker", "compose", "kill", "-s", "SIGKILL", "connect"], check=True)
        send(api, "PUT", "/products/1", dict(body, name="C"))
        assert not mysql("SELECT event_id FROM outbox_cdc_confirmations WHERE event_id=5")
        subprocess.run(["docker", "compose", "start", "connect"], check=True)
        wait_for(streaming)
        wait_for(lambda: products()[0]["name"] == "C")
        assert len(products()[0]["reviews"]) == 2
        print("Retomada após SIGKILL confirmada.")
        # A expiração do binlog força um snapshot dos eventos ainda em retenção, inclusive duplicatas.
        subprocess.run(["docker", "compose", "stop", "connect"], check=True)
        send(api, "PUT", "/products/1", dict(body, name="D"))
        recover_from_expiry()
        wait_for(lambda: products()[0]["name"] == "D")
        assert len(products()[0]["reviews"]) == 2
        wait_for(lambda: mysql("SELECT event_id FROM outbox_cdc_confirmations ORDER BY event_id")
                 == ["2", "3", "4", "5", "6"])
        assert drain(False) == 1
    # As confirmações persistem mesmo quando o consumidor reinicia com o offset já avançado.
    with application("command", "cdc", retention=0):
        wait_for(lambda: not mysql("SELECT id FROM outbox_cdc"))
        assert not mysql("SELECT event_id FROM outbox_cdc_confirmations")
        assert drain(False) == 0
    with application("command") as api:
        send(api, "DELETE", "/products/1")
        wait_for(lambda: products() == [])
    records = [(key, json.loads(value)) for key, value in kafka_records()]
    assert all(key == b"1" for key, _ in records)
    ids = [e["eventId"] for _, e in records]
    assert list(dict.fromkeys(ids)) == [1, 2, 3, 4, 5, 6, 7], ids
    assert ids.count(4) >= 2, ids
    assert [e["eventType"] for _, e in records if e["eventId"] == 4].count("REVIEW_CREATED") >= 2
    assert records[-1][1]["eventType"] == "PRODUCT_DELETED"
    for event_id in set(ids):
        copies = [e for _, e in records if e["eventId"] == event_id]
        assert all(e == copies[0] for e in copies)
    print("OK: snapshot, SIGKILL, binlog expirado, reentregas idempotentes e retenção.", ids)


def setup_project():
    os.chdir(Path(__file__).resolve().parents[2])
    os.environ.update(COMPOSE_PROJECT_NAME="outbox-test-" + uuid.uuid4().hex[:12], COMPOSE_PROFILES="cdc",
                      COMPOSE_FILE="docker-compose.yml", CDC_MYSQL_PASSWORD="cdc-local",
                      CDC_OFFSET_FLUSH_INTERVAL_MS="5000", MYSQL_BINLOG_EXPIRE_LOGS_SECONDS="2592000")
    for key in ["MYSQL_PORT", "MONGO_PORT", "KAFKA_PORT", "CONNECT_PORT"]:
        os.environ[key] = free_port()
    os.environ.update(SPRING_DATASOURCE_URL="jdbc:mysql://localhost:" + os.environ["MYSQL_PORT"] + "/command",
                      SPRING_MONGODB_URI="mongodb://root:example@localhost:" + os.environ["MONGO_PORT"] +
                                         "/query?authSource=admin",
                      KAFKA_BOOTSTRAP_SERVERS="localhost:" + os.environ["KAFKA_PORT"],
                      CDC_RECOVERY_ENABLED="true", CDC_RECOVERY_INTERVAL_MS="500",
                      CDC_RECOVERY_INITIAL_DELAY_MS="4000", CDC_RECOVERY_STABLE_MS="3000",
                      CDC_RECOVERY_ALERT_URL="", CDC_MONITOR_ENABLED="true", CDC_MONITOR_INTERVAL_MS="1000",
                      CDC_CONNECT_URL="http://127.0.0.1:" + os.environ["CONNECT_PORT"])


if __name__ == "__main__":
    setup_project()
    try:
        subprocess.run(["docker", "compose", "up", "-d", "--wait"], check=True)
        with application("query") as query:
            exercise(query)
    except Exception:
        subprocess.run(["docker", "compose", "logs", "--tail=50", "connect"])
        raise
    finally:
        subprocess.run(["docker", "compose", "down", "-v"], check=True)
