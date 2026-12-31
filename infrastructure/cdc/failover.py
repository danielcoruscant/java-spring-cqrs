#!/usr/bin/env python3
"""Valida a troca de worker sem reinício do processo morto. Execute após ./mvnw package."""
import json
import os
import subprocess
import sys
import time

sys.dont_write_bytecode = True

from smoke import application, connect_json, kafka_records, mysql, send, setup_project, streaming, wait_for


def workers():
    # A imagem anuncia o IP interno como worker_id. Limite os alvos ao Compose deste teste.
    ids = subprocess.check_output(["docker", "compose", "ps", "-q", "connect"], text=True).split()
    containers = json.loads(subprocess.check_output(["docker", "inspect", *ids]))
    result = {}
    for container in containers:
        labels = container["Config"]["Labels"]
        if (labels["com.docker.compose.project"] != os.environ["COMPOSE_PROJECT_NAME"]
                or labels["com.docker.compose.service"] != "connect"):
            raise RuntimeError("Worker fora do projeto de teste")
        network, = container["NetworkSettings"]["Networks"].values()
        result[network["IPAddress"] + ":8083"] = container["Id"]
    return result


def owner():
    status = connect_json("/connectors/cqrs-outbox/status")
    if status["connector"]["state"] == "RUNNING" and len(status["tasks"]) == 1:
        task = status["tasks"][0]
        if task["state"] == "RUNNING" and task["id"] == 0:
            return task["worker_id"]


def confirmed():
    return mysql("SELECT event_id FROM outbox_cdc_confirmations ORDER BY event_id")


def exercise(api):
    product = {"name": "Antes", "description": "Teste", "value": 10.15, "imageUrl": "image"}
    send(api, "POST", "/products", product)
    subprocess.run(["bash", "infrastructure/cdc/register.sh"], check=True)
    wait_for(streaming)
    wait_for(lambda: confirmed() == ["1"])
    pool = workers()
    assert len(pool) == 3, pool
    active = owner()
    victim = pool.pop(active)
    print(f"Task 0 em {active}. Outros workers: {list(pool)}", flush=True)
    # Impede que a política de restart mascare uma falha de redistribuição.
    subprocess.run(["docker", "update", "--restart=no", victim], check=True)
    start = time.monotonic()
    subprocess.run(["docker", "kill", "--signal=KILL", victim], check=True)
    send(api, "PUT", "/products/1", dict(product, name="Durante"))
    assert confirmed() == ["1"]
    wait_for(lambda: owner() in pool)
    replacement = owner()
    print(f"Task 0 em {replacement} após {time.monotonic() - start:.1f} s.", flush=True)
    wait_for(lambda: confirmed() == ["1", "2"])
    print(f"Evento da interrupção confirmado após {time.monotonic() - start:.1f} s.", flush=True)
    send(api, "PUT", "/products/1", dict(product, name="Depois"))
    wait_for(lambda: confirmed() == ["1", "2", "3"])
    ids = [json.loads(value)["eventId"] for key, value in kafka_records() if key == b"1"]
    assert list(dict.fromkeys(ids)) == [1, 2, 3], ids
    assert workers() == pool and owner() == replacement
    print("OK: failover automático com o worker original desligado. IDs no tp-query:", ids)


if __name__ == "__main__":
    setup_project()
    os.environ["CDC_RECOVERY_ENABLED"] = "false"
    try:
        subprocess.run(["docker", "compose", "up", "-d", "--wait", "connect-api"], check=True)
        with application("command", "cdc") as command:
            exercise(command)
    except Exception:
        subprocess.run(["docker", "compose", "logs", "--tail=20", "connect", "connect-api"])
        raise
    finally:
        subprocess.run(["docker", "compose", "down", "-v"], check=True)
