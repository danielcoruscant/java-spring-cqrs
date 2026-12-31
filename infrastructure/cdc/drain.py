#!/usr/bin/env python3
"""Consulta a drenagem do Compose local. O command em modo CDC é responsável pela limpeza."""
import argparse
import time
import subprocess
import sys


def compose(service, *args, stdin=None):
    return subprocess.run(
        ["docker", "compose", "exec", "-T", service, *args],
        input=stdin, capture_output=True, check=True, timeout=120
    ).stdout


def mysql(sql):
    return compose("mysql", "sh", "-c", 'MYSQL_PWD="$MYSQL_ROOT_PASSWORD" mysql -uroot -BN command',
                   stdin=sql.encode()).decode().splitlines()


def drain(wait):
    while True:
        total, confirmed = map(int, mysql("""
            SELECT COUNT(*), COUNT(c.event_id)
            FROM outbox_cdc e LEFT JOIN outbox_cdc_confirmations c
              ON c.event_id=e.id AND c.topic='tp-query' AND c.product_id=e.product_id
              AND c.payload_sha256=SHA2(e.payload,256)
        """)[0].split())
        print(f"Eventos pendentes de confirmação: {total - confirmed}. Confirmados em retenção: {confirmed}.",
              flush=True)
        if not total:
            return 0
        if not wait:
            return 1
        time.sleep(5)


if __name__ == "__main__":
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument("--wait", "--apply", action="store_true", help="aguarda a limpeza automática pelo command")
    try:
        sys.exit(drain(parser.parse_args().wait))
    except subprocess.CalledProcessError as exc:
        sys.exit(exc.stderr.decode(errors="replace"))
