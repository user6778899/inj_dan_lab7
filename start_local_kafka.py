import os
import subprocess
import sys
import tempfile
import time
from pathlib import Path

from kafka import KafkaAdminClient
from kafka.errors import KafkaError

import config


def main():
    kafka_home = Path(os.environ.get("KAFKA_HOME", ""))
    if not (kafka_home / "libs").is_dir():
        raise FileNotFoundError(
            "Задайте KAFKA_HOME на распакованный Apache Kafka 4.x."
        )
    run_dir = Path(tempfile.mkdtemp(prefix="lab7-kafka-"))
    data_dir = run_dir / "data"
    data_dir.mkdir()
    properties = run_dir / "server.properties"
    properties.write_text(
        "\n".join([
            "process.roles=broker,controller",
            "node.id=1",
            "controller.quorum.voters=1@127.0.0.1:9093",
            "listeners=PLAINTEXT://127.0.0.1:9092,CONTROLLER://127.0.0.1:9093",
            "advertised.listeners=PLAINTEXT://127.0.0.1:9092",
            "controller.listener.names=CONTROLLER",
            "listener.security.protocol.map=CONTROLLER:PLAINTEXT,PLAINTEXT:PLAINTEXT",
            f"log.dirs={data_dir.as_posix()}",
            "num.partitions=1",
            "offsets.topic.replication.factor=1",
            "transaction.state.log.replication.factor=1",
            "transaction.state.log.min.isr=1",
            "group.initial.rebalance.delay.ms=0",
        ]),
        encoding="utf-8",
    )
    java = os.environ.get("JAVA_HOME")
    java_exe = str(Path(java) / "bin" / "java.exe") if java else "java"
    classpath = str(kafka_home / "libs" / "*")
    storage = [java_exe, "-cp", classpath, "kafka.tools.StorageTool"]
    cluster_result = subprocess.run(
        storage + ["random-uuid"],
        cwd=kafka_home,
        check=True,
        capture_output=True,
        text=True,
    )
    cluster_id = cluster_result.stdout.strip().splitlines()[-1]
    subprocess.run(
        storage + ["format", "-t", cluster_id, "-c", str(properties)],
        cwd=kafka_home,
        check=True,
    )
    log_path = config.LOG_DIR / "kafka.log"
    with log_path.open("w", encoding="utf-8") as log:
        broker = subprocess.Popen(
            [
                java_exe, "-Xms512m", "-Xmx512m", "-cp", classpath,
                "kafka.Kafka", str(properties),
            ],
            cwd=kafka_home,
            stdout=log,
            stderr=subprocess.STDOUT,
        )
        try:
            for attempt in range(60):
                if broker.poll() is not None:
                    raise RuntimeError(
                        f"Kafka завершился с кодом {broker.returncode}; см. {log_path}"
                    )
                try:
                    admin = KafkaAdminClient(
                        bootstrap_servers=config.BOOTSTRAP_SERVERS,
                        client_id="lab7-readiness-check",
                        bootstrap_timeout_ms=3000,
                        request_timeout_ms=3000,
                    )
                    try:
                        admin.list_topics()
                    finally:
                        admin.close()
                    ready_message = (
                        f"Kafka ready: Apache Kafka 4.0.1, pid={broker.pid}, "
                        f"cluster={cluster_id}"
                    )
                    log.write(ready_message + "\n")
                    log.flush()
                    print(ready_message, flush=True)
                    return_code = broker.wait()
                    if return_code:
                        raise RuntimeError(f"Kafka завершился с кодом {return_code}.")
                    log.write("Kafka stopped.\n")
                    log.flush()
                    return
                except KafkaError:
                    time.sleep(1)
            raise TimeoutError(f"Kafka не запустился за 60 секунд; см. {log_path}")
        except BaseException:
            if broker.poll() is None:
                broker.terminate()
                broker.wait(timeout=10)
            raise


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"Ошибка запуска локального Kafka: {error}", file=sys.stderr)
        raise
