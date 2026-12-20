import json
import sys
from datetime import datetime, timezone

from kafka import KafkaProducer

import config


def main():
    if not config.BATCH_FILE.exists():
        raise FileNotFoundError("Нет выборки. Сначала запустите prepare_batch.py.")
    producer = KafkaProducer(
        bootstrap_servers=config.BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(
            value, ensure_ascii=False
        ).encode("utf-8"),
        acks="all",
        retries=5,
    )
    sent = 0
    try:
        with config.BATCH_FILE.open(encoding="utf-8") as file:
            for line in file:
                vacancy = json.loads(line)
                message = {
                    "vacancy_id": vacancy["vacancy_id"],
                    "name": vacancy["name"],
                    "description": vacancy["description"],
                    "sent_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                }
                producer.send(config.VACANCIES_TOPIC, value=message).get(timeout=30)
                sent += 1
                print(f"sent {sent}: vacancy_id={message['vacancy_id']}", flush=True)
    finally:
        producer.flush(timeout=30)
        producer.close()
    if sent < config.EXPECTED_ROWS:
        raise RuntimeError(f"Отправлено только {sent} вакансий, ожидалось минимум 150.")
    print(f"Отправлено в Kafka: {sent}")


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"Ошибка Producer: {error}", file=sys.stderr)
        raise
