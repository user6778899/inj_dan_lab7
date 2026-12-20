import argparse
import json
import sys
import time
from datetime import datetime, timezone

from kafka import KafkaConsumer, KafkaProducer

import config
from decision_model import classify


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--idle-exit-seconds", type=int, default=5)
    args = parser.parse_args()
    consumer = KafkaConsumer(
        config.VACANCIES_TOPIC,
        bootstrap_servers=config.BOOTSTRAP_SERVERS,
        group_id=config.DECISION_GROUP,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
        max_poll_records=1,
    )
    producer = KafkaProducer(
        bootstrap_servers=config.BOOTSTRAP_SERVERS,
        value_serializer=lambda value: json.dumps(
            value, ensure_ascii=False
        ).encode("utf-8"),
        acks="all",
        retries=5,
    )
    processed = 0
    last_message_at = time.monotonic()
    try:
        while True:
            records = consumer.poll(timeout_ms=1000, max_records=1)
            if not records:
                if processed and time.monotonic() - last_message_at >= args.idle_exit_seconds:
                    break
                continue
            for messages in records.values():
                for record in messages:
                    vacancy = record.value
                    grade, work_format = classify(
                        vacancy.get("name", ""),
                        vacancy.get("description", ""),
                    )
                    time.sleep(config.PROCESSING_DELAY_SECONDS)
                    answer = {
                        "vacancy_id": int(vacancy["vacancy_id"]),
                        "grade": grade,
                        "work_format": work_format,
                        "model": config.MODEL_NAME,
                        "answered_at": datetime.now(timezone.utc).isoformat(timespec="seconds"),
                    }
                    producer.send(config.ANSWERS_TOPIC, value=answer).get(timeout=30)
                    consumer.commit()
                    processed += 1
                    last_message_at = time.monotonic()
                    event = {
                        "processed_in_process": processed,
                        "vacancy_id": answer["vacancy_id"],
                        "answered_at": answer["answered_at"],
                        "monotonic_at": last_message_at,
                    }
                    with config.LOG_DIR.joinpath("decision_progress.jsonl").open(
                        "a", encoding="utf-8"
                    ) as progress:
                        progress.write(json.dumps(event) + "\n")
                        progress.flush()
                    print(
                        f"processed {processed}: vacancy_id={answer['vacancy_id']} "
                        f"grade={grade} format={work_format}",
                        flush=True,
                    )
    finally:
        producer.flush(timeout=30)
        producer.close()
        consumer.close()
    print(f"Обработано сервисом модели: {processed}")


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"Ошибка Decision Service: {error}", file=sys.stderr)
        raise
