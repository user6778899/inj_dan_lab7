import json
import sys
import time

import pyarrow as pa
from kafka import KafkaConsumer
from pyiceberg.catalog import load_catalog
from pyiceberg.exceptions import NoSuchTableError

import config


ANSWER_SCHEMA = pa.schema([
    pa.field("vacancy_id", pa.int32(), nullable=False),
    pa.field("grade", pa.string(), nullable=False),
    pa.field("work_format", pa.string(), nullable=False),
    pa.field("model", pa.string(), nullable=False),
    pa.field("answered_at", pa.string(), nullable=False),
])


def get_table():
    if not config.CATALOG_DB.exists():
        raise FileNotFoundError(f"Не найден каталог ДЗ №6: {config.CATALOG_DB}")
    catalog = load_catalog(
        "hw6",
        type="sql",
        uri="sqlite:///" + config.CATALOG_DB.resolve().as_posix(),
        warehouse=str(config.WAREHOUSE_DIR.resolve()),
    )
    if not catalog.namespace_exists("lab7"):
        catalog.create_namespace("lab7")
    try:
        return catalog.load_table(config.ICEBERG_TABLE)
    except NoSuchTableError:
        return catalog.create_table(config.ICEBERG_TABLE, schema=ANSWER_SCHEMA)


def main():
    consumer = KafkaConsumer(
        config.ANSWERS_TOPIC,
        bootstrap_servers=config.BOOTSTRAP_SERVERS,
        group_id=config.SINK_GROUP,
        enable_auto_commit=False,
        auto_offset_reset="earliest",
        value_deserializer=lambda raw: json.loads(raw.decode("utf-8")),
        max_poll_records=50,
    )
    table = get_table()
    seen = set(
        table.scan(selected_fields=("vacancy_id",))
        .to_arrow()
        .column("vacancy_id")
        .to_pylist()
    )
    pending = []
    last_message_at = time.monotonic()
    stored = 0
    received = 0
    try:
        while True:
            records = consumer.poll(timeout_ms=1000, max_records=50)
            for messages in records.values():
                for record in messages:
                    pending.append(record.value)
                    received += 1
                    last_message_at = time.monotonic()
            idle = time.monotonic() - last_message_at
            if len(pending) >= 10 or (pending and idle >= 5):
                new_rows = [
                    row for row in pending
                    if int(row["vacancy_id"]) not in seen
                ]
                if new_rows:
                    table.append(pa.Table.from_pylist(new_rows, schema=ANSWER_SCHEMA))
                    seen.update(int(row["vacancy_id"]) for row in new_rows)
                    stored += len(new_rows)
                pending.clear()
                consumer.commit()
                print(f"Сохранено в Iceberg: {stored}; всего ID: {len(seen)}", flush=True)
            if not pending and received and idle >= 10:
                break
    finally:
        if pending:
            new_rows = [
                row for row in pending
                if int(row["vacancy_id"]) not in seen
            ]
            if new_rows:
                table.append(pa.Table.from_pylist(new_rows, schema=ANSWER_SCHEMA))
                stored += len(new_rows)
            consumer.commit()
        consumer.close()
    print(f"ConsumerSink завершил работу, записано новых строк: {stored}")


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"Ошибка ConsumerSink: {error}", file=sys.stderr)
        raise
