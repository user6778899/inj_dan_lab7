import csv
import json
import sys

from pyiceberg.catalog import load_catalog

import config


ANSWER_COLUMNS = ["vacancy_id", "grade", "work_format", "model", "answered_at"]


def main():
    catalog = load_catalog(
        "hw6",
        type="sql",
        uri="sqlite:///" + config.CATALOG_DB.resolve().as_posix(),
        warehouse=str(config.WAREHOUSE_DIR.resolve()),
    )
    table = catalog.load_table(config.ICEBERG_TABLE)
    rows = table.scan().to_arrow().select(ANSWER_COLUMNS).to_pylist()
    with config.BATCH_FILE.open(encoding="utf-8") as source:
        source_ids = {int(json.loads(line)["vacancy_id"]) for line in source}
    answer_ids = [int(row["vacancy_id"]) for row in rows]
    answer_set = set(answer_ids)
    missing = sorted(source_ids - answer_set)
    unexpected = sorted(answer_set - source_ids)
    duplicates = len(answer_ids) - len(answer_set)
    valid_grades = {"junior", "middle", "senior", "lead", "unknown"}
    valid_formats = {"офис", "гибрид", "удалённо", "не указано"}
    invalid_values = [
        row for row in rows
        if row["grade"] not in valid_grades or row["work_format"] not in valid_formats
    ]
    if len(rows) != len(source_ids) or missing or unexpected or duplicates or invalid_values:
        raise RuntimeError(
            "Проверка Iceberg не пройдена: "
            f"rows={len(rows)}, source={len(source_ids)}, missing={len(missing)}, "
            f"unexpected={len(unexpected)}, duplicates={duplicates}, "
            f"invalid_values={len(invalid_values)}."
        )

    config.OUTPUT_DIR.mkdir(parents=True, exist_ok=True)
    with config.ANSWERS_CSV.open("w", encoding="utf-8-sig", newline="") as file:
        writer = csv.DictWriter(file, fieldnames=ANSWER_COLUMNS)
        writer.writeheader()
        writer.writerows(sorted(rows, key=lambda row: row["vacancy_id"], reverse=True))
    summary = {
        "iceberg_table": config.ICEBERG_TABLE,
        "answer_columns": ANSWER_COLUMNS,
        "source_count": len(source_ids),
        "answer_count": len(rows),
        "unique_vacancy_ids": len(answer_set),
        "missing_count": len(missing),
        "unexpected_count": len(unexpected),
        "duplicate_count": duplicates,
        "invalid_value_count": len(invalid_values),
        "status": "pass",
    }
    config.METRICS_FILE.write_text(
        json.dumps(summary, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(json.dumps(summary, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"Ошибка проверки результатов: {error}", file=sys.stderr)
        raise
