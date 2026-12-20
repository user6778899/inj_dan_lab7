import json
import sys

from pyiceberg.catalog import load_catalog

import config


def load_silver_rows():
    if not config.CATALOG_DB.exists():
        raise FileNotFoundError(
            f"Каталог ДЗ №6 не найден: {config.CATALOG_DB}. "
            "Сначала выполните ДЗ №6 или задайте HW6_ICEBERG_ROOT."
        )
    catalog = load_catalog(
        "hw6",
        type="sql",
        uri="sqlite:///" + config.CATALOG_DB.resolve().as_posix(),
        warehouse=str(config.WAREHOUSE_DIR.resolve()),
    )
    return catalog.load_table("silver.vacancies").scan().to_arrow().to_pylist()


def prepare_batch(rows, limit=config.EXPECTED_ROWS):
    eligible = [
        row for row in rows
        if "python" in (row.get("name") or "").casefold()
        and row.get("vacancy_id") is not None
        and row.get("published_at") is not None
        and row.get("description") is not None
    ]
    eligible.sort(
        key=lambda row: (row["published_at"], int(row["vacancy_id"])),
        reverse=True,
    )
    descriptions = set()
    selected = []
    duplicate_count = 0
    for row in eligible:
        description = row["description"]
        if description in descriptions:
            duplicate_count += 1
            continue
        descriptions.add(description)
        selected.append({
            "vacancy_id": int(row["vacancy_id"]),
            "name": row["name"],
            "description": description,
            "published_at": row["published_at"].isoformat(),
        })
        if len(selected) == limit:
            break
    return selected, len(eligible), duplicate_count


def main():
    rows = load_silver_rows()
    selected, eligible_count, duplicate_count = prepare_batch(rows)
    if len(selected) < config.EXPECTED_ROWS:
        raise ValueError(
            f"В silver после очистки найдено только {len(selected)} вакансий."
        )
    with config.BATCH_FILE.open("w", encoding="utf-8", newline="\n") as file:
        for row in selected:
            file.write(json.dumps(row, ensure_ascii=False) + "\n")
    manifest = {
        "source_table": "silver.vacancies",
        "segment": "Python-разработчик (variant 2)",
        "eligible_rows": eligible_count,
        "duplicates_skipped": duplicate_count,
        "selected_rows": len(selected),
        "sort": ["published_at DESC", "vacancy_id numeric DESC"],
        "deduplicated_by": "exact description",
    }
    config.MANIFEST_FILE.write_text(
        json.dumps(manifest, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(json.dumps(manifest, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    try:
        main()
    except Exception as error:
        print(f"Ошибка подготовки выборки: {error}", file=sys.stderr)
        raise
