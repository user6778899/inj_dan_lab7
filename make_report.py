import csv
import json
from pathlib import Path

import matplotlib
matplotlib.use("Agg")
import matplotlib.pyplot as plt
from docx import Document
from docx.shared import Inches, Pt

import config


def load_data():
    if not config.METRICS_FILE.exists():
        raise FileNotFoundError("Сначала выполните run_pipeline.py.")
    metrics = json.loads(config.METRICS_FILE.read_text(encoding="utf-8"))
    manifest = json.loads(config.MANIFEST_FILE.read_text(encoding="utf-8"))
    with config.ANSWERS_CSV.open(encoding="utf-8-sig", newline="") as file:
        answers = list(csv.DictReader(file))
    return metrics, manifest, answers


def make_architecture_image(path):
    fig, axis = plt.subplots(figsize=(11, 3.2))
    axis.set_xlim(0, 11)
    axis.set_ylim(0, 3.2)
    axis.axis("off")
    boxes = [
        (0.25, 1.15, 2.0, 0.9, "Producer\nPython"),
        (3.0, 1.15, 2.0, 0.9, "Kafka\nvacancies"),
        (5.75, 1.15, 2.0, 0.9, "Decision Service\nregex + 1 c"),
        (8.5, 1.15, 2.0, 0.9, "Kafka answers\n→ Iceberg sink"),
    ]
    for x, y, width, height, label in boxes:
        axis.add_patch(plt.Rectangle(
            (x, y), width, height, facecolor="#e8f0fa",
            edgecolor="#315b85", linewidth=1.5,
        ))
        axis.text(x + width / 2, y + height / 2, label, ha="center", va="center", fontsize=10)
    for start, end in ((2.25, 3.0), (5.0, 5.75), (7.75, 8.5)):
        axis.annotate("", xy=(end, 1.6), xytext=(start, 1.6),
                      arrowprops={"arrowstyle": "->", "lw": 1.7, "color": "#315b85"})
    axis.text(5.5, 0.45, "Таблица lab7.answers в Iceberg-каталоге ДЗ №6",
              ha="center", fontsize=10)
    fig.tight_layout()
    fig.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(fig)


def make_metrics_image(path, metrics):
    fig, axes = plt.subplots(1, 2, figsize=(9, 3.4))
    axes[0].bar(
        ["Обработано", "В Iceberg"],
        [metrics["source_messages"], metrics["answer_count"]],
        color=["#4779a8", "#5a9a70"],
    )
    axes[0].set_ylabel("Вакансии")
    axes[0].set_title("Объём")
    axes[0].set_ylim(0, max(160, metrics["source_messages"] + 10))
    axes[1].bar(
        ["При остановке", "После рестарта"],
        [metrics["lag_at_stop"], metrics["lag_after_restart"]],
        color=["#d69a45", "#5a9a70"],
    )
    axes[1].set_ylabel("Сообщения")
    axes[1].set_title("Lag группы Decision Service")
    axes[1].set_ylim(0, max(10, metrics["lag_at_stop"] + 10))
    fig.tight_layout()
    fig.savefig(path, dpi=160, bbox_inches="tight")
    plt.close(fig)


def make_answers_image(path, answers):
    sample = answers[:8]
    fig, axis = plt.subplots(figsize=(10.5, 2.9))
    axis.axis("off")
    table = axis.table(
        cellText=[
            [row["vacancy_id"], row["grade"], row["work_format"], row["model"]]
            for row in sample
        ],
        colLabels=["vacancy_id", "grade", "work_format", "model"],
        cellLoc="left",
        colLoc="left",
        loc="center",
        colWidths=[0.2, 0.16, 0.25, 0.34],
    )
    table.auto_set_font_size(False)
    table.set_fontsize(8)
    table.scale(1, 1.35)
    fig.tight_layout()
    fig.savefig(path, dpi=180, bbox_inches="tight")
    plt.close(fig)


def add_bullet(document, text):
    document.add_paragraph(text, style="List Bullet")


def main():
    metrics, manifest, answers = load_data()
    config.SCREENSHOTS_DIR.mkdir(parents=True, exist_ok=True)
    architecture = config.SCREENSHOTS_DIR / "01_pipeline.png"
    performance = config.SCREENSHOTS_DIR / "02_metrics.png"
    sample = config.SCREENSHOTS_DIR / "03_answers.png"
    make_architecture_image(architecture)
    make_metrics_image(performance, metrics)
    make_answers_image(sample, answers)

    doc = Document()
    section = doc.sections[0]
    section.top_margin = Inches(0.65)
    section.bottom_margin = Inches(0.65)
    doc.styles["Normal"].font.name = "Arial"
    doc.styles["Normal"].font.size = Pt(10)

    doc.add_heading("Лабораторная работа № 7", 0)
    doc.add_paragraph("Потоковая обработка вакансий с передачей результатов в Iceberg")
    doc.add_heading("Цель и исходные данные", level=1)
    doc.add_paragraph(
        "Обработан вариант № 2 — Python-разработчик. Источник — таблица "
        "silver.vacancies из каталога Apache Iceberg, подготовленного в работе № 6. "
        f"Из {manifest['eligible_rows']} подходящих строк после сортировки выбрано "
        f"{manifest['selected_rows']} вакансий; дубликаты удалялись по полному "
        "совпадению description."
    )
    doc.add_paragraph(
        "Порядок отбора: published_at по убыванию, при равной дате — vacancy_id "
        "как число по убыванию. В выборку вошли первые 150 уникальных описаний."
    )

    doc.add_heading("Схема обработки", level=1)
    doc.add_picture(str(architecture), width=Inches(6.6))
    doc.add_paragraph(
        "Producer отправляет JSON-сообщения в vacancies. Decision Service читает "
        "топик в группе lab7-decision-service, применяет regex-правила и публикует "
        "ответ в answers. ConsumerSink записывает ответы в таблицу lab7.answers."
    )
    doc.add_paragraph(
        "В сообщениях поля совпадают с приложенными Avro-схемами. Значения "
        "передаются как JSON; Schema Registry не используется."
    )

    doc.add_heading("Модель и правила", level=1)
    doc.add_paragraph(
        "Выбрана локальная regex-модель regex-decision-v1. Вариант разрешает её "
        "при ограниченных ресурсах; она не требует видеокарты или загрузки весов. "
        "Для грейда проверяются английские обозначения junior/middle/senior/lead "
        "и русские варианты написания. Если грейд указан в названии вакансии, "
        "приоритет у названия; если нет — выбирается самый старший из найденных "
        "в описании (lead, senior, middle, junior). При отсутствии слов — unknown."
    )
    doc.add_paragraph(
        "Формат проверяется по ключевым словам. При нескольких совпадениях "
        "приоритет имеют гибрид, затем удалённо, затем офис; если совпадений нет — "
        "«не указано». Правила простые и могут ошибаться, если слово встречается "
        "в описании как требование или пожелание, а не как условие вакансии."
    )
    doc.add_paragraph(
        "В сервисе намеренно добавлена пауза 1 секунда на каждую вакансию. "
        "Вариант с регулярными выражениями использует исключение из задания: "
        "эксперимент с 20 длинными вакансиями не выполнялся."
    )

    doc.add_heading("Метрики и отказоустойчивость", level=1)
    doc.add_paragraph(
        f"Через Kafka прошло {metrics['source_messages']} сообщений; в Iceberg "
        f"записано {metrics['answer_count']}. Активная скорость обработки, без "
        f"ожидания при остановке: {metrics['throughput_per_minute_active']} вакансий/мин. "
        f"Скорость сквозного прогона с паузой на рестарт: "
        f"{metrics['throughput_per_minute_end_to_end']} вакансий/мин."
    )
    doc.add_paragraph(
        f"После {metrics['source_messages'] // 2} ответов сервис был принудительно "
        f"остановлен. Время остановки — {metrics['pause_seconds']} с. Lag группы "
        f"составил {metrics['lag_at_stop']} сообщений и оставался "
        f"{metrics['lag_after_pause']} после ожидания. После запуска с тем же "
        f"group.id сервис продолжил чтение с сохранённого offset; итоговый lag — "
        f"{metrics['lag_after_restart']}."
    )
    doc.add_picture(str(performance), width=Inches(6.2))

    doc.add_heading("Проверка результата", level=1)
    doc.add_paragraph(
        f"Итог: {metrics['answer_count']} строк в Iceberg, "
        f"{metrics['unique_vacancy_ids']} уникальных vacancy_id; пропусков — "
        f"{metrics['missing_count']}, дублей — {metrics['duplicate_count']}, "
        f"недопустимых значений — {metrics['invalid_value_count']}. "
        f"Проверка завершилась со статусом {metrics['status']}."
    )
    doc.add_picture(str(sample), width=Inches(6.4))
    doc.add_paragraph(
        "Полная выгрузка находится в output/answers.csv; порядок колонок: "
        "vacancy_id, grade, work_format, model, answered_at."
    )

    doc.add_heading("Запуск Kafka", level=1)
    doc.add_paragraph(
        "На рабочей машине Docker не был установлен, поэтому проверочный прогон "
        "выполнен на настоящем одноузловом Kafka 4.0.1 в режиме KRaft, запущенном "
        "локально на Java. Файл docker-compose.yml подготовлен для повторного "
        "запуска в одном Docker-контейнере. Детали прогона сохранены в logs/."
    )
    doc.save(config.PROJECT_DIR / "report.docx")
    print(f"Создан отчёт: {config.PROJECT_DIR / 'report.docx'}")


if __name__ == "__main__":
    main()
