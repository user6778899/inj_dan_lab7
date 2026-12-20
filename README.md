# Лабораторная работа 7

Потоковая обработка 150 вакансий Python-разработчиков из Iceberg-таблицы
`silver.vacancies` работы №6. Producer и оба сервиса написаны на Python.
Для решения используется прозрачная regex-модель, поэтому отдельный LLM
и проверка длинных вакансий по условию варианта не нужны.

## Запуск

Нужны Python 3.10+ и Docker Compose. Из каталога `lab7`:

```powershell
python -m venv .venv
.\.venv\Scripts\python.exe -m pip install -r requirements.txt
docker compose up -d
.\.venv\Scripts\python.exe run_pipeline.py
docker compose down
```

Для подключения к таблице из ДЗ №6 должен существовать SQLite-каталог
`%LOCALAPPDATA%\HW6\iceberg_catalog`. Если он находится в другом месте,
задайте переменную `HW6_ICEBERG_ROOT` до запуска.

Файл `input/vacancies.jsonl` формируется локально из Silver и исключён из Git:
он содержит исходные тексты вакансий. Запустите `prepare_batch.py`, чтобы
восстановить выборку в своей среде.

Если Docker недоступен, можно запустить Apache Kafka 4.x локально в отдельном
терминале: задайте `KAFKA_HOME` на каталог распакованного дистрибутива и
запустите `python start_local_kafka.py`. Затем выполните `run_pipeline.py`
в другом терминале.

`run_pipeline.py` выбирает 150 строк, создаёт два Kafka-топика, публикует
вакансии, останавливает Decision Service после 75 ответов, выдерживает
120 секунд и поднимает его снова с той же consumer group. Sink сохраняет
ответы в таблицу `lab7.answers` каталога ДЗ №6. После проверки выгружается
`output/answers.csv`.

Отдельные скрипты:

- `prepare_batch.py` — точная сортировка Silver и дедупликация описаний;
- `producer.py` — публикация в `vacancies`;
- `decision_service.py` и `decision_model.py` — обработка и публикация в `answers`;
- `consumer_sink.py` — пакетная запись в Iceberg с ручным подтверждением offset;
- `verify_results.py` — сверка ID, дублей, пропусков и допустимых значений.

Схемы Avro находятся в `schemas/`. Сообщения сериализуются в JSON без
Schema Registry; `.avsc` фиксируют контракт полей.

## Проверки и результат

```powershell
.\.venv\Scripts\python.exe -m unittest discover -s tests
```

Журналы находятся в `logs/`, метрики и CSV — в `output/`, изображения
и отчёт — в `screenshots/` и `report.docx`. В отчёте указана задержка
1 секунда на вакансию и реальный результат теста остановки/возобновления.

`docker-compose.yml` поднимает одноузловой Kafka KRaft в одном контейнере.
Если Docker недоступен, для уже проведённого локального прогона использован
Apache Kafka 4.0.1 напрямую на Java; журналы и метрики относятся к этому
реальному брокеру, а не к имитации Kafka.
