from pathlib import Path
import os


PROJECT_DIR = Path(__file__).resolve().parent
ICEBERG_ROOT = Path(os.environ.get(
    "HW6_ICEBERG_ROOT",
    str(Path(os.environ.get("LOCALAPPDATA", PROJECT_DIR)) / "HW6" / "iceberg_catalog"),
))
CATALOG_DB = ICEBERG_ROOT / "catalog.db"
WAREHOUSE_DIR = ICEBERG_ROOT / "warehouse"

BOOTSTRAP_SERVERS = os.environ.get("KAFKA_BOOTSTRAP_SERVERS", "127.0.0.1:9092")
VACANCIES_TOPIC = "vacancies"
ANSWERS_TOPIC = "answers"
DECISION_GROUP = "lab7-decision-service"
SINK_GROUP = "lab7-iceberg-sink"
MODEL_NAME = "regex-decision-v1"
PROCESSING_DELAY_SECONDS = 1.0
FAILURE_PAUSE_SECONDS = 120
EXPECTED_ROWS = 150

INPUT_DIR = PROJECT_DIR / "input"
OUTPUT_DIR = PROJECT_DIR / "output"
LOG_DIR = PROJECT_DIR / "logs"
SCREENSHOTS_DIR = PROJECT_DIR / "screenshots"
SCHEMA_DIR = PROJECT_DIR / "schemas"
BATCH_FILE = INPUT_DIR / "vacancies.jsonl"
MANIFEST_FILE = INPUT_DIR / "batch_manifest.json"
ANSWERS_CSV = OUTPUT_DIR / "answers.csv"
METRICS_FILE = OUTPUT_DIR / "metrics.json"
ICEBERG_TABLE = "lab7.answers"

for directory in (INPUT_DIR, OUTPUT_DIR, LOG_DIR, SCREENSHOTS_DIR, SCHEMA_DIR):
    directory.mkdir(parents=True, exist_ok=True)
