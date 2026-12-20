import json
import subprocess
import sys
import time
from datetime import datetime, timezone

from kafka import KafkaAdminClient
from kafka.admin import NewTopic
import config


def run_script(name, log_name=None):
    script = config.PROJECT_DIR / name
    if log_name:
        with (config.LOG_DIR / log_name).open("w", encoding="utf-8") as log:
            result = subprocess.run(
                [sys.executable, str(script)],
                cwd=config.PROJECT_DIR,
                stdout=log,
                stderr=subprocess.STDOUT,
                check=False,
            )
    else:
        result = subprocess.run(
            [sys.executable, str(script)],
            cwd=config.PROJECT_DIR,
            check=False,
        )
    if result.returncode:
        raise RuntimeError(f"{name} завершился с кодом {result.returncode}.")


def create_topics():
    admin = KafkaAdminClient(
        bootstrap_servers=config.BOOTSTRAP_SERVERS,
        client_id="lab7-topic-setup",
        request_timeout_ms=15000,
    )
    try:
        existing = set(admin.list_topics())
        topics = [
            NewTopic(name, num_partitions=1, replication_factor=1)
            for name in (config.VACANCIES_TOPIC, config.ANSWERS_TOPIC)
            if name not in existing
        ]
        if topics:
            futures = admin.create_topics(topics, validate_only=False)
            for future in futures:
                future.get(timeout=15)
        for name in (config.VACANCIES_TOPIC, config.ANSWERS_TOPIC):
            if name not in admin.list_topics():
                raise RuntimeError(f"Топик {name} не появился после создания.")
    finally:
        admin.close()


def wait_for_progress(target, process, timeout=180):
    progress_file = config.LOG_DIR / "decision_progress.jsonl"
    started = time.monotonic()
    while time.monotonic() - started < timeout:
        if progress_file.exists():
            lines = progress_file.read_text(encoding="utf-8").splitlines()
            if len(lines) >= target:
                return
        if process.poll() is not None:
            raise RuntimeError(
                f"Decision Service остановился раньше {target} сообщений; "
                f"код завершения: {process.returncode}."
            )
        time.sleep(0.25)
    raise TimeoutError(f"Decision Service не обработал {target} сообщений за {timeout} с.")


def start_logged_process(script_name, log_name):
    log = (config.LOG_DIR / log_name).open("w", encoding="utf-8")
    process = subprocess.Popen(
        [sys.executable, str(config.PROJECT_DIR / script_name)],
        cwd=config.PROJECT_DIR,
        stdout=log,
        stderr=subprocess.STDOUT,
    )
    return process, log


def group_lag(group_id, topic_name):
    from kafka import KafkaConsumer
    from kafka.structs import TopicPartition

    consumer = KafkaConsumer(
        bootstrap_servers=config.BOOTSTRAP_SERVERS,
        group_id=group_id,
        enable_auto_commit=False,
    )
    partition = TopicPartition(topic_name, 0)
    consumer.assign([partition])
    end_offset = consumer.end_offsets([partition])[partition]
    committed = consumer.committed(partition)
    consumer.close()
    return max(0, end_offset - (committed or 0))


def wait_process(process, log, name, timeout=240):
    try:
        code = process.wait(timeout=timeout)
    except subprocess.TimeoutExpired:
        process.terminate()
        process.wait(timeout=10)
        raise TimeoutError(f"{name} не завершился за {timeout} с.")
    finally:
        log.close()
    if code:
        raise RuntimeError(f"{name} завершился с кодом {code}.")


def main():
    started_at = datetime.now(timezone.utc)
    started_clock = time.monotonic()
    create_topics()
    run_script("prepare_batch.py")
    run_script("producer.py", "producer.log")

    progress_file = config.LOG_DIR / "decision_progress.jsonl"
    if progress_file.exists():
        progress_file.unlink()

    decision_started_clock = time.monotonic()
    decision, decision_log = start_logged_process(
        "decision_service.py", "decision_service.log"
    )
    wait_for_progress(1, decision)
    sink, sink_log = start_logged_process("consumer_sink.py", "consumer_sink.log")
    wait_for_progress(75, decision)

    stopped_at = datetime.now(timezone.utc)
    decision.terminate()
    decision_code = decision.wait(timeout=10)
    decision_log.close()
    if decision_code == 0:
        raise RuntimeError("Decision Service завершился сам, отказ не был воспроизведён.")
    lag_at_stop = group_lag(config.DECISION_GROUP, config.VACANCIES_TOPIC)

    wait_process(sink, sink_log, "ConsumerSink до остановки")
    pause_started = time.monotonic()
    time.sleep(config.FAILURE_PAUSE_SECONDS)
    pause_seconds = time.monotonic() - pause_started
    lag_after_pause = group_lag(config.DECISION_GROUP, config.VACANCIES_TOPIC)

    resume_started_clock = time.monotonic()
    sink, sink_log = start_logged_process("consumer_sink.py", "consumer_sink_restart.log")
    resumed_at = datetime.now(timezone.utc)
    decision, decision_log = start_logged_process(
        "decision_service.py", "decision_service_restart.log"
    )
    wait_process(decision, decision_log, "Decision Service после рестарта", timeout=180)
    wait_process(sink, sink_log, "ConsumerSink после рестарта", timeout=180)

    # Накапливаем метрику активного времени по интервалам до и после паузы.
    progress = [
        json.loads(line)
        for line in progress_file.read_text(encoding="utf-8").splitlines()
        if line.strip()
    ]
    if len(progress) < config.EXPECTED_ROWS:
        raise RuntimeError(
            f"Обработано {len(progress)} сообщений вместо {config.EXPECTED_ROWS}."
        )
    resumed_index = next(
        (index for index, event in enumerate(progress)
         if event["monotonic_at"] >= resume_started_clock),
        len(progress),
    )
    if resumed_index == 0 or resumed_index == len(progress):
        raise RuntimeError("Не удалось отделить обработку до и после рестарта.")
    stage_one_seconds = progress[resumed_index - 1]["monotonic_at"] - progress[0]["monotonic_at"]
    stage_two_seconds = progress[-1]["monotonic_at"] - progress[resumed_index]["monotonic_at"]
    active_seconds = stage_one_seconds + stage_two_seconds
    total_seconds = time.monotonic() - started_clock
    run_script("verify_results.py")

    metrics = json.loads(config.METRICS_FILE.read_text(encoding="utf-8"))
    metrics.update({
        "started_at": started_at.isoformat(timespec="seconds"),
        "stopped_at": stopped_at.isoformat(timespec="seconds"),
        "resumed_at": resumed_at.isoformat(timespec="seconds"),
        "source_messages": len(progress),
        "processing_delay_seconds_per_message": config.PROCESSING_DELAY_SECONDS,
        "pause_seconds": round(pause_seconds, 2),
        "lag_at_stop": lag_at_stop,
        "lag_after_pause": lag_after_pause,
        "lag_after_restart": group_lag(config.DECISION_GROUP, config.VACANCIES_TOPIC),
        "sink_lag_after_restart": group_lag(config.SINK_GROUP, config.ANSWERS_TOPIC),
        "active_processing_seconds": round(active_seconds, 2),
        "first_stage_seconds": round(stage_one_seconds, 2),
        "resumed_stage_seconds": round(stage_two_seconds, 2),
        "end_to_end_seconds": round(total_seconds, 2),
        "throughput_per_minute_active": round(
            len(progress) / max(active_seconds, 0.01) * 60, 2
        ),
        "throughput_per_minute_end_to_end": round(
            len(progress) / max(total_seconds, 0.01) * 60, 2
        ),
        "restart_test": "pass" if lag_after_pause == lag_at_stop and lag_at_stop > 0 else "check",
    })
    config.METRICS_FILE.write_text(
        json.dumps(metrics, ensure_ascii=False, indent=2), encoding="utf-8"
    )
    print(json.dumps(metrics, ensure_ascii=False, indent=2))


if __name__ == "__main__":
    main()
