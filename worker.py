"""Independent Redis queue worker. Run: python worker.py --workers 4"""
import argparse
import logging
import os
import threading
import time

from queue_manager import (
    check_connection, pop_task, requeue_task, update_task,
    move_to_dead_letter, worker_heartbeat,
)

logging.basicConfig(
    level=os.getenv("LOG_LEVEL", "INFO"),
    format="%(asctime)s %(levelname)s %(threadName)s %(message)s",
)
logger = logging.getLogger(__name__)
MAX_RETRIES = int(os.getenv("MAX_RETRIES", "3"))


def process_task(task):
    task_type = task.get("task_type", "default")
    payload = task.get("payload") or {}

    if task_type == "compute":
        n = int(payload.get("number", 10))
        if n < 0 or n > 1_000_000:
            raise ValueError("number must be between 0 and 1,000,000")
        return {"sum_of_squares": sum(i * i for i in range(n)), "input": n}
    if task_type == "transform":
        value = str(payload.get("text", ""))
        return {
            "original": value,
            "upper": value.upper(),
            "reversed": value[::-1],
            "word_count": len(value.split()),
        }
    if task_type == "aggregate":
        values = payload.get("values", [])
        if not isinstance(values, list) or not values:
            raise ValueError("values must be a non-empty list")
        if not all(isinstance(value, (int, float)) for value in values):
            raise ValueError("values must contain only numbers")
        return {
            "count": len(values), "sum": sum(values),
            "average": round(sum(values) / len(values), 2),
            "min": min(values), "max": max(values),
        }
    if task_type == "simulate_failure":
        # Deliberately fail on every attempt to exercise the DLQ path.
        raise RuntimeError("Simulated failure for retry/DLQ testing")
    return {"message": f"Processed task type: {task_type}", "payload": payload}


def run_worker(worker_id):
    logger.info("%s started", worker_id)
    while True:
        try:
            task = pop_task()
            if task is None:
                worker_heartbeat(worker_id)
                time.sleep(0.25)
                continue

            task_id = task["task_id"]
            worker_heartbeat(worker_id, task_id)
            logger.info("Processing %s (%s)", task_id, task.get("task_type"))
            try:
                result = process_task(task)
                task.update({
                    "status": "completed", "result": result, "error": None,
                    "completed_at": time.time(),
                })
                update_task(task)
                logger.info("Completed %s", task_id)
            except Exception as exc:
                task["retries"] = int(task.get("retries", 0)) + 1
                task["error"] = str(exc)
                if task["retries"] < MAX_RETRIES:
                    requeue_task(task)
                    logger.warning("Task %s failed; retry %s/%s: %s",
                                   task_id, task["retries"], MAX_RETRIES, exc)
                else:
                    move_to_dead_letter(task)
                    logger.error("Task %s moved to dead-letter queue: %s", task_id, exc)
            finally:
                worker_heartbeat(worker_id)
        except Exception:
            logger.exception("Worker loop error")
            time.sleep(1)


def main():
    parser = argparse.ArgumentParser()
    parser.add_argument("--workers", type=int, default=1)
    args = parser.parse_args()
    if args.workers < 1:
        parser.error("--workers must be at least 1")
    check_connection()
    threads = []
    for index in range(args.workers):
        thread = threading.Thread(
            target=run_worker, args=(f"worker-{index + 1}",),
            daemon=True, name=f"worker-{index + 1}",
        )
        thread.start()
        threads.append(thread)
    logger.info("Started %s worker threads", len(threads))
    try:
        while True:
            time.sleep(1)
    except KeyboardInterrupt:
        logger.info("Shutdown requested")


if __name__ == "__main__":
    main()
