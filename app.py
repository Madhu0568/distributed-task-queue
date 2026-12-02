"""Flask API for the Redis-backed distributed task queue."""
import uuid
from datetime import datetime, timezone

from flask import Flask, jsonify, request
from queue_manager import (
    active_workers, dead_letter_tasks, enqueue_task, get_task_status,
    list_tasks, queue_length, redis_available, clear_pending,
)

app = Flask(__name__)


def make_task(data):
    task_type = data.get("task_type")
    if not isinstance(task_type, str) or not task_type.strip():
        raise ValueError("task_type must be a non-empty string")
    payload = data.get("payload", {})
    if not isinstance(payload, dict):
        raise ValueError("payload must be a JSON object")
    priority = data.get("priority", "medium")
    if priority not in {"high", "medium", "low"}:
        raise ValueError("priority must be high, medium, or low")
    max_retries = data.get("max_retries", 3)
    if not isinstance(max_retries, int) or max_retries < 0 or max_retries > 10:
        raise ValueError("max_retries must be an integer between 0 and 10")
    return {
        "task_id": uuid.uuid4().hex[:12],
        "task_type": task_type.strip(),
        "payload": payload,
        "priority": priority,
        "status": "queued",
        "attempts": 0,
        "max_retries": max_retries,
        "created_at": datetime.now(timezone.utc).isoformat(),
    }


@app.errorhandler(ConnectionError)
def handle_connection_error(_error):
    return jsonify({"error": "Redis is unavailable. Start Redis and try again."}), 503


@app.route("/", methods=["GET"])
def index():
    return jsonify({"service": "Distributed Task Queue API", "health": "/health"})


@app.route("/health", methods=["GET"])
def health():
    available = redis_available()
    return jsonify({"status": "ok" if available else "redis_unavailable",
                    "redis_connected": available}), (200 if available else 503)


@app.route("/api/tasks", methods=["POST"])
def submit_task():
    data = request.get_json(silent=True) or {}
    try:
        task = enqueue_task(make_task(data))
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    return jsonify({"task_id": task["task_id"], "status": task["status"],
                    "priority": task["priority"], "queue_position": queue_length()}), 201


@app.route("/api/tasks/batch", methods=["POST"])
def submit_batch():
    items = (request.get_json(silent=True) or {}).get("tasks")
    if not isinstance(items, list) or not items:
        return jsonify({"error": "tasks must be a non-empty array"}), 400
    submitted = []
    try:
        for item in items:
            if not isinstance(item, dict):
                raise ValueError("each task must be a JSON object")
            submitted.append(enqueue_task(make_task(item)))
    except ValueError as exc:
        return jsonify({"error": str(exc)}), 400
    return jsonify({"submitted": len(submitted),
                    "tasks": [{"task_id": task["task_id"], "status": task["status"]}
                              for task in submitted]}), 201


@app.route("/api/tasks", methods=["GET"])
def get_tasks():
    status_filter = request.args.get("status")
    tasks = list_tasks()
    if status_filter:
        tasks = [task for task in tasks if task.get("status") == status_filter]
    tasks.sort(key=lambda task: task.get("created_at", ""), reverse=True)
    return jsonify({"total": len(tasks), "tasks": tasks})


@app.route("/api/tasks/<task_id>", methods=["GET"])
def get_task(task_id):
    task = get_task_status(task_id)
    if task is None:
        return jsonify({"error": "Task not found"}), 404
    return jsonify(task)


@app.route("/api/tasks/<task_id>/result", methods=["GET"])
def get_task_result(task_id):
    task = get_task_status(task_id)
    if task is None:
        return jsonify({"error": "Task not found"}), 404
    if task.get("status") != "completed":
        return jsonify({"error": "Task not yet completed",
                        "status": task.get("status")}), 202
    return jsonify({"task_id": task_id, "result": task.get("result")})


@app.route("/api/monitor", methods=["GET"])
def monitor():
    tasks = list_tasks()
    statuses = ("queued", "running", "retrying", "completed", "failed")
    counts = {status: sum(1 for task in tasks if task.get("status") == status)
              for status in statuses}
    workers = active_workers()
    return jsonify({
        "queue_depth": queue_length(),
        "workers": workers,
        "total_workers": len(workers),
        "total_tasks": len(tasks),
        "task_counts": counts,
        "dead_letter_queue_size": len(dead_letter_tasks()),
        "redis_connected": True,
    })


@app.route("/api/dead-letter", methods=["GET"])
def get_dead_letter():
    tasks = dead_letter_tasks()
    return jsonify({"count": len(tasks), "tasks": tasks})


@app.route("/api/queue/clear", methods=["DELETE"])
def clear_queue():
    return jsonify({"cleared": clear_pending()})


if __name__ == "__main__":
    app.run(host="127.0.0.1", port=5000, debug=False, threaded=True)
