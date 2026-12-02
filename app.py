"""Flask API producer for the Redis-backed distributed task queue."""
import os
import time
import uuid

from flask import Flask, jsonify, request

from queue_manager import (
    check_connection, create_task, get_task, list_tasks,
    queue_length, dead_letter_tasks, clear_pending, workers, redis_info,
)

app = Flask(__name__)
PRIORITIES = {"high": 3, "medium": 2, "low": 1}
ALLOWED_TYPES = {"compute", "transform", "aggregate", "simulate_failure", "default"}


@app.before_request
def ensure_redis_available():
    try:
        check_connection()
    except RuntimeError as exc:
        return jsonify({"error": str(exc)}), 503


@app.get("/health")
def health():
    return jsonify({"status": "ok", "redis": redis_info()})


@app.post("/api/tasks")
def submit_task():
    data = request.get_json(silent=True) or {}
    task_type = data.get("task_type")
    if not isinstance(task_type, str) or not task_type:
        return jsonify({"error": "task_type is required"}), 400
    if task_type not in ALLOWED_TYPES:
        return jsonify({"error": f"task_type must be one of {sorted(ALLOWED_TYPES)}"}), 400
    priority = data.get("priority", "medium")
    if priority not in PRIORITIES:
        return jsonify({"error": "priority must be high, medium, or low"}), 400
    payload = data.get("payload", {})
    if not isinstance(payload, dict):
        return jsonify({"error": "payload must be a JSON object"}), 400

    task = {
        "task_id": str(uuid.uuid4()),
        "task_type": task_type,
        "payload": payload,
        "priority": priority,
        "priority_score": PRIORITIES[priority],
        "status": "queued",
        "retries": 0,
        "created_at": time.time(),
        "result": None,
        "error": None,
    }
    create_task(task)
    return jsonify({
        "task_id": task["task_id"], "status": "queued",
        "priority": priority, "queue_length": queue_length(),
    }), 201


@app.post("/api/tasks/batch")
def submit_batch():
    data = request.get_json(silent=True) or {}
    items = data.get("tasks")
    if not isinstance(items, list) or not items:
        return jsonify({"error": "tasks must be a non-empty array"}), 400
    if len(items) > 100:
        return jsonify({"error": "maximum 100 tasks per batch"}), 400
    results = []
    for item in items:
        if not isinstance(item, dict):
            return jsonify({"error": "each task must be an object"}), 400
        task_type = item.get("task_type", "default")
        priority = item.get("priority", "medium")
        payload = item.get("payload", {})
        if task_type not in ALLOWED_TYPES or priority not in PRIORITIES or not isinstance(payload, dict):
            return jsonify({"error": "invalid task_type, priority, or payload"}), 400
        task = {
            "task_id": str(uuid.uuid4()), "task_type": task_type,
            "payload": payload, "priority": priority,
            "priority_score": PRIORITIES[priority], "status": "queued",
            "retries": 0, "created_at": time.time(), "result": None, "error": None,
        }
        create_task(task)
        results.append({"task_id": task["task_id"], "status": "queued"})
    return jsonify({"submitted": len(results), "tasks": results}), 201


@app.get("/api/tasks/<task_id>")
def task_status(task_id):
    task = get_task(task_id)
    if not task:
        return jsonify({"error": "Task not found"}), 404
    return jsonify(task)


@app.get("/api/tasks/<task_id>/result")
def task_result(task_id):
    task = get_task(task_id)
    if not task:
        return jsonify({"error": "Task not found"}), 404
    if task["status"] != "completed":
        return jsonify({"status": task["status"], "error": task.get("error")}), 202
    return jsonify({"task_id": task_id, "result": task.get("result")})


@app.get("/api/tasks")
def tasks_list():
    status = request.args.get("status")
    return jsonify({"total": len(list_tasks(status=status)), "tasks": list_tasks(status=status)})


@app.get("/api/monitor")
def monitor():
    all_tasks = list_tasks(limit=10000)
    counts = {name: sum(task.get("status") == name for task in all_tasks)
              for name in ("queued", "running", "completed", "failed", "cancelled")}
    return jsonify({
        "queue_depth": queue_length(), "workers": workers(),
        "total_tasks": len(all_tasks), "task_counts": counts,
        "dead_letter_queue_size": len(dead_letter_tasks()),
        "redis_connected": True,
    })


@app.get("/api/dead-letter")
def dead_letter():
    items = dead_letter_tasks()
    return jsonify({"count": len(items), "tasks": items})


@app.delete("/api/queue/clear")
def clear_queue():
    return jsonify({"cleared": clear_pending()})


@app.get("/")
def index():
    return jsonify({
        "message": "Distributed Task Queue API",
        "health": "/health",
        "submit_task": "POST /api/tasks",
        "monitor": "/api/monitor",
    })


if __name__ == "__main__":
    app.run(host="0.0.0.0", port=int(os.getenv("PORT", "5000")), debug=False)
