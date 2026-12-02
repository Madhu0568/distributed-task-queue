"""Redis-backed priority queue and task-state store.

All API processes and workers must point to the same REDIS_URL.
"""
import json
import os
import time
import uuid

import redis

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
QUEUE_KEY = os.getenv("TASK_QUEUE_KEY", "tasks:queue")
TASKS_KEY = "tasks:data"
DEAD_LETTER_KEY = "tasks:dead_letter"
WORKERS_KEY = "workers:heartbeat"

_client = redis.Redis.from_url(REDIS_URL, decode_responses=True)


def check_connection():
    """Fail fast rather than silently switching to a process-local queue."""
    try:
        _client.ping()
    except redis.RedisError as exc:
        raise RuntimeError(
            f"Redis is unavailable at {REDIS_URL}. Start Redis or set REDIS_URL."
        ) from exc


def _now():
    return time.time()


def create_task(task):
    task = dict(task)
    task.setdefault("task_id", str(uuid.uuid4()))
    task.setdefault("status", "queued")
    task.setdefault("retries", 0)
    task.setdefault("created_at", _now())
    task.setdefault("updated_at", _now())
    task_id = task["task_id"]
    # ZSET score: larger score is higher priority. A tiny sequence component
    # preserves approximate FIFO ordering within a priority band.
    priority_score = int(task["priority_score"])
    sequence = _client.incr("tasks:sequence")
    score = priority_score * 1_000_000_000_000 - sequence
    pipe = _client.pipeline()
    pipe.hset(TASKS_KEY, task_id, json.dumps(task))
    pipe.zadd(QUEUE_KEY, {task_id: score})
    pipe.execute()
    return task


def get_task(task_id):
    raw = _client.hget(TASKS_KEY, task_id)
    return json.loads(raw) if raw else None


def update_task(task):
    task = dict(task)
    task["updated_at"] = _now()
    _client.hset(TASKS_KEY, task["task_id"], json.dumps(task))
    return task


def pop_task():
    """Atomically claim the highest-priority queued task."""
    item = _client.zpopmax(QUEUE_KEY, 1)
    if not item:
        return None
    task = get_task(item[0][0])
    if not task:
        return None
    task["status"] = "running"
    task["started_at"] = _now()
    return update_task(task)


def requeue_task(task):
    task["status"] = "queued"
    task["error"] = task.get("error")
    task = update_task(task)
    sequence = _client.incr("tasks:sequence")
    score = int(task["priority_score"]) * 1_000_000_000_000 - sequence
    _client.zadd(QUEUE_KEY, {task["task_id"]: score})
    return task


def move_to_dead_letter(task):
    task["status"] = "failed"
    task["completed_at"] = _now()
    update_task(task)
    _client.lpush(DEAD_LETTER_KEY, json.dumps(task))
    return task


def queue_length():
    return _client.zcard(QUEUE_KEY)


def list_tasks(status=None, limit=200):
    values = _client.hvals(TASKS_KEY)
    tasks = [json.loads(value) for value in values]
    if status:
        tasks = [task for task in tasks if task.get("status") == status]
    tasks.sort(key=lambda task: task.get("created_at", 0), reverse=True)
    return tasks[:limit]


def dead_letter_tasks(limit=100):
    return [json.loads(item) for item in _client.lrange(DEAD_LETTER_KEY, 0, limit - 1)]


def clear_pending():
    ids = _client.zrange(QUEUE_KEY, 0, -1)
    pipe = _client.pipeline()
    pipe.delete(QUEUE_KEY)
    for task_id in ids:
        task = get_task(task_id)
        if task:
            task["status"] = "cancelled"
            update_task(task)
    pipe.execute()
    return len(ids)


def worker_heartbeat(worker_id, current_task=None):
    data = {"worker_id": worker_id, "current_task": current_task, "updated_at": _now()}
    _client.hset(WORKERS_KEY, worker_id, json.dumps(data))


def workers():
    result = []
    now = _now()
    for raw in _client.hvals(WORKERS_KEY):
        item = json.loads(raw)
        item["status"] = "busy" if item.get("current_task") else "idle"
        item["alive"] = now - item.get("updated_at", 0) < 15
        result.append(item)
    return result


def redis_info():
    return {"connected": bool(_client.ping()), "queue_length": queue_length()}
