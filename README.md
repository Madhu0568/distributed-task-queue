# Distributed Task Queue & Job Scheduler

A Redis-backed asynchronous task queue with priority scheduling, independent workers, retry handling, dead-letter storage, and REST APIs for task submission and monitoring.

## Architecture

```text
Client -> Flask REST API -> Redis sorted-set priority queue
                                  |
                         Independent workers
                                  |
                    Execute -> Redis task state/result
                         |                 |
                       retry          completed
                         |
                  retry limit reached
                         |
                  Redis dead-letter list
```

The API and every worker process use the same Redis instance. There is no in-memory fallback: the service returns an error if Redis is unavailable, rather than silently running a non-distributed queue.

## Features

- Redis sorted set for shared priority-based task scheduling (high > medium > low).
- Independent worker processes/threads consume from the same queue.
- Task metadata, status, results, and errors stored in Redis.
- Retry up to three total attempts, then move permanently failed tasks to a Redis dead-letter list.
- Batch submission, status/result polling, queue monitoring, and dead-letter inspection.
- Health endpoint reports Redis connectivity.

## Requirements

- Python 3.10+
- Redis 6+

## Run locally

### 1. Start Redis

With Docker:

```bash
docker compose up -d redis
```

Or run a local Redis server.

### 2. Install dependencies

```bash
python -m venv .venv
# Windows PowerShell:
.venv\Scripts\Activate.ps1
# macOS/Linux:
source .venv/bin/activate
pip install -r requirements.txt
```

### 3. Start the API

```bash
python app.py
```

API runs at http://localhost:5000.

### 4. Start workers in a separate terminal

```bash
python worker.py --workers 4
```

You can run more worker processes in separate terminals too. All workers share the same Redis queue.

Set a different Redis endpoint with `REDIS_URL`, for example:
`REDIS_URL=redis://localhost:6379/0`.

## API examples

Submit a high-priority task:

```bash
curl -X POST http://localhost:5000/api/tasks ^
  -H "Content-Type: application/json" ^
  -d "{\"task_type\":\"compute\",\"payload\":{\"number\":500},\"priority\":\"high\"}"
```

Poll task status (replace TASK_ID):

```bash
curl http://localhost:5000/api/tasks/TASK_ID
curl http://localhost:5000/api/tasks/TASK_ID/result
```

Other endpoints:

| Method | Endpoint | Purpose |
|---|---|---|
| GET | `/health` | API and Redis health |
| POST | `/api/tasks` | Submit one task |
| POST | `/api/tasks/batch` | Submit a batch (up to 100) |
| GET | `/api/tasks` | List tasks; optional `?status=completed` |
| GET | `/api/tasks/<id>` | Get task state and metadata |
| GET | `/api/tasks/<id>/result` | Get completed result |
| GET | `/api/monitor` | Queue, worker, and task metrics |
| GET | `/api/dead-letter` | Inspect permanently failed tasks |
| DELETE | `/api/queue/clear` | Cancel pending tasks |

Supported task types: `compute`, `transform`, `aggregate`, `simulate_failure`, and `default`. The `simulate_failure` type intentionally fails every attempt to demonstrate retry and dead-letter behavior.

## Important implementation note

This is an educational Redis-backed queue, not a fully fault-tolerant message broker. A worker crash after it removes a task from the sorted set but before it saves completion can leave that task in a running state. Production systems typically use atomic claim/acknowledgement with visibility timeouts or a Redis Streams consumer group, plus idempotent task handlers.
