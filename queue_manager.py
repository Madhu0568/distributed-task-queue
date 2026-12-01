"""Redis-backed priority queue shared by the Flask API and independent workers."""
import json
import os
import time
import uuid
import redis

REDIS_URL = os.getenv("REDIS_URL", "redis://localhost:6379/0")
PENDING_KEY = "task_queue:pending"
PROCESSING_KEY = "task_queue:processing"
LEASES_KEY = "task_queue:leases"
RETRY_KEY = "task_queue:delayed"
STATUS_KEY = "task_queue:statuses"
DEAD_LETTER_KEY = "task_queue:dead_letters"
DEAD_LETTER_INDEX = "task_queue:dead_letters:index"
HEARTBEAT_PREFIX = "task_queue:worker:"
DEFAULT_MAX_RETRIES = 3
LEASE_SECONDS = int(os.getenv("TASK_LEASE_SECONDS", "60"))
_client = None


def get_redis():
    """Return a connected Redis client; never silently use process-local memory."""
    global _client
    if _client is None:
        _client = redis.Redis.from_url(REDIS_URL, decode_responses=True)
    _client.ping()
    return _client


def redis_available():
    try:
        get_redis()
        return True
    except redis.RedisError:
        return False


def enqueue_task(task):
    client = get_redis()
    task.setdefault("task_id", uuid.uuid4().hex[:12])
    task.setdefault("priority", "medium")
    task.setdefault("attempts", 0)
    task.setdefault("max_retries", DEFAULT_MAX_RETRIES)
    task["status"] = "queued"
    task.pop("next_retry_at", None)
    weight = {"high": 3, "medium": 2, "low": 1}[task["priority"]]
    now_ms = int(time.time() * 1000)
    score = weight * 1_000_000_000_000_000 - now_ms
    task["queue_score"] = score
    encoded = json.dumps(task)
    pipe = client.pipeline(transaction=True)
    pipe.zadd(PENDING_KEY, {encoded: score})
    pipe.hset(STATUS_KEY, task["task_id"], encoded)
    pipe.execute()
    return task


CLAIM_TASK_SCRIPT = """
local items = redis.call('ZPOPMAX', KEYS[1], 1)
if #items == 0 then return nil end
local task = cjson.decode(items[1])
task.status = 'running'
task.worker_id = ARGV[1]
task.started_at = ARGV[2]
task.lease_expires_at = tonumber(ARGV[2]) + tonumber(ARGV[3])
local encoded = cjson.encode(task)
redis.call('HSET', KEYS[2], task.task_id, encoded)
redis.call('ZADD', KEYS[3], task.lease_expires_at, task.task_id)
redis.call('HSET', KEYS[4], task.task_id, encoded)
return encoded
"""


def claim_task(worker_id):
    now_ms = int(time.time() * 1000)
    raw = get_redis().eval(
        CLAIM_TASK_SCRIPT, 4,
        PENDING_KEY, PROCESSING_KEY, LEASES_KEY, STATUS_KEY,
        worker_id, now_ms, LEASE_SECONDS * 1000,
    )
    return json.loads(raw) if raw else None


COMPLETE_TASK_SCRIPT = """
local raw = redis.call('HGET', KEYS[1], ARGV[1])
if not raw then return 0 end
local task = cjson.decode(raw)
task.status = 'completed'
task.result = cjson.decode(ARGV[2])
task.completed_at = ARGV[3]
local encoded = cjson.encode(task)
redis.call('HDEL', KEYS[1], ARGV[1])
redis.call('ZREM', KEYS[2], ARGV[1])
redis.call('HSET', KEYS[3], ARGV[1], encoded)
return 1
"""


def complete_task(task_id, result):
    now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    return bool(get_redis().eval(
        COMPLETE_TASK_SCRIPT, 3,
        PROCESSING_KEY, LEASES_KEY, STATUS_KEY,
        task_id, json.dumps(result), now,
    ))


FAIL_TASK_SCRIPT = """
local raw = redis.call('HGET', KEYS[1], ARGV[1])
if not raw then return 'missing' end
local task = cjson.decode(raw)
task.attempts = (tonumber(task.attempts) or 0) + 1
task.error = ARGV[2]
redis.call('HDEL', KEYS[1], ARGV[1])
redis.call('ZREM', KEYS[2], ARGV[1])
if task.attempts <= tonumber(task.max_retries) then
    local delay = math.min(tonumber(ARGV[3]) * (2 ^ (task.attempts - 1)), 30000)
    task.status = 'retrying'
    task.next_retry_at = tonumber(ARGV[4]) + delay
    local encoded = cjson.encode(task)
    redis.call('ZADD', KEYS[3], task.next_retry_at, encoded)
    redis.call('HSET', KEYS[5], task.task_id, encoded)
    return 'retrying'
else
    task.status = 'failed'
    task.completed_at = ARGV[5]
    local encoded = cjson.encode(task)
    redis.call('HSET', KEYS[4], task.task_id, encoded)
    redis.call('ZADD', KEYS[6], tonumber(ARGV[4]), task.task_id)
    redis.call('HSET', KEYS[5], task.task_id, encoded)
    return 'dead_lettered'
end
"""


def fail_task(task_id, error, base_backoff_ms=1000):
    now_ms = int(time.time() * 1000)
    now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    return get_redis().eval(
        FAIL_TASK_SCRIPT, 6,
        PROCESSING_KEY, LEASES_KEY, RETRY_KEY, DEAD_LETTER_KEY,
        STATUS_KEY, DEAD_LETTER_INDEX,
        task_id, str(error), base_backoff_ms, now_ms, now,
    )


PROMOTE_RETRIES_SCRIPT = """
local due = redis.call('ZRANGEBYSCORE', KEYS[1], '-inf', ARGV[1], 'LIMIT', 0, 100)
local promoted = 0
for _, raw in ipairs(due) do
    local task = cjson.decode(raw)
    redis.call('ZREM', KEYS[1], raw)
    task.status = 'queued'
    task.next_retry_at = nil
    local weight = 2
    if task.priority == 'high' then weight = 3 end
    if task.priority == 'low' then weight = 1 end
    local score = weight * 1000000000000000 - tonumber(ARGV[1])
    local encoded = cjson.encode(task)
    redis.call('ZADD', KEYS[2], score, encoded)
    redis.call('HSET', KEYS[3], task.task_id, encoded)
    promoted = promoted + 1
end
return promoted
"""


def promote_due_retries():
    return int(get_redis().eval(
        PROMOTE_RETRIES_SCRIPT, 3, RETRY_KEY, PENDING_KEY, STATUS_KEY,
        int(time.time() * 1000),
    ))


RECOVER_EXPIRED_SCRIPT = """
local expired = redis.call('ZRANGEBYSCORE', KEYS[2], '-inf', ARGV[1], 'LIMIT', 0, 100)
local recovered = 0
for _, task_id in ipairs(expired) do
    local raw = redis.call('HGET', KEYS[1], task_id)
    redis.call('ZREM', KEYS[2], task_id)
    if raw then
        local task = cjson.decode(raw)
        redis.call('HDEL', KEYS[1], task_id)
        task.attempts = (tonumber(task.attempts) or 0) + 1
        task.error = 'Worker lease expired; task recovered'
        if task.attempts <= tonumber(task.max_retries) then
            local delay = math.min(1000 * (2 ^ (task.attempts - 1)), 30000)
            task.status = 'retrying'
            task.next_retry_at = tonumber(ARGV[1]) + delay
            local encoded = cjson.encode(task)
            redis.call('ZADD', KEYS[3], task.next_retry_at, encoded)
            redis.call('HSET', KEYS[5], task_id, encoded)
        else
            task.status = 'failed'
            task.completed_at = ARGV[2]
            local encoded = cjson.encode(task)
            redis.call('HSET', KEYS[4], task_id, encoded)
            redis.call('ZADD', KEYS[6], tonumber(ARGV[1]), task_id)
            redis.call('HSET', KEYS[5], task_id, encoded)
        end
        recovered = recovered + 1
    end
end
return recovered
"""


def recover_expired_tasks():
    now_ms = int(time.time() * 1000)
    now = time.strftime("%Y-%m-%dT%H:%M:%SZ", time.gmtime())
    return int(get_redis().eval(
        RECOVER_EXPIRED_SCRIPT, 6,
        PROCESSING_KEY, LEASES_KEY, RETRY_KEY, DEAD_LETTER_KEY,
        STATUS_KEY, DEAD_LETTER_INDEX, now_ms, now,
    ))


def get_task_status(task_id):
    raw = get_redis().hget(STATUS_KEY, task_id)
    return json.loads(raw) if raw else None


def list_tasks():
    return [json.loads(value) for value in get_redis().hvals(STATUS_KEY)]


def queue_length():
    return get_redis().zcard(PENDING_KEY)


def dead_letter_tasks():
    return [json.loads(value) for value in get_redis().hvals(DEAD_LETTER_KEY)]


def clear_pending():
    client = get_redis()
    count = client.zcard(PENDING_KEY)
    client.delete(PENDING_KEY)
    return count


def heartbeat(worker_id):
    get_redis().set(f"{HEARTBEAT_PREFIX}{worker_id}", str(int(time.time())), ex=30)


def active_workers():
    client = get_redis()
    return [key[len(HEARTBEAT_PREFIX):]
            for key in client.scan_iter(match=f"{HEARTBEAT_PREFIX}*")]
