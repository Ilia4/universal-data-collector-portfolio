
from uuid import uuid4

from app.autonomous_research import get_run_policy
from app.batch_scheduler import run_research_batches
from app.disk_guard import ensure_long_job_capacity
from app.queue import redis_conn, task_queue
from app.storage import add_event, get_research_batches

LOCK_TTL_SECONDS = 3600

RELEASE_LOCK_SCRIPT = """
if redis.call('GET', KEYS[1]) == ARGV[1] then
    return redis.call('DEL', KEYS[1])
end
return 0
"""


def release_batch_lock(
    research_id: str,
    job_id: str
) -> None:

    redis_conn.eval(
        RELEASE_LOCK_SCRIPT,
        1,
        f"udc:batch-job:{research_id}",
        job_id
    )


def run_locked_research_batches(
    research_id: str,
    job_id: str,
    limit: int = 3,
    max_batches: int = 2,
    max_attempts: int = 3
) -> dict:

    try:
        lock_owner = redis_conn.get(f"udc:batch-job:{research_id}")
        if lock_owner is None or lock_owner.decode("utf-8") != job_id:
            return {
                "research_id": research_id,
                "processed": 0,
                "status": "superseded",
            }
        return run_research_batches(
            research_id,
            limit=limit,
            max_batches=max_batches,
            max_attempts=max_attempts,
            job_id=job_id,
        )

    finally:
        release_batch_lock(research_id, job_id)


def enqueue_research_batches(
    research_id: str,
    limit: int = 3,
    max_batches: int = 2,
    max_attempts: int = 3
) -> dict:

    if not isinstance(research_id, str) or not research_id.strip():
        raise ValueError("Не указан research_id")

    if type(limit) is not int or not 1 <= limit <= 5:
        raise ValueError("Некорректный limit")

    if type(max_batches) is not int or not 1 <= max_batches <= 10:
        raise ValueError("Некорректный max_batches")

    if type(max_attempts) is not int or not 1 <= max_attempts <= 10:
        raise ValueError("Некорректный max_attempts")

    ensure_long_job_capacity()
    policy = get_run_policy(research_id)
    if policy is not None:
        if policy["status"] != "running":
            raise ValueError(
                f"Автономный цикл нельзя запустить: {policy['status']}"
            )
        max_attempts = policy["max_attempts"]

    batches = get_research_batches(research_id)

    if policy is not None:
        batches = [
            batch for batch in batches
            if batch["autonomous_round"] == policy["current_round"]
        ]

    if not batches:
        raise ValueError("Исследование не найдено или нет подзадач")

    available = any(
        batch["status"] == "pending"
        or (
            batch["status"] == "failed"
            and batch["attempts"] < max_attempts
        )
        for batch in batches
    )

    if not available:
        raise ValueError("Нет подзадач для выполнения")

    lock_key = f"udc:batch-job:{research_id}"
    job_id = uuid4().hex

    acquired = redis_conn.set(
        lock_key,
        job_id,
        nx=True,
        ex=LOCK_TTL_SECONDS
    )

    if not acquired:
        existing_job_id = redis_conn.get(lock_key)

        return {
            "research_id": research_id,
            "job_id": (
                existing_job_id.decode("utf-8")
                if existing_job_id else None
            ),
            "status": "already_queued"
        }

    try:
        task_queue.enqueue(
            run_locked_research_batches,
            research_id,
            job_id,
            limit=limit,
            max_batches=max_batches,
            max_attempts=max_attempts,
            job_id=job_id,
            job_timeout=600,
            result_ttl=3600
        )

    except Exception:
        release_batch_lock(research_id, job_id)
        raise

    add_event(
        research_id,
        "batch_job_enqueued",
        {
            "job_id": job_id,
            "limit": limit,
            "max_batches": max_batches,
            "max_attempts": max_attempts
        }
    )

    return {
        "research_id": research_id,
        "job_id": job_id,
        "status": "queued"
    }
