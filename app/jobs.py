
from app.disk_guard import ensure_long_job_capacity
from app.queue import task_queue
from app.tasks import run_collection

from app.storage import (
    init_db,
    create_research,
    update_research_status,
    add_event
)


def enqueue_collection(
    query: str,
    limit: int = 3
) -> dict:

    query = query.strip()

    if len(query) < 2:
        raise ValueError("Слишком короткий запрос")

    if not 1 <= limit <= 5:
        raise ValueError("limit должен быть от 1 до 5")

    ensure_long_job_capacity()
    init_db()

    # Создаём исследование заранее
    research_id = create_research(query)

    try:
        # Передаём работу фоновому Worker
        job = task_queue.enqueue(
            run_collection,
            query,
            limit,
            research_id,
            job_timeout=180,
            result_ttl=3600
        )

    except Exception as error:
        update_research_status(
            research_id,
            "failed"
        )

        add_event(
            research_id,
            "enqueue_failed",
            {"error": type(error).__name__}
        )

        raise

    # Сохраняем ID фонового задания
    add_event(
        research_id,
        "job_enqueued",
        {"job_id": job.id}
    )

    return {
        "research_id": research_id,
        "job_id": job.id
    }
