
from app.batch_runner import run_next_research_batch
from app.storage import get_research_batches


def run_research_batches(
    research_id: str,
    limit: int = 3,
    max_batches: int = 5,
    max_attempts: int = 3,
    job_id: str | None = None,
) -> dict:

    if not isinstance(research_id, str) or not research_id.strip():
        raise ValueError("Не указан research_id")

    if not isinstance(limit, int) or isinstance(limit, bool) or not 1 <= limit <= 5:
        raise ValueError("Некорректный limit")

    if (
        not isinstance(max_batches, int)
        or isinstance(max_batches, bool)
        or not 1 <= max_batches <= 10
    ):
        raise ValueError("max_batches должен быть от 1 до 10")

    if (
        not isinstance(max_attempts, int)
        or isinstance(max_attempts, bool)
        or max_attempts < 1
    ):
        raise ValueError("Некорректный max_attempts")

    results = []

    for _ in range(max_batches):

        result = run_next_research_batch(
            research_id,
            limit=limit,
            max_attempts=max_attempts,
            job_id=job_id,
        )

        if result is None:
            break

        results.append(result)

    batches = get_research_batches(research_id)

    status_counts = {
        "pending": 0,
        "running": 0,
        "completed": 0,
        "failed": 0
    }

    for batch in batches:
        status_counts[batch["status"]] += 1

    return {
        "research_id": research_id,
        "processed": len(results),
        "completed_this_run": sum(
            item["status"] == "completed"
            for item in results
        ),
        "failed_this_run": sum(
            item["status"] == "failed"
            for item in results
        ),
        "total_batches": len(batches),
        "status_counts": status_counts,
        "results": results
    }
