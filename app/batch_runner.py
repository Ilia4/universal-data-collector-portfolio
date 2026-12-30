
from app.autonomous_research import (
    claim_cycle_url,
    finish_cycle_round_if_done,
    finish_cycle_url,
)
from app.collector import collect_pages
from app.storage import (
    add_event,
    claim_next_research_batch,
    sync_research_batch_status,
    update_research_batch_status,
)


def run_next_research_batch(
    research_id: str,
    limit: int = 3,
    max_attempts: int = 3,
    job_id: str | None = None,
) -> dict | None:

    if not 1 <= limit <= 5:
        raise ValueError("Лимит должен быть от 1 до 5")

    batch = claim_next_research_batch(
        research_id,
        max_attempts=max_attempts,
        job_id=job_id,
    )

    if batch is None:
        return None

    batch_id = batch["id"]
    query = batch["query"]
    round_number = batch.get("autonomous_round")
    query_reason = batch.get("query_reason")

    try:
        claim_callback = None
        finish_callback = None
        if round_number is not None:
            claim_callback = lambda url, title: claim_cycle_url(
                research_id,
                url,
                round_number,
                batch_id,
                title,
            )
            finish_callback = lambda url, succeeded, error: finish_cycle_url(
                research_id,
                url,
                succeeded=succeeded,
                error=error,
            )

        result = collect_pages(
            query,
            limit,
            research_id=research_id,
            claim_url=claim_callback,
            finish_url=finish_callback,
        )

        for page in result["pages"]:

            event_type = (
                "page_read"
                if page["status"] == "ok"
                else "page_error"
            )

            add_event(
                research_id,
                event_type,
                {
                    **page,
                    "batch_id": batch_id,
                    "batch_query": query,
                    "autonomous_round": round_number,
                    "query_reason": query_reason,
                }
            )

        for skipped in result.get("skipped", []):
            add_event(
                research_id,
                "page_skipped",
                {
                    **skipped,
                    "batch_id": batch_id,
                    "batch_query": query,
                    "autonomous_round": round_number,
                    "query_reason": query_reason,
                },
            )

        # Сохраняем итог подзадачи
        add_event(
            research_id,
            "batch_finished",
            {
                "batch_id": batch_id,
                "query": query,
                "found": result["found"],
                "read_ok": result["read_ok"],
                "providers_used": result.get(
                    "providers_used", []
                ),
                "provider_errors": result.get(
                    "provider_errors", []
                ),
                "autonomous_round": round_number,
                "query_reason": query_reason,
                "already_processed_skipped": result.get(
                    "already_processed_skipped", 0
                ),
            }
        )


        update_research_batch_status(
            batch_id,
            "completed"
        )

        return {
            "batch_id": batch_id,
            "query": query,
            "status": "completed",
            "found": result["found"],
            "read_ok": result["read_ok"],
            "providers_used": result.get(
                "providers_used", []
            ),
            "provider_errors": result.get(
                "provider_errors", []
            ),
            "autonomous_round": round_number,
            "already_processed_skipped": result.get(
                "already_processed_skipped", 0
            ),
        }

    except Exception as error:
        error_message = (
            f"{type(error).__name__}: {error}"
        )[:500]

        update_research_batch_status(
            batch_id,
            "failed",
            error_message
        )

        return {
            "batch_id": batch_id,
            "query": query,
            "status": "failed",
            "error": error_message
        }

    finally:
        sync_research_batch_status(
            research_id,
            max_attempts=max_attempts
        )
        if round_number is not None:
            finish_cycle_round_if_done(
                research_id,
                round_number,
                max_attempts,
            )
